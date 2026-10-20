//! The transport seam: how a rendered command reaches a host.
//!
//! This is a trait rather than a concrete SSH client for two reasons. The
//! stated one is testing: every implementation inherits one identical
//! conformance suite, so an in-process mock is the fast path and a real sshd
//! passing the same suite unchanged is the proof. The unstated one is that the
//! fan-out engine above it should not know what SSH is.

use std::future::Future;
use std::pin::Pin;

use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWriteExt as _};
use tokio::process::Command;

use crate::inventory::Host;

/// A boxed future, so [`Transport`] stays object-safe and the executor can hold
/// a `dyn Transport` without knowing which implementation it has.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// How much of one command's output is kept in memory before it is dropped.
///
/// The outgoing script has a ceiling (`crate::render::SCRIPT_CEILING`), a log
/// read has one (the `max_bytes` every caller passes), and a job's on-target
/// log has one. The output coming *back* from an interactive command had none:
/// it was collected into a `Vec<u8>` that grew for as long as the command
/// wrote, so `run @all -- cat /dev/urandom` — or an ordinary mistyped command —
/// was a memory-exhaustion bug in whatever process issued it, which for
/// `serve` is a long-lived server holding sixteen of them at once.
///
/// Eight mebibytes: far above any output a person reads or an agent parses,
/// far below what a fan-out can afford to hold per host. A command that
/// exceeds it keeps its first eight mebibytes and says so, rather than being
/// silently shortened.
pub const OUTPUT_CEILING_BYTES: usize = 8 << 20;

/// Maximum text carried by one streaming transport chunk.
///
/// Chunk size is a separate bound from retained command output and from the
/// line remainder. A consumer can therefore make progress even when a target
/// writes one very long line, and a transport implementation cannot hand one
/// arbitrarily large allocation to the fan-out pump.
pub const STREAM_CHUNK_CEILING_BYTES: usize = 64 << 10;

/// Maximum bytes retained for one no-newline line remainder.
///
/// This is deliberately independent from [`OUTPUT_CEILING_BYTES`]. A command
/// may retain eight mebibytes for its final envelope while a streaming consumer
/// only needs a small bounded fragment to preserve line structure.
pub const LINE_REMAINDER_CEILING_BYTES: usize = 64 << 10;

/// Compatibility aliases used by callers that name limits as maxima.
pub const MAX_STREAM_CHUNK_BYTES: usize = STREAM_CHUNK_CEILING_BYTES;
/// Compatibility alias for the per-line remainder ceiling.
pub const MAX_LINE_REMAINDER_BYTES: usize = LINE_REMAINDER_CEILING_BYTES;

/// What a remote command left behind.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExecOutcome {
    /// The command's exit status, when the remote end reported one.
    ///
    /// `None` means the channel closed without a status — a signalled process,
    /// or a server that did not send one.
    pub exit: Option<i32>,
    /// Everything the command wrote to standard output.
    pub stdout: String,
    /// Everything the command wrote to standard error.
    pub stderr: String,
    /// Whether either stream hit [`OUTPUT_CEILING_BYTES`] and was cut short.
    ///
    /// Reported rather than implied: output that stops at a round number with
    /// nothing said is indistinguishable from a command that stopped there.
    pub truncated: bool,
}

/// Why a host could not be operated on.
///
/// These are transport-level failures, distinct from a command that ran and
/// failed. The distinction is the whole reason [`crate::contract::HostStatus`]
/// has an `Unreachable` variant.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TransportError {
    /// The host did not answer within the connect timeout.
    ///
    /// Retryable. The host is classified `unreachable`, and the rest of the
    /// fan-out continues.
    #[error("could not reach {host}: {message}")]
    Unreachable {
        /// The host that did not answer.
        host: String,
        /// What the underlying client said.
        message: String,
    },
    /// The host answered but refused the credentials.
    ///
    /// Not retryable: retrying an authentication failure just locks accounts.
    #[error("authentication failed for {host}: {message}")]
    AuthFailed {
        /// The host that refused.
        host: String,
        /// What the underlying client said.
        message: String,
    },
    /// The session was established but no channel could be opened on it.
    ///
    /// Distinct from [`Self::ExecFailed`] because of *when* it happens: no exec
    /// request has been written, so the remote command demonstrably has not
    /// started and one retry on a fresh session cannot run anything twice.
    /// `ExecFailed` used to cover this case too, and the retry that keyed on it
    /// could therefore re-send a job launch, a `kill` or an rsync whose request
    /// had already reached the wire.
    #[error("could not open a channel on {host}: {message}")]
    ChannelOpenFailed {
        /// The host whose channel could not be opened.
        host: String,
        /// What the underlying client said.
        message: String,
    },
    /// The session was established but the command could not be started.
    ///
    /// This means the command was *not* started: the exec request
    /// could not be sent on the channel, the command could not be rendered
    /// (no supported decoder, an unusable SSH configuration or `ProxyJump`), or
    /// a local `spawn` failed. A launch path may treat it as proof of a
    /// non-launch and return capacity. Anything that goes wrong once the
    /// request has been handed to the session or the child exists is
    /// [`Self::PostSpawnFailed`], never this.
    #[error("could not execute on {host}: {message}")]
    ExecFailed {
        /// The host.
        host: String,
        /// What went wrong.
        message: String,
    },
    /// The command was started, and the transport failed afterwards.
    ///
    /// Pipe capture, a bounded read, `wait`, or an SSH channel write after the
    /// exec request was accepted. The child exists — it may be running right
    /// now — so no launch path may treat this as proof of a non-launch, and
    /// `run` reports it as `failed` without a replay. `ExecFailed` used to
    /// cover these too, and a post-spawn plumbing fault could therefore let a
    /// job launch be retried and start a second copy.
    #[error("{host}: command started but the transport failed afterwards: {message}")]
    PostSpawnFailed {
        /// The host.
        host: String,
        /// What went wrong after the command started.
        message: String,
    },
    /// The command exceeded its timeout and was abandoned.
    ///
    /// Not retryable: the command may still be running on the host.
    #[error("command on {host} exceeded its {timeout_ms} ms timeout")]
    TimedOut {
        /// The host.
        host: String,
        /// The timeout that elapsed.
        timeout_ms: u64,
    },
    /// An idempotent read was abandoned at its deadline by [`within`].
    ///
    /// Distinct from [`Self::TimedOut`] because of what was abandoned: a
    /// session listing, a pane dump or a cold host's capability probe in
    /// front of one, never a command with an effect. The read may still be
    /// running there too, but running it again changes nothing, so this one
    /// is retryable. Folding it into `TimedOut` made every face refuse a
    /// refresh of a listing as though it were a second `git pull`.
    #[error("read on {host} did not finish within its {timeout_ms} ms deadline")]
    ReadTimedOut {
        /// The host.
        host: String,
        /// The deadline that elapsed.
        timeout_ms: u64,
    },
}

impl TransportError {
    /// The host this failure concerns.
    #[must_use]
    pub fn host(&self) -> &str {
        match self {
            Self::Unreachable { host, .. }
            | Self::AuthFailed { host, .. }
            | Self::ChannelOpenFailed { host, .. }
            | Self::ExecFailed { host, .. }
            | Self::PostSpawnFailed { host, .. }
            | Self::TimedOut { host, .. }
            | Self::ReadTimedOut { host, .. } => host,
        }
    }

    /// Whether retrying could plausibly succeed *and* could not repeat work.
    ///
    /// `Unreachable`, which means no connection was established and so the
    /// command demonstrably never ran; and `ReadTimedOut`, which only
    /// [`within`] raises, over reads that are safe to repeat.
    ///
    /// **A timeout is deliberately not retryable**, and it used to be. The
    /// timeout wraps the whole exec — connection *and* execution — so a host
    /// that took too long may well be one where the command is running right
    /// now. Retrying then starts a second copy: `--retries 3` on a `git pull`
    /// that took a moment too long is three of them. The flag's own help has
    /// always said "retry a host that was **unreachable** this many times", so
    /// this is the behaviour the documentation already described.
    ///
    /// The connection-phase timeout is genuinely safe to retry and is
    /// indistinguishable from the other kind at this level, so both are
    /// refused. Failing closed costs a retry that would have worked; failing
    /// open costs a command that ran twice. A read deadline is the exception
    /// that can be told apart: the caller declared the operation an
    /// idempotent read by wrapping it in [`within`], so it is
    /// [`Self::ReadTimedOut`] and is retryable.
    ///
    /// Authentication failures are not retryable either: repeating them
    /// achieves nothing and, on hosts with lockout policies, achieves something
    /// worse than nothing.
    ///
    /// A [`Self::PostSpawnFailed`] is the timeout's case made explicit: the
    /// child exists, so a retry is a second copy.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Unreachable { .. } | Self::ReadTimedOut { .. })
    }
}

/// Awaits a read-only exchange with `host`, abandoning it after `deadline`.
///
/// A host that completes the SSH handshake and then never finishes the
/// command — a wedged tmux server, a hung filesystem under the probe — holds
/// the native transport for as long as the channel stays open, which is
/// forever: it waits for the channel to close and has no bound of its own.
/// This is that bound for reads that are safe to abandon (session listing and
/// pane reads), applied to the whole operation, so a cold host's capability
/// probe and connection count against it too.
///
/// The elapsed bound is [`TransportError::ReadTimedOut`]: the host is
/// classified unreachable, as on a command timeout, but retryable, because
/// what was abandoned is a read and asking again cannot repeat an effect. It
/// used to be [`TransportError::TimedOut`], whose refusal is right for a
/// command that may be running and wrong for a listing a face wants to
/// refresh. A failure of `operation` itself, a command timeout included,
/// passes through with its own verdict. `Duration::ZERO` means no bound, as
/// `RunOptions::timeout` reads it.
///
/// Mutating job-engine scripts must not be wrapped in this: abandoning one
/// leaves an outcome nobody observed, and the retryable verdict this
/// reports would then invite a second copy.
///
/// # Errors
///
/// Whatever `operation` fails with, or [`TransportError::ReadTimedOut`] when
/// the bound elapses first.
pub async fn within<T, E>(
    host: &str,
    deadline: std::time::Duration,
    operation: impl Future<Output = Result<T, E>>,
) -> Result<T, E>
where
    E: From<TransportError>,
{
    if deadline.is_zero() {
        return operation.await;
    }
    match tokio::time::timeout(deadline, operation).await {
        Ok(result) => result,
        Err(_) => Err(E::from(TransportError::ReadTimedOut {
            host: host.to_owned(),
            timeout_ms: u64::try_from(deadline.as_millis()).unwrap_or(u64::MAX),
        })),
    }
}

impl ExecOutcome {
    /// Truncates both output streams to `max_bytes` and reports whether either
    /// stream was shortened.
    ///
    /// Transport implementations should enforce their cap while reading so a
    /// producer cannot exhaust memory first. This method is also used at the
    /// executor boundary as a defense against a custom transport that returns
    /// an oversized outcome.
    pub fn cap_output(&mut self, max_bytes: usize) -> bool {
        let stdout_truncated = crate::contract::truncate_utf8(&mut self.stdout, max_bytes);
        let stderr_truncated = crate::contract::truncate_utf8(&mut self.stderr, max_bytes);
        self.truncated |= stdout_truncated || stderr_truncated;
        stdout_truncated || stderr_truncated
    }
}

/// Something that can run a command string on a host.
///
/// Implementations receive the command **already rendered for the wire** by
/// [`crate::render::WireCommand`]. A transport must never do its own quoting:
/// the escaping problem is solved once, above this seam, and re-solving it here
/// is how it gets solved differently.
pub trait Transport: Send + Sync {
    /// Returns the effective target identity used when binding an approval.
    ///
    /// The default is the typed inventory host projection, which gives local
    /// and test transports a stable identity without asking them to duplicate
    /// the inventory model. A native transport that resolves aliases or
    /// applies connection policy overrides this with the values that actually
    /// select a target. This lookup is synchronous: it must happen before the
    /// approval gate and must not open a connection or probe a host.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError`] when the transport cannot produce an
    /// identity for the host.
    fn approval_identity(&self, host: &Host) -> Result<serde_json::Value, TransportError> {
        serde_json::to_value(host).map_err(|error| TransportError::ExecFailed {
            host: host.name.clone(),
            message: format!("could not serialize transport identity: {error}"),
        })
    }

    /// Selects the wire decoder for the actual target behind `host`.
    ///
    /// The default keeps test and non-SSH transports compatible with callers
    /// that already supplied a decoder. Native SSH overrides this hook to use
    /// its cached, capability-probed spelling; the cache key belongs to the
    /// resolved target rather than the inventory alias. Resolving here, before
    /// a [`crate::render::Script`] is rendered, is what keeps stdin environment
    /// frames decodable on BSD hosts as well as GNU hosts.
    fn wire_command_for<'a>(
        &'a self,
        _host: &'a Host,
        wire: &'a crate::render::WireCommand,
    ) -> BoxFuture<'a, Result<crate::render::WireCommand, TransportError>> {
        let wire = wire.clone();
        Box::pin(async move { Ok(wire) })
    }

    /// Runs `command` on `host`.
    ///
    /// `stdin` is written to the remote command's standard input and the
    /// channel is then closed. This is the path secrets take — never
    /// argv, which is world-readable through `/proc/<pid>/cmdline`.
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>>;

    /// Runs `command` while retaining at most `max_bytes` per output stream.
    ///
    /// The default is a compatibility fallback for transports implemented
    /// outside this crate: it applies the limit after their existing `exec`
    /// future returns. It bounds the returned outcome, but cannot constrain
    /// allocations made by a custom implementation before that future returns;
    /// native transports override it so their reader itself never allocates
    /// beyond the operation's aggregate budget.
    fn exec_with_limit<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            let mut outcome = self.exec(host, command, stdin).await?;
            outcome.cap_output(max_bytes);
            Ok(outcome)
        })
    }

    /// Runs `command`, handing output to `chunks` as it arrives.
    ///
    /// The default implementation runs to completion and delivers the result in
    /// one piece. That is correct and it is not a stream, which is exactly what
    /// `run --stream` did for a long time: it split a *finished* command's
    /// output into per-line events, so a training run printing an epoch a
    /// minute produced nothing for an hour and then an hour of lines at once —
    /// while the page explaining why streaming exists said an envelope "cannot
    /// express a stream without buffering it to completion".
    ///
    /// A transport that can do better overrides this. [`SshTransport`] and a
    /// production [`LocalTransport`] do; the fixture form keeps its historical
    /// completion-first behavior so existing conformance tests remain stable.
    ///
    /// [`SshTransport`]: crate::ssh::SshTransport
    fn exec_streaming<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        chunks: tokio::sync::mpsc::Sender<Chunk>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            let mut outcome = self.exec(host, command, stdin).await?;
            // Keep the fallback transport contract identical to native
            // streaming implementations. A custom `exec` implementation may
            // still return an old, unbounded outcome; cap it before exposing
            // any chunks to the stream pump.
            outcome.cap_output(OUTPUT_CEILING_BYTES);
            for (stream, text) in [
                (crate::contract::Stream::Stdout, &outcome.stdout),
                (crate::contract::Stream::Stderr, &outcome.stderr),
            ] {
                if !text.is_empty() {
                    send_bounded_chunks(&chunks, stream, text).await;
                }
            }
            Ok(outcome)
        })
    }

    /// Runs `command` as a stream while retaining at most `max_bytes` per
    /// output stream.
    ///
    /// This has the same compatibility fallback as [`Self::exec_with_limit`].
    /// The fallback applies the cap only after the custom streaming future
    /// returns, so it cannot bound allocations or chunks that implementation
    /// makes before then. A native transport can override both methods to apply
    /// the limit while reading and while forwarding chunks to the bounded event
    /// pump.
    fn exec_streaming_with_limit<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        chunks: tokio::sync::mpsc::Sender<Chunk>,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            let mut outcome = self.exec_streaming(host, command, stdin, chunks).await?;
            outcome.cap_output(max_bytes);
            Ok(outcome)
        })
    }
}

/// A piece of a running command's output, as it arrived.
///
/// Not a line: a transport packet may end wherever the network happened to
/// split it, including mid-line or mid-character, before the transport's
/// decoder runs. `Chunk.text` is always valid UTF-8, and shared chunking keeps
/// scalar values whole; whoever turns chunks into lines owns the line
/// remainder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunk {
    /// Which of the command's two output streams this came from.
    pub stream: crate::contract::Stream,
    /// The bytes, as text.
    pub text: String,
}

/// Sends text as UTF-8-safe, independently bounded chunks.
///
/// The function is public so native transports can use the same worker
/// contract. It never splits a Unicode scalar value; a chunk boundary may
/// still split a logical line, which is why [`crate::exec`] owns line assembly.
pub async fn send_bounded_chunks(
    chunks: &tokio::sync::mpsc::Sender<Chunk>,
    stream: crate::contract::Stream,
    text: &str,
) {
    let mut start = 0;
    while start < text.len() {
        let mut end = start
            .saturating_add(STREAM_CHUNK_CEILING_BYTES)
            .min(text.len());
        while end > start && !text.is_char_boundary(end) {
            end -= 1;
        }
        if end == start {
            // The ceiling is non-zero, so this can only occur if a future
            // constant is changed to an impossible value. Advance one scalar
            // defensively rather than looping forever.
            end = text[start..]
                .char_indices()
                .nth(1)
                .map_or(text.len(), |(offset, _)| start + offset);
        }
        if chunks
            .send(Chunk {
                stream,
                text: text[start..end].to_owned(),
            })
            .await
            .is_err()
        {
            return;
        }
        start = end;
    }
}

/// Appends the original byte prefix to a bounded raw-output buffer.
/// Returns whether input was discarded or the full buffer ends in invalid UTF-8.
///
/// A target may split a multi-byte sequence across channel packets. Incomplete
/// bytes are retained below the cap and become valid when the next packet
/// arrives. A full buffer stays full until [`finalize_bounded_bytes`] removes
/// its invalid suffix: trimming earlier would reopen capacity and stitch later
/// bytes onto a prefix from before the discarded scalar. Callers must finalize
/// before decoding a capped buffer, and must not append after finalization.
pub fn retain_bounded_bytes(buffer: &mut Vec<u8>, data: &[u8], max_bytes: usize) -> bool {
    if buffer.len() >= max_bytes {
        return !data.is_empty();
    }
    let room = max_bytes - buffer.len();
    let count = data.len().min(room);
    buffer.extend_from_slice(&data[..count]);
    count < data.len() || (buffer.len() == max_bytes && std::str::from_utf8(buffer).is_err())
}

/// Drops an incomplete or invalid UTF-8 suffix after the source reaches EOF.
///
/// [`retain_bounded_bytes`] deliberately keeps an incomplete scalar while more
/// channel data may still arrive. At EOF there is no continuation left to join
/// it with, so decoding it with `from_utf8_lossy` would manufacture a
/// replacement character and make the retained output look complete.
pub fn finalize_bounded_bytes(buffer: &mut Vec<u8>) -> bool {
    match std::str::from_utf8(buffer) {
        Ok(_) => false,
        Err(error) => {
            buffer.truncate(error.valid_up_to());
            true
        }
    }
}

/// Decodes finished output as `from_utf8_lossy` does, without copying it.
///
/// Output is valid UTF-8 nearly always, and a stream holds up to
/// [`OUTPUT_CEILING_BYTES`]: borrowing it for `from_utf8_lossy` and then
/// owning the result copied every byte once more at the end of every command.
/// The buffer becomes the string; only invalid bytes take the lossy path.
pub(crate) fn utf8_lossy_owned(bytes: Vec<u8>) -> String {
    String::from_utf8(bytes)
        .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned())
}

/// Reads a process stream while retaining at most `max_bytes`.
pub(crate) async fn read_bounded<R>(
    mut reader: R,
    max_bytes: usize,
) -> Result<(Vec<u8>, bool), std::io::Error>
where
    R: AsyncRead + Unpin,
{
    let mut output = Vec::new();
    let mut scratch = vec![0u8; STREAM_CHUNK_CEILING_BYTES];
    let mut truncated = false;
    loop {
        let count = reader.read(&mut scratch).await?;
        if count == 0 {
            break;
        }
        truncated |= retain_bounded_bytes(&mut output, &scratch[..count], max_bytes);
    }
    truncated |= finalize_bounded_bytes(&mut output);
    Ok((output, truncated))
}

/// Reads a process stream with the same retained-output bound while forwarding
/// retained bytes as they arrive. A closed consumer never stops the read: the
/// child still gets drained and reaped, while the sender simply drops chunks.
async fn read_bounded_streaming<R>(
    mut reader: R,
    max_bytes: usize,
    chunks: tokio::sync::mpsc::Sender<Chunk>,
    stream: crate::contract::Stream,
) -> Result<(Vec<u8>, bool), std::io::Error>
where
    R: AsyncRead + Unpin,
{
    let mut output = Vec::new();
    let mut scratch = vec![0u8; STREAM_CHUNK_CEILING_BYTES];
    let mut emitted = 0;
    let mut truncated = false;
    loop {
        let count = reader.read(&mut scratch).await?;
        if count == 0 {
            break;
        }
        truncated |= retain_bounded_bytes(&mut output, &scratch[..count], max_bytes);
        emit_valid_prefix(&output, &mut emitted, &chunks, stream).await;
    }
    truncated |= finalize_bounded_bytes(&mut output);
    // `finalize_bounded_bytes` drops an incomplete scalar at EOF. Any complete
    // prefix left behind is still part of the returned outcome and must reach
    // the stream before the operation closes.
    emitted = emitted.min(output.len());
    emit_valid_prefix(&output, &mut emitted, &chunks, stream).await;
    Ok((output, truncated))
}

/// Emits only complete UTF-8 scalars from the retained prefix.
///
/// A pipe read may end in the middle of a scalar. Keep that suffix in the
/// retained buffer until the next read completes it; lossy decoding there
/// would make streamed text differ from the final bounded outcome.
async fn emit_valid_prefix(
    output: &[u8],
    emitted: &mut usize,
    chunks: &tokio::sync::mpsc::Sender<Chunk>,
    stream: crate::contract::Stream,
) {
    while *emitted < output.len() {
        match std::str::from_utf8(&output[*emitted..]) {
            Ok(text) => {
                send_bounded_chunks(chunks, stream, text).await;
                *emitted = output.len();
            }
            Err(error) => {
                let end = *emitted + error.valid_up_to();
                if end == *emitted {
                    // Either an incomplete scalar, which may become valid on
                    // the next read, or an invalid byte, which finalization
                    // will discard. Do not manufacture a replacement here.
                    break;
                }
                let Ok(text) = std::str::from_utf8(&output[*emitted..end]) else {
                    break;
                };
                send_bounded_chunks(chunks, stream, text).await;
                *emitted = end;
            }
        }
    }
}

/// An in-process transport that runs commands through the local shell.
///
/// This is the conformance suite's fast path, and it is genuinely useful beyond
/// tests: it executes the same rendered wire command a real host would receive,
/// so the rendering layer is exercised end to end without a network.
///
/// It is not a substitute for the real thing. It cannot produce a partition, a
/// reboot, or an authentication failure, which is exactly why the design
/// insists a containerized sshd passes the same suite.
///
/// Every command runs with its own `TMPDIR` rather than the one this process
/// inherited. A supervised run keeps its markers in
/// `${TMPDIR:-/tmp}/spacedeck-<uid>/`, and a stand-in "host" that is
/// really this account on this machine would otherwise create, write and
/// race over the operator's own supervision directory every time a test
/// suite ran — and a test that plants a hostile directory there would plant
/// it for the operator. The directory is made on first use, shared by clones,
/// and removed when the last clone is dropped; [`Self::with_tmpdir`] names one
/// explicitly instead.
#[derive(Debug, Clone, Default)]
pub struct LocalTransport {
    /// Hosts that should behave as though unreachable, by inventory name.
    ///
    /// Lets a test exercise partial failure — the case the CLI's exit-code
    /// contract exists for — without unplugging anything.
    pub unreachable: Vec<String>,
    /// The `TMPDIR` every command runs with, when the caller chose one.
    ///
    /// `None` uses a private directory this transport creates and removes. A
    /// chosen directory is the caller's and is never removed.
    pub tmpdir: Option<std::path::PathBuf>,
    /// The private directory used when [`Self::tmpdir`] is `None`.
    scratch: std::sync::Arc<std::sync::OnceLock<Option<ScratchTmp>>>,
    /// A caller-owned, sanitized process context for production local hosts.
    ///
    /// The default remains the fixture transport's inherited process context;
    /// production routing opts into this field explicitly so existing tests
    /// keep their exact environment and scratch-directory behavior.
    process: Option<std::sync::Arc<LocalProcessContext>>,
}

/// A private temporary directory removed when its last owner is dropped.
#[derive(Debug)]
struct ScratchTmp(std::path::PathBuf);

impl ScratchTmp {
    /// Creates a fresh mode-0700 directory under the process's temporary
    /// directory, or `None` when that is impossible.
    fn create() -> Option<Self> {
        use std::sync::atomic::{AtomicU64, Ordering};

        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_nanos());
        let path = std::env::temp_dir().join(format!(
            "spacedeck-local-transport-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        #[cfg_attr(not(unix), allow(unused_mut))]
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(&path).ok()?;
        Some(Self(path))
    }
}

impl Drop for ScratchTmp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The process context used by a production local child.
///
/// This is deliberately separate from [`LocalTransport`]'s fixture defaults.
/// A production local host is the operator's account, so a child gets only
/// the small set of values a remote login shell would need. In particular,
/// the caller's `SPACEDECK_*` variables and `SSH_AUTH_SOCK` never cross this
/// boundary.
#[derive(Debug, Clone)]
pub(crate) struct LocalProcessContext {
    /// The process home and initial working directory.
    pub(crate) home: std::path::PathBuf,
    /// The account name presented to the child.
    pub(crate) user: String,
    /// The baseline payload path before a rendered job's host path is applied.
    pub(crate) path: String,
    /// The locale presented to the child.
    pub(crate) lang: String,
    /// Caller-owned temporary root. It is never removed by the transport.
    pub(crate) tmpdir: std::path::PathBuf,
    /// A bounded, validated terminal name for foreground attachment only.
    ///
    /// Async payload and discovery children deliberately do not receive this
    /// value; terminal capability lookup is the one foreground exception.
    pub(crate) term: Option<String>,
}

impl LocalTransport {
    /// Returns the cached production process context, when this transport is
    /// routed through the local production backend.
    pub(crate) fn process_context(&self) -> Option<&LocalProcessContext> {
        self.process.as_deref()
    }
}

impl LocalTransport {
    /// Creates a transport where every host is reachable.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Marks a host as unreachable.
    #[must_use]
    pub fn with_unreachable(mut self, host: impl Into<String>) -> Self {
        self.unreachable.push(host.into());
        self
    }

    /// Runs every command with `TMPDIR` set to `path`.
    ///
    /// For a test that shapes the temporary directory a target sees — a
    /// planted or loose supervision directory, say. The directory is not
    /// created or removed here.
    #[must_use]
    pub fn with_tmpdir(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.tmpdir = Some(path.into());
        self
    }

    /// Uses a sanitized, caller-owned process context for production routing.
    ///
    /// This is crate-visible because the router owns the policy for creating
    /// the context. Keeping the fixture constructor separate preserves the
    /// existing `LocalTransport::new()` behavior used by unit and protocol
    /// tests.
    #[must_use]
    #[cfg_attr(not(unix), allow(dead_code))] // local execution is Unix-only
    pub(crate) fn with_process_context(mut self, context: LocalProcessContext) -> Self {
        self.process = Some(std::sync::Arc::new(context));
        self
    }

    /// Applies the production local process context to a synchronous child.
    ///
    /// This is separate from the async transport path because local session
    /// attachment starts a foreground `std::process::Command`. A production
    /// context is required; the fixture transport must never silently turn an
    /// inherited test environment into a production command environment.
    pub(crate) fn configure_process_command(
        &self,
        command: &mut std::process::Command,
        host_path: Option<&str>,
    ) -> Result<(), &'static str> {
        let context = self
            .process
            .as_deref()
            .ok_or("production local process context is unavailable")?;
        context.configure_process_command(command, host_path);
        Ok(())
    }

    /// The `TMPDIR` a command runs with, when one could be arranged.
    fn command_tmpdir(&self) -> Option<&std::path::Path> {
        match &self.tmpdir {
            Some(path) => Some(path),
            None => self
                .scratch
                .get_or_init(ScratchTmp::create)
                .as_ref()
                .map(|scratch| scratch.0.as_path()),
        }
    }
}

impl LocalProcessContext {
    /// Configures a synchronous child with the same environment as the async
    /// production local transport. `host_path` follows the payload renderer:
    /// when present it replaces the baseline PATH for that host.
    fn configure_process_command(
        &self,
        command: &mut std::process::Command,
        host_path: Option<&str>,
    ) {
        command
            .env_clear()
            .current_dir(&self.home)
            .env("HOME", &self.home)
            .env("USER", &self.user)
            .env("PATH", host_path.unwrap_or(&self.path))
            .env("LANG", &self.lang)
            .env("TMPDIR", &self.tmpdir);
        if let Some(term) = &self.term {
            command.env("TERM", term);
        }
    }
}

impl Transport for LocalTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.exec_local(host, command, stdin, None, OUTPUT_CEILING_BYTES)
    }

    fn exec_with_limit<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.exec_local(host, command, stdin, None, max_bytes)
    }

    fn exec_streaming<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        chunks: tokio::sync::mpsc::Sender<Chunk>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.exec_streaming_with_limit(host, command, stdin, chunks, OUTPUT_CEILING_BYTES)
    }

    fn exec_streaming_with_limit<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        chunks: tokio::sync::mpsc::Sender<Chunk>,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        if self.process.is_some() {
            return self.exec_local(host, command, stdin, Some(chunks), max_bytes);
        }
        Box::pin(async move {
            let outcome = self
                .exec_local(host, command, stdin, None, max_bytes)
                .await?;
            for (stream, text) in [
                (crate::contract::Stream::Stdout, &outcome.stdout),
                (crate::contract::Stream::Stderr, &outcome.stderr),
            ] {
                if !text.is_empty() {
                    send_bounded_chunks(&chunks, stream, text).await;
                }
            }
            Ok(outcome)
        })
    }
}

impl LocalTransport {
    fn command(&self, host: &Host, command: &str) -> Command {
        // `sh -c` here stands in for the login shell an SSH exec would go
        // through, so the wire command is parsed by a shell exactly as it
        // would be on a target.
        let mut child = Command::new("/bin/sh");
        child.arg("-c").arg(command);
        if let Some(context) = &self.process {
            // Production local execution is account-level authority, so
            // preserve only the values spacedeck deliberately promises.
            // This also prevents inherited SPACEDECK_* and SSH_AUTH_SOCK
            // values from becoming ambient child input.
            child
                .env_clear()
                .current_dir(&context.home)
                .env("HOME", &context.home)
                .env("USER", &context.user)
                .env("PATH", host.path.as_deref().unwrap_or(&context.path))
                .env("LANG", &context.lang)
                .env("TMPDIR", &context.tmpdir);
        } else if let Some(tmpdir) = self.command_tmpdir() {
            child.env("TMPDIR", tmpdir);
        }
        child
    }

    fn spawn_child(
        &self,
        host: &Host,
        command: &str,
    ) -> Result<tokio::process::Child, TransportError> {
        self.command(host, command)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            // Cancellation owns this direct child only. Detached jobs already
            // have their own sessions and launch-owned group control.
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| TransportError::ExecFailed {
                host: host.name.clone(),
                message: e.to_string(),
            })
    }

    fn exec_local<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        chunks: Option<tokio::sync::mpsc::Sender<Chunk>>,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            if self.unreachable.iter().any(|h| h == &host.name) {
                return Err(TransportError::Unreachable {
                    host: host.name.clone(),
                    message: "simulated unreachable host".to_owned(),
                });
            }

            let mut child = self.spawn_child(host, command)?;
            // Every failure from here is post-spawn: a caller must never
            // interpret a failed write/read/wait as permission to retry.
            let failed = |message| TransportError::PostSpawnFailed {
                host: host.name.clone(),
                message,
            };
            let input = child
                .stdin
                .take()
                .ok_or_else(|| failed("local stdin pipe was not available".to_owned()))?;
            let stdout = child
                .stdout
                .take()
                .ok_or_else(|| failed("local stdout pipe was not available".to_owned()))?;
            let stderr = child
                .stderr
                .take()
                .ok_or_else(|| failed("local stderr pipe was not available".to_owned()))?;
            // A child may fill either output pipe before it reads input.
            // Start all three directions together; each reader keeps draining
            // after its retention cap or receiver closes.
            let io = tokio::try_join!(
                write_local_stdin(input, stdin),
                read_local_output(
                    stdout,
                    max_bytes,
                    chunks.clone(),
                    crate::contract::Stream::Stdout
                ),
                read_local_output(stderr, max_bytes, chunks, crate::contract::Stream::Stderr),
            );
            let ((), stdout, stderr) = match io {
                Ok(output) => output,
                Err(error) => {
                    // try_join drops the pipe futures before cleanup. Retain
                    // the Child handle through wait instead of leaving a live
                    // command or zombie after a failed environment write.
                    let _ = child.start_kill();
                    let cleanup = child.wait().await;
                    let message = match cleanup {
                        Ok(_) => error.to_string(),
                        Err(wait) => format!("{error}; could not reap local child: {wait}"),
                    };
                    return Err(failed(message));
                }
            };
            let status = child.wait().await.map_err(|e| failed(e.to_string()))?;
            Ok(ExecOutcome {
                exit: status.code(),
                stdout: utf8_lossy_owned(stdout.0),
                stderr: utf8_lossy_owned(stderr.0),
                truncated: stdout.1 || stderr.1,
            })
        })
    }
}

/// Delivers private framed input and closes the pipe to signal EOF.
async fn write_local_stdin(
    mut pipe: tokio::process::ChildStdin,
    stdin: Option<&[u8]>,
) -> Result<(), std::io::Error> {
    if let Some(bytes) = stdin {
        pipe.write_all(bytes).await.map_err(|error| {
            std::io::Error::new(
                error.kind(),
                format!("could not send the environment payload: {error}"),
            )
        })?;
    }
    Ok(())
}

async fn read_local_output<R: AsyncRead + Unpin>(
    reader: R,
    max_bytes: usize,
    chunks: Option<tokio::sync::mpsc::Sender<Chunk>>,
    stream: crate::contract::Stream,
) -> Result<(Vec<u8>, bool), std::io::Error> {
    match chunks {
        Some(chunks) => read_bounded_streaming(reader, max_bytes, chunks, stream).await,
        None => read_bounded(reader, max_bytes).await,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod retry_tests {
    use super::*;

    #[test]
    fn only_an_unestablished_connection_is_retried() {
        // The rule is not "could this succeed next time" but "could this have
        // already run". A host that was never reached demonstrably did not run
        // the command; every other failure might have.
        assert!(
            TransportError::Unreachable {
                host: "h".to_owned(),
                message: "no route".to_owned(),
            }
            .is_retryable()
        );

        // A timeout wraps connection *and* execution, so the command may be
        // running right now. `--retries 3` on a `git pull` that took a moment
        // too long used to mean three of them.
        assert!(
            !TransportError::TimedOut {
                host: "h".to_owned(),
                timeout_ms: 30_000,
            }
            .is_retryable()
        );

        // Repeating an auth failure achieves nothing, and on a host with a
        // lockout policy achieves something worse.
        assert!(
            !TransportError::AuthFailed {
                host: "h".to_owned(),
                message: "denied".to_owned(),
            }
            .is_retryable()
        );

        // A channel that could not be opened means no exec request was written,
        // so the transport's own one-retry on a fresh session is safe. It is
        // still not *fan-out* retryable: the transport has already tried twice
        // by the time this reaches the executor.
        assert!(
            !TransportError::ChannelOpenFailed {
                host: "nova".to_owned(),
                message: "channel open failed".to_owned(),
            }
            .is_retryable()
        );
        assert_eq!(
            TransportError::ChannelOpenFailed {
                host: "nova".to_owned(),
                message: "channel open failed".to_owned(),
            }
            .host(),
            "nova"
        );

        // The command was rejected before it started, but this variant is also
        // what a chained-ProxyJump refusal uses — retrying either is pointless.
        assert!(
            !TransportError::ExecFailed {
                host: "h".to_owned(),
                message: "no channel".to_owned(),
            }
            .is_retryable()
        );
    }

    /// A read deadline is not a command timeout. `within` bounds only
    /// idempotent reads — listings and pane dumps — so asking again cannot
    /// repeat anything, and the timeout it reports is offered as a retry. The
    /// command timeout above it stays refused: that command may be running.
    #[tokio::test]
    async fn a_read_deadline_is_retryable_where_a_command_timeout_is_not() {
        let error = within(
            "wedged",
            std::time::Duration::from_millis(20),
            std::future::pending::<Result<(), TransportError>>(),
        )
        .await
        .unwrap_err();
        assert!(error.is_retryable(), "{error:?}");
        assert_eq!(error.host(), "wedged");
        assert!(error.to_string().contains("20 ms"), "{error}");

        // Zero is no bound, and an operation's own failure passes through
        // with its own verdict.
        let passed = within("h", std::time::Duration::ZERO, async {
            Err::<(), _>(TransportError::TimedOut {
                host: "h".to_owned(),
                timeout_ms: 5,
            })
        })
        .await
        .unwrap_err();
        assert!(!passed.is_retryable(), "{passed:?}");
    }

    /// A failure after the child exists says so, names its host and is
    /// never retried, because the command may be running right now.
    #[test]
    fn a_post_spawn_failure_is_named_and_never_retried() {
        let error = TransportError::PostSpawnFailed {
            host: "nova".to_owned(),
            message: "local stdout pipe was not available".to_owned(),
        };
        assert!(!error.is_retryable());
        assert_eq!(error.host(), "nova");
        assert_eq!(
            error.to_string(),
            "nova: command started but the transport failed afterwards: local stdout pipe was not available"
        );
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::render::{Script, WireCommand};

    #[test]
    fn finished_output_decodes_in_place_and_lossily_only_when_invalid() {
        let valid = "naïve output\n".as_bytes().to_vec();
        let address = valid.as_ptr();
        let text = utf8_lossy_owned(valid);
        assert_eq!(text, "naïve output\n");
        assert_eq!(text.as_ptr(), address, "valid output was copied");
        assert_eq!(utf8_lossy_owned(vec![b'a', 0xff, b'b']), "a\u{fffd}b");
    }

    fn host(name: &str) -> Host {
        Host {
            name: name.to_owned(),
            addr: name.to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
            reserve: None,
            identity: None,
        }
    }

    /// The conformance suite every transport must pass.
    ///
    /// Kept as free functions taking `&dyn Transport` so a future russh-backed
    /// implementation inherits it verbatim rather than growing its own.
    pub(crate) async fn conformance_a_command_runs_and_reports_its_output(t: &dyn Transport) {
        let wire = WireCommand::default()
            .render_script(&Script::new(["printf", "%s", "hello"]))
            .unwrap();
        let out = t.exec(&host("h"), &wire, None).await.unwrap();
        assert_eq!(out.stdout, "hello");
        assert_eq!(out.exit, Some(0));
    }

    pub(crate) async fn conformance_a_failing_command_reports_its_code(t: &dyn Transport) {
        let wire = WireCommand::default()
            .render_script(&Script::new(["sh", "-c", "exit 42"]))
            .unwrap();
        let out = t.exec(&host("h"), &wire, None).await.unwrap();
        assert_eq!(out.exit, Some(42));
    }

    pub(crate) async fn conformance_standard_error_is_kept_separate(t: &dyn Transport) {
        let wire = WireCommand::default()
            .render_script(&Script::new(["sh", "-c", "echo out; echo err >&2"]))
            .unwrap();
        let out = t.exec(&host("h"), &wire, None).await.unwrap();
        assert_eq!(out.stdout.trim(), "out");
        assert_eq!(out.stderr.trim(), "err");
    }

    pub(crate) async fn conformance_standard_input_reaches_the_command(t: &dyn Transport) {
        let wire = WireCommand::default()
            .render_script(&Script::new(["cat"]))
            .unwrap();
        let out = t.exec(&host("h"), &wire, Some(b"payload")).await.unwrap();
        assert_eq!(out.stdout, "payload");
    }

    pub(crate) async fn conformance_a_hostile_argument_arrives_intact(t: &dyn Transport) {
        let arg = r"a\\b 'c' $(id) `id` ;|&";
        let wire = WireCommand::default()
            .render_script(&Script::new(["printf", "%s", arg]))
            .unwrap();
        let out = t.exec(&host("h"), &wire, None).await.unwrap();
        assert_eq!(out.stdout, arg);
    }

    macro_rules! conformance_suite {
        ($name:ident, $make:expr) => {
            mod $name {
                use super::*;

                #[tokio::test]
                async fn a_command_runs_and_reports_its_output() {
                    conformance_a_command_runs_and_reports_its_output(&$make).await;
                }
                #[tokio::test]
                async fn a_failing_command_reports_its_code() {
                    conformance_a_failing_command_reports_its_code(&$make).await;
                }
                #[tokio::test]
                async fn standard_error_is_kept_separate() {
                    conformance_standard_error_is_kept_separate(&$make).await;
                }
                #[tokio::test]
                async fn standard_input_reaches_the_command() {
                    conformance_standard_input_reaches_the_command(&$make).await;
                }
                #[tokio::test]
                async fn a_hostile_argument_arrives_intact() {
                    conformance_a_hostile_argument_arrives_intact(&$make).await;
                }
            }
        };
    }

    conformance_suite!(local_transport, LocalTransport::new());

    #[test]
    fn retained_output_is_a_prefix_for_every_chunk_partition() {
        for text in ["", "abc", "ab€cd", "aé中🦀z"] {
            for cap in 0..=text.len() + 1 {
                let mut expected = text.to_owned();
                let expected_truncation = crate::contract::truncate_utf8(&mut expected, cap);
                for first in 0..=text.len() {
                    for second in first..=text.len() {
                        let mut buffer = Vec::new();
                        let mut truncated = false;
                        for chunk in [
                            &text.as_bytes()[..first],
                            &text.as_bytes()[first..second],
                            &text.as_bytes()[second..],
                        ] {
                            truncated |= retain_bounded_bytes(&mut buffer, chunk, cap);
                            assert!(buffer.len() <= cap);
                        }
                        truncated |= finalize_bounded_bytes(&mut buffer);
                        assert_eq!(
                            buffer,
                            expected.as_bytes(),
                            "{text:?}, cap {cap}, cuts {first}/{second}"
                        );
                        assert_eq!(truncated, expected_truncation);
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn bounded_readers_never_refill_a_cut_scalar() {
        for streaming in [false, true] {
            let (mut writer, reader) = tokio::io::duplex(1);
            let (tx, mut rx) = tokio::sync::mpsc::channel(16);
            let write = async move {
                writer.write_all("ab€cd".as_bytes()).await.unwrap();
            };
            let read = async move {
                if streaming {
                    read_bounded_streaming(reader, 3, tx, crate::contract::Stream::Stdout).await
                } else {
                    drop(tx);
                    read_bounded(reader, 3).await
                }
            };
            let ((), output) = tokio::join!(write, read);
            assert_eq!(output.unwrap(), (b"ab".to_vec(), true));
            let mut streamed = String::new();
            while let Some(chunk) = rx.recv().await {
                streamed.push_str(&chunk.text);
            }
            assert_eq!(streamed, if streaming { "ab" } else { "" });
        }
    }

    fn production_local() -> LocalTransport {
        LocalTransport::new().with_process_context(LocalProcessContext {
            home: std::env::var_os("HOME").unwrap().into(),
            user: "fixture".to_owned(),
            path: std::env::var("PATH").unwrap(),
            lang: "C.UTF-8".to_owned(),
            tmpdir: spacedeck_test_support::scratch_root(),
            term: None,
        })
    }

    async fn assert_duplex_execution(streaming: bool) {
        // Both output pipes fill before the child reads stdin. A writer that
        // waits for all input before starting its readers deadlocks here.
        let command = r#"exec python3 -c 'import sys; sys.stdout.buffer.write(b"x" * 131072); sys.stdout.buffer.flush(); sys.stderr.buffer.write(b"z" * 131072); sys.stderr.buffer.flush(); data = sys.stdin.buffer.read(); sys.exit(0 if data == b"y" * 131072 else 42)'"#;
        let input = vec![b'y'; 131_072];
        let t = production_local();
        let h = host("h");
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let output = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            if streaming {
                t.exec_streaming_with_limit(&h, command, Some(&input), tx, 8)
                    .await
            } else {
                drop(tx);
                t.exec_with_limit(&h, command, Some(&input), 8).await
            }
        })
        .await
        .expect("local stdin and output must progress concurrently")
        .unwrap();
        assert_eq!(output.exit, Some(0));
        assert_eq!(output.stdout, "xxxxxxxx");
        assert_eq!(output.stderr, "zzzzzzzz");
        assert!(output.truncated);
        let mut stdout = String::new();
        let mut stderr = String::new();
        while let Some(chunk) = rx.recv().await {
            match chunk.stream {
                crate::contract::Stream::Stdout => stdout.push_str(&chunk.text),
                crate::contract::Stream::Stderr => stderr.push_str(&chunk.text),
            }
        }
        assert_eq!(
            stdout,
            if streaming {
                output.stdout.as_str()
            } else {
                ""
            }
        );
        assert_eq!(
            stderr,
            if streaming {
                output.stderr.as_str()
            } else {
                ""
            }
        );
    }

    #[tokio::test]
    async fn local_collected_execution_drains_while_writing_stdin() {
        assert_duplex_execution(false).await;
    }

    #[tokio::test]
    async fn local_streaming_execution_drains_while_writing_stdin() {
        assert_duplex_execution(true).await;
    }

    #[tokio::test]
    async fn closed_stream_receivers_do_not_block_duplex_execution() {
        let t = production_local();
        let input = vec![b'x'; 131_072];
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        drop(rx);
        let output = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            t.exec_streaming_with_limit(&host("h"), "cat", Some(&input), tx, 8),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(output.stdout, "xxxxxxxx");
        assert_eq!(output.exit, Some(0));
        assert!(output.truncated);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn cancelling_local_io_terminates_and_reaps_the_owned_child() {
        let t = production_local();
        let h = host("h");
        let input = vec![b'x'; 131_072];
        let pid = {
            let (tx, mut rx) = tokio::sync::mpsc::channel(1);
            let execution = t.exec_streaming_with_limit(
                &h,
                "exec python3 -c 'import os,time; print(os.getpid(), flush=True); time.sleep(30)'",
                Some(&input),
                tx,
                64,
            );
            tokio::pin!(execution);
            let chunk = tokio::select! {
                output = &mut execution => panic!("child exited before cancellation: {output:?}"),
                chunk = rx.recv() => chunk.unwrap(),
                () = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("child did not start"),
            };
            chunk.text.trim().parse::<u32>().unwrap()
            // Dropping execution closes its pipes and kills only its direct
            // owned child. Tokio retains reaping responsibility.
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while std::path::Path::new(&format!("/proc/{pid}")).exists() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("cancelled transport child must be reaped");
    }

    /// On the local transport: a command that closes its
    /// stdin before the environment payload has been written makes the write
    /// fail with `EPIPE`. That must surface as `PostSpawnFailed`, not as a
    /// command that ran with a truncated environment and reported success.
    #[tokio::test]
    async fn a_failed_environment_write_is_a_post_spawn_failure() {
        let t = LocalTransport::new();
        // Larger than any pipe buffer, so the write cannot complete before
        // the reader is gone.
        let payload = vec![b'x'; 8 * 1024 * 1024];
        let err = t
            .exec(&host("h"), "exec 0<&-; exit 0", Some(&payload))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, TransportError::PostSpawnFailed { host, message }
                if host == "h" && message.contains("environment payload")),
            "{err}"
        );
        assert!(!err.is_retryable());
    }

    #[tokio::test]
    async fn an_unreachable_host_is_a_transport_error_not_a_failed_command() {
        let t = LocalTransport::new().with_unreachable("down");
        let err = t.exec(&host("down"), "true", None).await.unwrap_err();
        assert!(matches!(err, TransportError::Unreachable { .. }));
        assert!(err.is_retryable());
    }

    #[test]
    fn an_authentication_failure_is_deliberately_not_retryable() {
        let err = TransportError::AuthFailed {
            host: "h".to_owned(),
            message: "no key".to_owned(),
        };
        assert!(!err.is_retryable());
    }

    #[test]
    fn default_approval_identity_is_the_typed_host_projection() {
        let host = host("h");
        let expected = serde_json::to_value(&host).unwrap();
        assert_eq!(
            LocalTransport::new().approval_identity(&host).unwrap(),
            expected
        );
    }
}
