//! Transport trait for sending rendered commands to hosts. Implementations
//! share one conformance suite, and the fan-out engine remains transport-agnostic.

use std::future::Future;
use std::pin::Pin;

use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWriteExt as _};
use tokio::process::Command;

use crate::contract;
use crate::contract::Stream;
use crate::inventory::Host;
use crate::render::WireCommand;
use std::fs::DirBuilder;
#[cfg(unix)]
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};
use std::{env, fs, io, process, str, time as std_time};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout};
use tokio::sync::mpsc;
use tokio::time;

/// A boxed future, so [`Transport`] stays object-safe and the executor can hold
/// a `dyn Transport` without knowing which implementation it has.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Maximum output retained per command, in bytes.
///
/// Eight mebibytes bounds memory use during fan-out. Oversized output retains
/// its prefix and reports truncation.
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
    /// Not retryable: retrying an authentication failure locks accounts.
    #[error("authentication failed for {host}: {message}")]
    AuthFailed {
        /// The host that refused.
        host: String,
        /// What the underlying client said.
        message: String,
    },
    /// The session was established, but opening a channel failed.
    ///
    /// No exec request was sent, so the command did not start and may be retried
    /// on a fresh session. This differs from [`Self::ExecFailed`].
    #[error("could not open a channel on {host}: {message}")]
    ChannelOpenFailed {
        /// The host whose channel could not be opened.
        host: String,
        /// What the underlying client said.
        message: String,
    },
    /// The command could not be started.
    ///
    /// Rendering, exec-request or local spawn failure means no launch occurred.
    /// Failures after the request is accepted or the child exists are
    /// [`Self::PostSpawnFailed`], not this variant.
    #[error("could not execute on {host}: {message}")]
    ExecFailed {
        /// The host.
        host: String,
        /// What went wrong.
        message: String,
    },
    /// The command started, then the transport failed.
    ///
    /// The child may still be running. Do not treat this as a non-launch or
    /// replay it. `run` reports `failed`.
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
    /// An idempotent read exceeded its deadline in [`within`].
    ///
    /// Listings, pane dumps and capability probes may be retried. Mutating
    /// command timeouts use [`Self::TimedOut`] because their outcome is unknown.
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

    /// Whether retrying is safe and may succeed.
    ///
    /// Only [`Self::Unreachable`] (no connection, so no command ran) and
    /// [`Self::ReadTimedOut`] (a read explicitly bounded by [`within`]) qualify.
    /// Exec timeouts may leave a command running, and post-spawn failures mean
    /// the child exists; retrying either can duplicate work. Connection
    /// timeouts are indistinguishable from exec timeouts here, so fail closed.
    /// Authentication retries can trigger host lockouts.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Unreachable { .. } | Self::ReadTimedOut { .. })
    }
}

/// Awaits a read-only exchange with `host`, abandoning it after `deadline`.
///
/// The deadline covers connection and capability probing. Expiry returns the
/// retryable [`TransportError::ReadTimedOut`]. Operation errors pass through.
/// `Duration::ZERO` disables the bound. Do not wrap mutating scripts. Their
/// outcome would be unknown and retry could duplicate effects.
///
/// # Errors
///
/// Whatever `operation` fails with, or [`TransportError::ReadTimedOut`] when
/// the bound elapses first.
pub async fn within<T, E>(
    host: &str,
    deadline: Duration,
    operation: impl Future<Output = Result<T, E>>,
) -> Result<T, E>
where
    E: From<TransportError>,
{
    if deadline.is_zero() {
        return operation.await;
    }
    match time::timeout(deadline, operation).await {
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
        let stdout_truncated = contract::truncate_utf8(&mut self.stdout, max_bytes);
        let stderr_truncated = contract::truncate_utf8(&mut self.stderr, max_bytes);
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
    /// The default uses the typed inventory host projection. Native transports
    /// override it when aliases or connection policy change target selection.
    /// This synchronous lookup runs before approval and must not connect or
    /// probe the host.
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
        wire: &'a WireCommand,
    ) -> BoxFuture<'a, Result<WireCommand, TransportError>> {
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

    /// Runs `command`, passing output chunks to `chunks` as they arrive.
    ///
    /// The default waits for completion and sends one chunk. Streaming-capable
    /// transports override it. Fixtures retain completion-first behavior for
    /// conformance tests.
    ///
    /// [`SshTransport`]: crate::ssh::SshTransport
    fn exec_streaming<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        chunks: mpsc::Sender<Chunk>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            let mut outcome = self.exec(host, command, stdin).await?;
            // Keep the fallback transport contract identical to native
            // streaming implementations. A custom `exec` implementation may
            // still return an old, unbounded outcome; cap it before exposing
            // any chunks to the stream pump.
            outcome.cap_output(OUTPUT_CEILING_BYTES);
            for (stream, text) in [
                (Stream::Stdout, &outcome.stdout),
                (Stream::Stderr, &outcome.stderr),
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
        chunks: mpsc::Sender<Chunk>,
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
    pub stream: Stream,
    /// The bytes, as text.
    pub text: String,
}

/// Sends text as UTF-8-safe, independently bounded chunks.
///
/// The function is public so native transports can use the same worker
/// contract. It never splits a Unicode scalar value; a chunk boundary may
/// still split a logical line, which is why [`crate::exec`] owns line assembly.
pub async fn send_bounded_chunks(chunks: &mpsc::Sender<Chunk>, stream: Stream, text: &str) {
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

/// Appends a byte prefix and reports truncation or an incomplete UTF-8 suffix.
///
/// Retain split UTF-8 bytes below the cap for the next packet. Keep a full
/// buffer full until [`finalize_bounded_bytes`] removes an invalid suffix.
/// Finalize before decoding and do not append afterwards.
pub fn retain_bounded_bytes(buffer: &mut Vec<u8>, data: &[u8], max_bytes: usize) -> bool {
    if buffer.len() >= max_bytes {
        return !data.is_empty();
    }
    let room = max_bytes - buffer.len();
    let count = data.len().min(room);
    buffer.extend_from_slice(&data[..count]);
    count < data.len() || (buffer.len() == max_bytes && str::from_utf8(buffer).is_err())
}

/// Drops an incomplete or invalid UTF-8 suffix after the source reaches EOF.
///
/// [`retain_bounded_bytes`] deliberately keeps an incomplete scalar while more
/// channel data may still arrive. At EOF there is no continuation left to join
/// it with, so decoding it with `from_utf8_lossy` would manufacture a
/// replacement character and make the retained output look complete.
pub fn finalize_bounded_bytes(buffer: &mut Vec<u8>) -> bool {
    match str::from_utf8(buffer) {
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
) -> Result<(Vec<u8>, bool), io::Error>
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
    chunks: mpsc::Sender<Chunk>,
    stream: Stream,
) -> Result<(Vec<u8>, bool), io::Error>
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
    chunks: &mpsc::Sender<Chunk>,
    stream: Stream,
) {
    while *emitted < output.len() {
        match str::from_utf8(&output[*emitted..]) {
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
                let Ok(text) = str::from_utf8(&output[*emitted..end]) else {
                    break;
                };
                send_bounded_chunks(chunks, stream, text).await;
                *emitted = end;
            }
        }
    }
}

/// An in-process transport that runs rendered commands through the local shell.
///
/// Useful for fast conformance checks, but it cannot model network or
/// authentication failures. Commands use an isolated `TMPDIR` so supervision
/// markers do not touch the operator's state. Clones share that directory and
/// remove it when the last clone drops. [`Self::with_tmpdir`] selects one.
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
    pub tmpdir: Option<PathBuf>,
    /// The private directory used when [`Self::tmpdir`] is `None`.
    scratch: Arc<OnceLock<Option<ScratchTmp>>>,
    /// A caller-owned, sanitized process context for production local hosts.
    ///
    /// The default remains the fixture transport's inherited process context;
    /// production routing opts into this field explicitly so existing tests
    /// keep their exact environment and scratch-directory behavior.
    process: Option<Arc<LocalProcessContext>>,
}

/// A private temporary directory removed when its last owner is dropped.
#[derive(Debug)]
struct ScratchTmp(PathBuf);

impl ScratchTmp {
    /// Creates a fresh mode-0700 directory under the process's temporary
    /// directory, or `None` when that is impossible.
    fn create() -> Option<Self> {
        use std::sync::atomic::{AtomicU64, Ordering};

        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(std_time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_nanos());
        let path = env::temp_dir().join(format!(
            "spacedeck-local-transport-{}-{nanos}-{}",
            process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        #[cfg_attr(not(unix), allow(unused_mut))]
        let mut builder = DirBuilder::new();
        #[cfg(unix)]
        DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(&path).ok()?;
        Some(Self(path))
    }
}

impl Drop for ScratchTmp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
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
    pub(crate) home: PathBuf,
    /// The account name presented to the child.
    pub(crate) user: String,
    /// The baseline payload path before a rendered job's host path is applied.
    pub(crate) path: String,
    /// The locale presented to the child.
    pub(crate) lang: String,
    /// Caller-owned temporary root. It is never removed by the transport.
    pub(crate) tmpdir: PathBuf,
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
    pub fn with_tmpdir(mut self, path: impl Into<PathBuf>) -> Self {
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
        self.process = Some(Arc::new(context));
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
        command: &mut process::Command,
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
    fn command_tmpdir(&self) -> Option<&Path> {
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
    fn configure_process_command(&self, command: &mut process::Command, host_path: Option<&str>) {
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
        chunks: mpsc::Sender<Chunk>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.exec_streaming_with_limit(host, command, stdin, chunks, OUTPUT_CEILING_BYTES)
    }

    fn exec_streaming_with_limit<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        chunks: mpsc::Sender<Chunk>,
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
                (Stream::Stdout, &outcome.stdout),
                (Stream::Stderr, &outcome.stderr),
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

    fn spawn_child(&self, host: &Host, command: &str) -> Result<Child, TransportError> {
        self.command(host, command)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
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
        chunks: Option<mpsc::Sender<Chunk>>,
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
            let (input, stdout, stderr) = local_pipes(&mut child).map_err(failed)?;
            // A child may fill either output pipe before it reads input.
            // Start all three directions together; each reader keeps draining
            // after its retention cap or receiver closes.
            let io = tokio::try_join!(
                write_local_stdin(input, stdin),
                read_local_output(stdout, max_bytes, chunks.clone(), Stream::Stdout),
                read_local_output(stderr, max_bytes, chunks, Stream::Stderr),
            );
            let ((), stdout, stderr) = match io {
                Ok(output) => output,
                Err(error) => {
                    // try_join drops the pipe futures before cleanup. Retain
                    // the Child handle through wait instead of leaving a live
                    // command or zombie after a failed environment write.
                    return Err(failed(reap_after_io_failure(&mut child, &error).await));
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

/// Takes the child's three pipes, naming the first one that is missing.
fn local_pipes(child: &mut Child) -> Result<(ChildStdin, ChildStdout, ChildStderr), String> {
    let input = child
        .stdin
        .take()
        .ok_or_else(|| "local stdin pipe was not available".to_owned())?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "local stdout pipe was not available".to_owned())?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| "local stderr pipe was not available".to_owned())?;
    Ok((input, stdout, stderr))
}

/// Kills and reaps a child whose I/O failed, and returns the failure message.
async fn reap_after_io_failure(child: &mut Child, error: &io::Error) -> String {
    let _ = child.start_kill();
    let cleanup = child.wait().await;
    match cleanup {
        Ok(_) => error.to_string(),
        Err(wait) => format!("{error}; could not reap local child: {wait}"),
    }
}

/// Delivers private framed input and closes the pipe to signal EOF.
async fn write_local_stdin(mut pipe: ChildStdin, stdin: Option<&[u8]>) -> Result<(), io::Error> {
    if let Some(bytes) = stdin {
        pipe.write_all(bytes).await.map_err(|error| {
            io::Error::new(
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
    chunks: Option<mpsc::Sender<Chunk>>,
    stream: Stream,
) -> Result<(Vec<u8>, bool), io::Error> {
    match chunks {
        Some(chunks) => read_bounded_streaming(reader, max_bytes, chunks, stream).await,
        None => read_bounded(reader, max_bytes).await,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "transport/retry_tests.rs"]
mod retry_tests;
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "transport/tests.rs"]
mod tests;
