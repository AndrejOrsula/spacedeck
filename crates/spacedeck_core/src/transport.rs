//! The transport seam: how a rendered command reaches a host.
//!
//! This is a trait rather than a concrete SSH client for two reasons. The
//! stated one is testing: every implementation inherits one identical
//! conformance suite, so an in-process mock is the fast path and a real sshd
//! passing the same suite unchanged is the proof. The unstated one is that the
//! fan-out engine above it should not know what SSH is.

use std::future::Future;
use std::pin::Pin;

use tokio::io::AsyncWriteExt as _;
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
    #[error("could not execute on {host}: {message}")]
    ExecFailed {
        /// The host.
        host: String,
        /// What went wrong.
        message: String,
    },
    /// The command exceeded its timeout and was abandoned.
    #[error("command on {host} exceeded its {timeout_ms} ms timeout")]
    TimedOut {
        /// The host.
        host: String,
        /// The timeout that elapsed.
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
            | Self::TimedOut { host, .. } => host,
        }
    }

    /// Whether retrying could plausibly succeed *and* could not repeat work.
    ///
    /// Only `Unreachable`, which means no connection was established and so the
    /// command demonstrably never ran.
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
    /// open costs a command that ran twice.
    ///
    /// Authentication failures are not retryable either: repeating them
    /// achieves nothing and, on hosts with lockout policies, achieves something
    /// worse than nothing.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Unreachable { .. })
    }
}

/// Something that can run a command string on a host.
///
/// Implementations receive the command **already rendered for the wire** by
/// [`crate::render::WireCommand`]. A transport must never do its own quoting:
/// the escaping problem is solved once, above this seam, and re-solving it here
/// is how it gets solved differently.
pub trait Transport: Send + Sync {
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
    /// A transport that can do better overrides this. [`SshTransport`] does;
    /// [`LocalTransport`] does not, because a local process is not the case the
    /// feature is for and the default keeps the two honest about which is
    /// which.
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
            let outcome = self.exec(host, command, stdin).await?;
            for (stream, text) in [
                (crate::contract::Stream::Stdout, &outcome.stdout),
                (crate::contract::Stream::Stderr, &outcome.stderr),
            ] {
                if !text.is_empty() {
                    let _ = chunks
                        .send(Chunk {
                            stream,
                            text: text.clone(),
                        })
                        .await;
                }
            }
            Ok(outcome)
        })
    }
}

/// A piece of a running command's output, as it arrived.
///
/// Not a line: a chunk ends wherever the network happened to split it, which
/// may be mid-line or mid-character. Whoever turns these into lines owns the
/// remainder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunk {
    /// Which of the command's two output streams this came from.
    pub stream: crate::contract::Stream,
    /// The bytes, as text.
    pub text: String,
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
#[derive(Debug, Clone, Default)]
pub struct LocalTransport {
    /// Hosts that should behave as though unreachable, by inventory name.
    ///
    /// Lets a test exercise partial failure — the case the CLI's exit-code
    /// contract exists for — without unplugging anything.
    pub unreachable: Vec<String>,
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
}

impl Transport for LocalTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            if self.unreachable.iter().any(|h| h == &host.name) {
                return Err(TransportError::Unreachable {
                    host: host.name.clone(),
                    message: "simulated unreachable host".to_owned(),
                });
            }

            // `sh -c` here stands in for the login shell an SSH exec would go
            // through, so the wire command is parsed by a shell exactly as it
            // would be on a target.
            let mut child = Command::new("/bin/sh")
                .arg("-c")
                .arg(command)
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .map_err(|e| TransportError::ExecFailed {
                    host: host.name.clone(),
                    message: e.to_string(),
                })?;

            if let Some(mut pipe) = child.stdin.take() {
                if let Some(bytes) = stdin {
                    let _ = pipe.write_all(bytes).await;
                }
                drop(pipe);
            }

            let output =
                child
                    .wait_with_output()
                    .await
                    .map_err(|e| TransportError::ExecFailed {
                        host: host.name.clone(),
                        message: e.to_string(),
                    })?;

            Ok(ExecOutcome {
                exit: output.status.code(),
                stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
                stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
                truncated: false,
            })
        })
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
        assert!(TransportError::Unreachable {
            host: "h".to_owned(),
            message: "no route".to_owned(),
        }
        .is_retryable());

        // A timeout wraps connection *and* execution, so the command may be
        // running right now. `--retries 3` on a `git pull` that took a moment
        // too long used to mean three of them.
        assert!(!TransportError::TimedOut {
            host: "h".to_owned(),
            timeout_ms: 30_000,
        }
        .is_retryable());

        // Repeating an auth failure achieves nothing, and on a host with a
        // lockout policy achieves something worse.
        assert!(!TransportError::AuthFailed {
            host: "h".to_owned(),
            message: "denied".to_owned(),
        }
        .is_retryable());

        // A channel that could not be opened means no exec request was written,
        // so the transport's own one-retry on a fresh session is safe. It is
        // still not *fan-out* retryable: the transport has already tried twice
        // by the time this reaches the executor.
        assert!(!TransportError::ChannelOpenFailed {
            host: "nova".to_owned(),
            message: "channel open failed".to_owned(),
        }
        .is_retryable());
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
        assert!(!TransportError::ExecFailed {
            host: "h".to_owned(),
            message: "no channel".to_owned(),
        }
        .is_retryable());
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::render::{Script, WireCommand};

    fn host(name: &str) -> Host {
        Host {
            name: name.to_owned(),
            addr: name.to_owned(),
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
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
}
