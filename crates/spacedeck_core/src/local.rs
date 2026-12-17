//! Local-host routing and production process isolation.
//!
//! An inventory host marked `local = true` is still an ordinary orchestration
//! target. This module selects the local process executor for that host and
//! leaves every other host on the existing SSH transport. The fixture
//! [`crate::transport::LocalTransport`] remains available on its own; the
//! router uses a sanitized production context for local inventory hosts.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::capability;
use crate::inventory::{Host, LocalIdentity};
use crate::render::WireCommand;
use crate::ssh::SshTransport;
use crate::transport::{
    BoxFuture, Chunk, ExecOutcome, LocalProcessContext, LocalTransport, Transport, TransportError,
};
#[cfg(unix)]
use rustix::process;
#[cfg(unix)]
use rustix::system;
use std::env;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Command;
use tokio::sync::mpsc;

/// A transport that routes explicit local inventory hosts to a sanitized
/// process executor and all other hosts to SSH.
///
/// Construction is infallible. The local process context is loaded lazily on
/// the first local operation, so an SSH-only caller can run without `HOME` or
/// another local-process setting. Local approval identity uses safe kernel
/// identity calls and reads the cached process context without launching a
/// child; [`Self::local_identity`] remains non-initializing.
#[derive(Debug)]
pub struct HostTransport {
    ssh: SshTransport,
    local: OnceLock<Result<LocalTransport, String>>,
    shutting_down: AtomicBool,
}

impl HostTransport {
    /// Wraps an SSH transport with production local-host routing.
    #[must_use]
    pub fn from_ssh(ssh: SshTransport) -> Self {
        Self {
            ssh,
            local: OnceLock::new(),
            shutting_down: AtomicBool::new(false),
        }
    }

    /// Returns the wrapped SSH transport.
    #[must_use]
    pub fn ssh(&self) -> &SshTransport {
        &self.ssh
    }

    /// Permanently closes this transport and prevents new SSH or local operations.
    pub async fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::Release);
        self.ssh.shutdown().await;
    }

    fn reject_if_shutting_down(&self, host: &Host) -> Result<(), TransportError> {
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(TransportError::Unreachable {
                host: host.name.clone(),
                message: "transport closed".to_owned(),
            });
        }
        Ok(())
    }

    /// Returns the current local account and kernel hostname.
    ///
    /// This does not probe a host or initialize the local child environment.
    /// It is the identity snapshot used by local approvals and submissions.
    ///
    /// # Errors
    ///
    /// Returns a typed transport error when the platform cannot provide a
    /// local identity or the kernel hostname is not valid UTF-8.
    pub fn local_identity(&self) -> Result<LocalIdentity, TransportError> {
        current_local_identity("local")
    }

    /// Applies the sanitized production context to a foreground local child.
    ///
    /// Local session attachment is a caller-owned `std::process::Command`, so
    /// it does not pass through [`Transport::exec`]. This helper keeps that
    /// path under the same HOME, working directory, PATH, locale and TMPDIR
    /// policy, and clears every inherited variable first. A configured host
    /// path follows the payload renderer and replaces the baseline PATH. A
    /// bounded, validated caller `TERM` is retained for this foreground path
    /// only.
    ///
    /// # Errors
    ///
    /// Returns a typed error for an SSH host or when the production local
    /// process context cannot be initialized.
    pub fn configure_local_command(
        &self,
        host: &Host,
        command: &mut Command,
    ) -> Result<(), TransportError> {
        if !host.local {
            return Err(TransportError::ExecFailed {
                host: host.name.clone(),
                message: "cannot configure a local command for an SSH host".to_owned(),
            });
        }
        self.local_transport(host)?
            .configure_process_command(command, host.path.as_deref())
            .map_err(|message| TransportError::ExecFailed {
                host: host.name.clone(),
                message: message.to_owned(),
            })
    }

    /// Builds a foreground command with the production local process context.
    ///
    /// The first argument is the executable and the remaining arguments are
    /// passed verbatim. Use [`Self::configure_local_command`] when a caller
    /// needs to construct the command itself.
    ///
    /// # Errors
    ///
    /// Returns a typed error for an empty argument vector, an SSH host, or an
    /// unavailable production local process context.
    pub fn local_command(&self, host: &Host, argv: &[String]) -> Result<Command, TransportError> {
        let executable = argv.first().ok_or_else(|| TransportError::ExecFailed {
            host: host.name.clone(),
            message: "cannot build a local command from an empty argv".to_owned(),
        })?;
        let mut command = Command::new(executable);
        command.args(&argv[1..]);
        self.configure_local_command(host, &mut command)?;
        Ok(command)
    }

    /// Drops the wrapped SSH session for `host`.
    ///
    /// Local processes have no pooled session. The method exists so callers
    /// that already forget a host can use the router without branching on the
    /// selected backend.
    pub async fn forget(&self, host: &str) {
        self.ssh.forget(host).await;
    }

    /// Closes all pooled SSH sessions.
    pub async fn close(&self) {
        self.ssh.close().await;
    }

    fn local_transport(&self, host: &Host) -> Result<&LocalTransport, TransportError> {
        let result = self.local.get_or_init(production_local_transport);
        result.as_ref().map_err(|error| TransportError::ExecFailed {
            host: host.name.clone(),
            message: format!("local execution is unavailable: {error}"),
        })
    }
}

impl From<SshTransport> for HostTransport {
    fn from(ssh: SshTransport) -> Self {
        Self::from_ssh(ssh)
    }
}

impl Transport for HostTransport {
    fn approval_identity(&self, host: &Host) -> Result<serde_json::Value, TransportError> {
        if host.local {
            let identity = current_local_identity(&host.name)?;
            let local = self.local_transport(host)?;
            let context = local
                .process_context()
                .ok_or_else(|| TransportError::ExecFailed {
                    host: host.name.clone(),
                    message: "local execution process context is unavailable".to_owned(),
                })?;
            let home = context_path_for_identity(&host.name, "HOME", &context.home)?;
            let tmpdir = context_path_for_identity(&host.name, "TMPDIR", &context.tmpdir)?;
            Ok(serde_json::json!({
                "backend": "local",
                "uid": identity.uid,
                "hostname": identity.hostname,
                "home": home,
                "user": context.user,
                "path": host.path.as_deref().unwrap_or(&context.path),
                "lang": context.lang,
                "tmpdir": tmpdir,
            }))
        } else {
            self.ssh.approval_identity(host)
        }
    }

    fn wire_command_for<'a>(
        &'a self,
        host: &'a Host,
        wire: &'a WireCommand,
    ) -> BoxFuture<'a, Result<WireCommand, TransportError>> {
        if host.local {
            let wire = wire.clone();
            Box::pin(async move {
                self.reject_if_shutting_down(host)?;
                if host.identity.is_some() {
                    // A local entry that pins an identity is probed before it runs
                    // anything; one without keeps the probe-free path.
                    let capabilities = capability::probe(self, host).await?;
                    capability::check_identity(host, &capabilities)?;
                }
                Ok(wire)
            })
        } else {
            self.ssh.wire_command_for(host, wire)
        }
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        if host.local {
            Box::pin(async move {
                self.reject_if_shutting_down(host)?;
                self.local_transport(host)?.exec(host, command, stdin).await
            })
        } else {
            self.ssh.exec(host, command, stdin)
        }
    }

    fn exec_with_limit<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        if host.local {
            Box::pin(async move {
                self.reject_if_shutting_down(host)?;
                self.local_transport(host)?
                    .exec_with_limit(host, command, stdin, max_bytes)
                    .await
            })
        } else {
            self.ssh.exec_with_limit(host, command, stdin, max_bytes)
        }
    }

    fn exec_streaming<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        chunks: mpsc::Sender<Chunk>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        if host.local {
            Box::pin(async move {
                self.reject_if_shutting_down(host)?;
                self.local_transport(host)?
                    .exec_streaming(host, command, stdin, chunks)
                    .await
            })
        } else {
            self.ssh.exec_streaming(host, command, stdin, chunks)
        }
    }

    fn exec_streaming_with_limit<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        chunks: mpsc::Sender<Chunk>,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        if host.local {
            Box::pin(async move {
                self.reject_if_shutting_down(host)?;
                self.local_transport(host)?
                    .exec_streaming_with_limit(host, command, stdin, chunks, max_bytes)
                    .await
            })
        } else {
            self.ssh
                .exec_streaming_with_limit(host, command, stdin, chunks, max_bytes)
        }
    }
}

/// Returns the current local identity using safe OS APIs.
///
/// The no-argument form is useful to snapshot callers that do not yet have an
/// inventory label. Routed calls use the label-aware internal helper so any
/// failure names the host being approved or executed.
///
/// # Errors
///
/// Returns a typed transport error when local identity is unavailable.
pub fn local_identity() -> Result<LocalIdentity, TransportError> {
    current_local_identity("local")
}

fn current_local_identity(host: &str) -> Result<LocalIdentity, TransportError> {
    #[cfg(unix)]
    {
        let hostname = system::uname()
            .nodename()
            .to_str()
            .map_err(|error| TransportError::ExecFailed {
                host: host.to_owned(),
                message: format!("kernel hostname is not valid UTF-8: {error}"),
            })?
            .to_owned();
        if hostname.is_empty() {
            return Err(TransportError::ExecFailed {
                host: host.to_owned(),
                message: "kernel hostname is empty".to_owned(),
            });
        }
        let uid = process::geteuid().as_raw();
        Ok(LocalIdentity { uid, hostname })
    }
    #[cfg(not(unix))]
    {
        Err(TransportError::ExecFailed {
            host: host.to_owned(),
            message: "local execution is unsupported on this platform".to_owned(),
        })
    }
}

fn production_local_transport() -> Result<LocalTransport, String> {
    #[cfg(unix)]
    {
        let context = LocalProcessContext::from_environment()?;
        Ok(LocalTransport::new().with_process_context(context))
    }
    #[cfg(not(unix))]
    {
        Err("local execution is unsupported on this platform".to_owned())
    }
}

impl LocalProcessContext {
    #[cfg_attr(not(unix), allow(dead_code))] // local execution is Unix-only
    fn from_environment() -> Result<Self, String> {
        let home = env::var_os("HOME")
            .filter(|value| !value.is_empty())
            .ok_or_else(|| "HOME is not set".to_owned())?;
        let home = absolute_process_path("HOME", home)?;
        let user = env::var("USER").unwrap_or_else(|_| "unknown".to_owned());
        let path = env::var("PATH").unwrap_or_else(|_| {
            "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin".to_owned()
        });
        let lang = env::var("LANG").unwrap_or_else(|_| "C".to_owned());
        let tmpdir = env::var_os("TMPDIR")
            .filter(|value| !value.is_empty())
            .map(|value| absolute_process_path("TMPDIR", value))
            .transpose()?
            .unwrap_or_else(env::temp_dir);
        if !tmpdir.is_absolute() {
            return Err("TMPDIR must be an absolute path".to_owned());
        }
        let term = sanitized_term();
        Ok(Self {
            home,
            user,
            path,
            lang,
            tmpdir,
            term,
        })
    }
}

/// Keep only the terminal names needed by foreground multiplexer attachment.
///
/// TERM is caller-controlled input and is not part of the async child
/// environment. The conservative grammar covers common names such as
/// `xterm-256color`, while rejecting control characters, separators and
/// unbounded values.
#[cfg_attr(not(unix), allow(dead_code))] // local execution is Unix-only
fn sanitized_term() -> Option<String> {
    env::var("TERM").ok().and_then(validate_term)
}

#[cfg_attr(not(unix), allow(dead_code))] // local execution is Unix-only
fn validate_term(term: String) -> Option<String> {
    const MAX_TERM_BYTES: usize = 64;

    if term.is_empty() || term.len() > MAX_TERM_BYTES {
        return None;
    }
    if term
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'+'))
    {
        Some(term)
    } else {
        None
    }
}

fn context_path_for_identity(
    host: &str,
    name: &str,
    path: &Path,
) -> Result<String, TransportError> {
    path.to_str()
        .map(ToOwned::to_owned)
        .ok_or_else(|| TransportError::ExecFailed {
            host: host.to_owned(),
            message: format!("{name} is not valid UTF-8"),
        })
}

#[cfg_attr(not(unix), allow(dead_code))] // local execution is Unix-only
fn absolute_process_path(name: &str, value: OsString) -> Result<PathBuf, String> {
    let path = PathBuf::from(value);
    if path.is_absolute() {
        Ok(path)
    } else {
        Err(format!("{name} must be an absolute path"))
    }
}

#[cfg(all(test, unix))]
#[allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]
#[path = "local/tests.rs"]
mod tests;
