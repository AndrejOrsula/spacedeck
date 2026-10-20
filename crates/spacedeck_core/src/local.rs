//! Local-host routing and production process isolation.
//!
//! An inventory host marked `local = true` is still an ordinary orchestration
//! target. This module selects the local process executor for that host and
//! leaves every other host on the existing SSH transport. The fixture
//! [`crate::transport::LocalTransport`] remains available on its own; the
//! router uses a sanitized production context for local inventory hosts.

use std::sync::OnceLock;

use crate::inventory::{Host, LocalIdentity};
use crate::ssh::SshTransport;
use crate::transport::{
    BoxFuture, Chunk, ExecOutcome, LocalProcessContext, LocalTransport, Transport, TransportError,
};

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
}

impl HostTransport {
    /// Wraps an SSH transport with production local-host routing.
    #[must_use]
    pub fn from_ssh(ssh: SshTransport) -> Self {
        Self {
            ssh,
            local: OnceLock::new(),
        }
    }

    /// Returns the wrapped SSH transport.
    #[must_use]
    pub fn ssh(&self) -> &SshTransport {
        &self.ssh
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
        command: &mut std::process::Command,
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
    pub fn local_command(
        &self,
        host: &Host,
        argv: &[String],
    ) -> Result<std::process::Command, TransportError> {
        let executable = argv.first().ok_or_else(|| TransportError::ExecFailed {
            host: host.name.clone(),
            message: "cannot build a local command from an empty argv".to_owned(),
        })?;
        let mut command = std::process::Command::new(executable);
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
        wire: &'a crate::render::WireCommand,
    ) -> BoxFuture<'a, Result<crate::render::WireCommand, TransportError>> {
        if host.local && host.identity.is_some() {
            // A local entry that pins an identity is probed before it runs
            // anything; one without keeps the probe-free path.
            let wire = wire.clone();
            Box::pin(async move {
                let capabilities = crate::capability::probe(self, host).await?;
                crate::capability::check_identity(host, &capabilities)?;
                Ok(wire)
            })
        } else if host.local {
            let wire = wire.clone();
            Box::pin(async move { Ok(wire) })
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
            let local = self.local_transport(host);
            Box::pin(async move { local?.exec(host, command, stdin).await })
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
            let local = self.local_transport(host);
            Box::pin(async move {
                local?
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
        chunks: tokio::sync::mpsc::Sender<Chunk>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        if host.local {
            let local = self.local_transport(host);
            Box::pin(async move { local?.exec_streaming(host, command, stdin, chunks).await })
        } else {
            self.ssh.exec_streaming(host, command, stdin, chunks)
        }
    }

    fn exec_streaming_with_limit<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        chunks: tokio::sync::mpsc::Sender<Chunk>,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        if host.local {
            let local = self.local_transport(host);
            Box::pin(async move {
                local?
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
        let hostname = rustix::system::uname()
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
        let uid = rustix::process::geteuid().as_raw();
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
        let home = std::env::var_os("HOME")
            .filter(|value| !value.is_empty())
            .ok_or_else(|| "HOME is not set".to_owned())?;
        let home = absolute_process_path("HOME", home)?;
        let user = std::env::var("USER").unwrap_or_else(|_| "unknown".to_owned());
        let path = std::env::var("PATH").unwrap_or_else(|_| {
            "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin".to_owned()
        });
        let lang = std::env::var("LANG").unwrap_or_else(|_| "C".to_owned());
        let tmpdir = std::env::var_os("TMPDIR")
            .filter(|value| !value.is_empty())
            .map(|value| absolute_process_path("TMPDIR", value))
            .transpose()?
            .unwrap_or_else(std::env::temp_dir);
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
    std::env::var("TERM").ok().and_then(validate_term)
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
    path: &std::path::Path,
) -> Result<String, TransportError> {
    path.to_str()
        .map(ToOwned::to_owned)
        .ok_or_else(|| TransportError::ExecFailed {
            host: host.to_owned(),
            message: format!("{name} is not valid UTF-8"),
        })
}

#[cfg_attr(not(unix), allow(dead_code))] // local execution is Unix-only
fn absolute_process_path(
    name: &str,
    value: std::ffi::OsString,
) -> Result<std::path::PathBuf, String> {
    let path = std::path::PathBuf::from(value);
    if path.is_absolute() {
        Ok(path)
    } else {
        Err(format!("{name} must be an absolute path"))
    }
}

#[cfg(all(test, unix))]
#[allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::ssh::SshConfigFile;
    use crate::transport::Transport;

    fn host(path: Option<&str>) -> Host {
        Host {
            name: "local".to_owned(),
            addr: "local".to_owned(),
            local: true,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            path: path.map(str::to_owned),
            state_root: None,
            mac: None,
            reserve: None,
            identity: None,
        }
    }

    fn context(path: &str, term: Option<&str>) -> LocalProcessContext {
        LocalProcessContext {
            home: std::path::PathBuf::from("/tmp"),
            user: "spacedeck-test".to_owned(),
            path: path.to_owned(),
            lang: "C".to_owned(),
            tmpdir: std::path::PathBuf::from("/tmp"),
            term: term.map(str::to_owned),
        }
    }

    fn router(context: LocalProcessContext) -> HostTransport {
        let local = OnceLock::new();
        local
            .set(Ok(LocalTransport::new().with_process_context(context)))
            .expect("test local context");
        HostTransport {
            ssh: SshTransport::new(SshConfigFile::default(), "fixture-user".to_owned()),
            local,
        }
    }

    #[test]
    fn approval_identity_binds_an_explicit_effective_path() {
        let mut host = host(None);
        let transport = router(context("/baseline/bin", None));
        let baseline = transport
            .approval_identity(&host)
            .expect("baseline identity");
        host.path = Some("/configured/bin".to_owned());
        let configured = transport
            .approval_identity(&host)
            .expect("configured identity");

        assert_eq!(baseline["path"], "/baseline/bin");
        assert_eq!(configured["path"], "/configured/bin");
        assert_ne!(baseline, configured);
    }

    #[test]
    fn approval_identity_binds_cached_baseline_path_without_environment_races() {
        let host = host(None);
        let first = router(context("/baseline/one", None))
            .approval_identity(&host)
            .expect("first identity");
        let second = router(context("/baseline/two", None))
            .approval_identity(&host)
            .expect("second identity");

        assert_eq!(first["path"], "/baseline/one");
        assert_eq!(second["path"], "/baseline/two");
        assert_ne!(first, second);
    }

    #[test]
    fn foreground_keeps_validated_term_and_excludes_other_environment() {
        let transport = router(context("/baseline/bin", Some("xterm-256color")));
        let mut command = std::process::Command::new("/bin/sh");
        command
            .args([
                "-c",
                "printf '%s\\n' \"${TERM-unset}\"; env | grep '^SPACEDECK_SECRET=' || :",
            ])
            .env("SPACEDECK_SECRET", "must-not-cross");
        transport
            .configure_local_command(&host(None), &mut command)
            .expect("foreground context");
        let output = command.output().expect("foreground child");
        assert!(output.status.success());
        assert_eq!(output.stdout, b"xterm-256color\n");
    }

    #[tokio::test]
    async fn async_children_do_not_receive_term() {
        let transport = router(context("/baseline/bin", Some("xterm-256color")));
        let output = transport
            .exec(&host(None), "printf '%s' \"${TERM-unset}\"", None)
            .await
            .expect("async child");
        assert_eq!(output.stdout, "unset");
    }

    #[test]
    fn term_validation_rejects_unbounded_and_shell_shaped_values() {
        assert_eq!(
            validate_term("screen-256color".to_owned()).as_deref(),
            Some("screen-256color")
        );
        assert!(validate_term("screen value".to_owned()).is_none());
        assert!(validate_term("xterm\nTERM=secret".to_owned()).is_none());
        assert!(validate_term("x".repeat(65)).is_none());
    }
}
