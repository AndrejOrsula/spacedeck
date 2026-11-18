//! Helpers shared by session commands.

use spacedeck::inventory::Host;
use spacedeck::jobs::JobClient;
use spacedeck::session::Backend;

use crate::error::CliError;
use spacedeck::contract::ErrorCode;
#[cfg(unix)]
use spacedeck::local::HostTransport;
use spacedeck::ops;
#[cfg(unix)]
use spacedeck::transport::TransportError;
#[cfg(unix)]
use std::io;
#[cfg(unix)]
use std::process::Command;

/// The refusal for a session target whose host half names no host here.
///
/// Classified as `unknown_host` with the host, as `shell` and the host-set
/// resolver already answered for the same mistake: the session verbs
/// used to say it with no code at all.
pub(super) fn not_in_host_set(host: &str) -> CliError {
    CliError::usage(format!(
        "{host} is not in the host set; `spacedeck config hosts` lists what is"
    ))
    .with_code(ErrorCode::UnknownHost)
    .with_host(host.to_owned())
}

/// Finds the host and backend a named session lives on.
///
/// The listing is what resolves it, rather than the caller being made to say
/// which multiplexer: a person knows the name of the thing they left running,
/// not which tool is holding it.
pub(super) async fn locate(
    client: &JobClient<'_>,
    hosts: &[Host],
    host_name: &str,
    session_name: &str,
    hint: Option<Backend>,
) -> Result<(Host, Backend), CliError> {
    let host = hosts
        .iter()
        .find(|h| h.name == host_name)
        .ok_or_else(|| not_in_host_set(host_name))?;
    // The seam's own class, not its sentence: a session that is not there
    // is `not_found` on that host — the caller's error, exit 2.
    let backend = ops::locate_session(client, host, session_name, hint).await?;
    Ok((host.clone(), backend))
}

pub(super) fn backend_hint(raw: Option<&str>) -> Result<Option<Backend>, String> {
    match raw {
        None => Ok(None),
        Some(text) => Backend::parse(text)
            .map(Some)
            .ok_or_else(|| format!("{text:?} is not a known session backend")),
    }
}

#[cfg(unix)]
pub(super) fn exec_replacing(argv: &[String]) -> io::Error {
    use std::os::unix::process::CommandExt as _;

    Command::new(&argv[0]).args(&argv[1..]).exec()
}

/// Replaces this process with a local attach command under the same sanitized
/// environment used while discovering local sessions.
#[cfg(unix)]
pub(super) fn exec_replacing_local(
    transport: &HostTransport,
    host: &Host,
    argv: &[String],
) -> Result<io::Error, TransportError> {
    use std::os::unix::process::CommandExt as _;

    let mut command = transport.local_command(host, argv)?;
    Ok(command.exec())
}

#[cfg(not(unix))]
pub(super) fn exec_replacing_local(
    transport: &spacedeck::local::HostTransport,
    host: &Host,
    argv: &[String],
) -> Result<std::io::Error, spacedeck::transport::TransportError> {
    let _ = (transport, argv);
    Err(spacedeck::transport::TransportError::ExecFailed {
        host: host.name.clone(),
        message: "local session attach is unsupported on this platform".to_owned(),
    })
}

#[cfg(not(unix))]
pub(super) fn exec_replacing(argv: &[String]) -> std::io::Error {
    match std::process::Command::new(&argv[0])
        .args(&argv[1..])
        .status()
    {
        Ok(_) => std::io::Error::other("the attach client exited"),
        Err(error) => error,
    }
}
