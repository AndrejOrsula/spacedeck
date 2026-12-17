//! Attach command and argument types.

use clap::Args;
use spacedeck::contract::ExitCode;
use spacedeck::inventory::Host;
use spacedeck::jobs::JobClient;
use spacedeck::local::HostTransport;
use spacedeck::session;
use spacedeck::session::Session;

use super::shared;
use super::shared::not_in_host_set;
use crate::error::CliError;
use spacedeck::contract::ErrorCode;
use spacedeck::{contract, schedule, transport};
use std::{env, slice};

/// Arguments for `attach`.
#[derive(Debug, Args)]
pub struct AttachArgs {
    /// The session, as `<host>` or `<host>/<session>`.
    #[arg(value_name = "HOST[/SESSION]")]
    pub target: String,

    /// Run the printed command instead of printing it.
    #[arg(long)]
    pub exec: bool,
}

/// `spacedeck attach`.
///
/// Prints the command rather than performing it. Attaching hands a terminal to
/// an interactive client, which is the one thing spacedeck does not own end to
/// end: the printed line works whether or not this process has a TTY, it
/// can be copied into a different terminal, and it does not pretend a fleet
/// tool can multiplex a TTY it was never given. `--exec` spawns it for the
/// common case where the caller does have one.
///
/// # Errors
///
/// A malformed target, an unknown session, or a transport failure.
pub async fn attach(
    cli: &crate::Cli,
    args: &AttachArgs,
    hosts: &[Host],
) -> Result<ExitCode, CliError> {
    let (config, _) = crate::load(cli)?;
    let transport = crate::transport(&config, false);
    let client = JobClient::new(&transport);

    let (host, host_name, wanted) = attach_host(hosts, &args.target)?;

    // Bounded as `sessions` bounds each host: a wedged multiplexer is a typed
    // timeout rather than an attach that never prints its command.
    let sessions = transport::within(
        host_name,
        config.defaults.telemetry_timeout,
        client.sessions(host),
    )
    .await?;
    let target = chosen_session(&sessions, wanted, host_name)?;

    let line = attach_line(&transport, host, target).await?;
    print_attach(cli, args, host_name, target, &line);

    if args.exec {
        transport.shutdown().await;
        return Err(exec_attach(&transport, host, &line));
    }
    Ok(ExitCode::Success)
}

/// The host an attach target names, its name, and the session it asks for,
/// refused outside the host set or the host's window.
fn attach_host<'a>(
    hosts: &'a [Host],
    target: &'a str,
) -> Result<(&'a Host, &'a str, Option<&'a str>), CliError> {
    // `<host>` alone means "whatever is there", which is the ordinary way a
    // person reaches for a machine they left something running on.
    let (host_name, wanted) = match target.split_once('/') {
        Some((host, session)) => (host, Some(session)),
        None => (target, None),
    };
    let host = hosts
        .iter()
        .find(|h| h.name == host_name)
        .ok_or_else(|| not_in_host_set(host_name))?;
    // An attach is an interactive login: refused outside the host's window,
    // before the session read, while `peek` still observes.
    if let Some(refusal) = schedule::window_refusal_now(slice::from_ref(host)) {
        return Err(CliError::classified(refusal, ErrorCode::NoEligibleHost)
            .with_host(host_name.to_owned()));
    }
    Ok((host, host_name, wanted))
}

/// The live session to attach to: the one named, or the first.
fn chosen_session<'a>(
    sessions: &'a [Session],
    wanted: Option<&str>,
    host_name: &str,
) -> Result<&'a Session, CliError> {
    // An exited session is not somewhere to attach; offering it would produce a
    // command that fails for a reason the listing already knew.
    let attachable: Vec<&Session> = sessions.iter().filter(|s| !s.exited).collect();
    let chosen = match wanted {
        Some(name) => attachable.iter().find(|s| s.name == name).copied(),
        None => attachable.first().copied(),
    };
    let Some(target) = chosen else {
        // The host answered and has no such session: `not_found`, naming the
        // host. Nothing ran, so it is the caller's error — exit 2.
        return Err(match wanted {
            Some(name) => CliError::from(session::SessionError::NoSuchSession {
                name: name.to_owned(),
                host: host_name.to_owned(),
            }),
            None => CliError::not_found(format!("no live session on {host_name}"))
                .with_host(host_name.to_owned()),
        });
    };
    Ok(target)
}

/// The command that attaches to `target` on `host`.
async fn attach_line(
    transport: &HostTransport,
    host: &Host,
    target: &Session,
) -> Result<Vec<String>, CliError> {
    // The user spacedeck itself would connect as, stated when `ssh` would not
    // arrive at the same one. Without this the printed line logs in as whoever
    // pastes it, whose $HOME holds none of the sessions just listed.
    Ok(if host.local {
        session::local_attach_argv(transport, host, target.backend, &target.name).await?
    } else {
        let ssh = transport.ssh();
        let resolved = ssh.resolve(host);
        let local = env::var("USER").unwrap_or_default();
        let user = (resolved.user != local).then(|| resolved.user.clone());
        session::attach_command(target.backend, &host.addr, &target.name, user.as_deref())?
    })
}

/// Prints the attach command, unless `--exec` is about to run it.
fn print_attach(
    cli: &crate::Cli,
    args: &AttachArgs,
    host_name: &str,
    target: &Session,
    line: &[String],
) {
    if cli.json && !args.exec {
        outln!(
            "{}",
            serde_json::json!({
                "schema": contract::SCHEMA,
                "ok": true,
                "command": "attach",
                "host": host_name,
                "session": target.name,
                "backend": target.backend.as_str(),
                "argv": line,
                "executed": args.exec,
            })
        );
    } else if !args.exec {
        // Rendered so it can be pasted into the person's own shell, which may
        // be fish rather than sh: the remote element carries quotes and, for
        // some names, backslashes, exactly where the two grammars differ.
        outln!("{}", session::attach_display(line));
    }
}

/// Runs the attach command in place of this process, answering why it could
/// not.
fn exec_attach(transport: &HostTransport, host: &Host, line: &[String]) -> CliError {
    // Replaces this process, so the interactive client owns the terminal
    // outright. Anything less — a child, a pipe — is how an attach ends up
    // with a mangled TTY on exit.
    let error = if host.local {
        match shared::exec_replacing_local(transport, host, line) {
            Ok(error) => error,
            Err(error) => return CliError::from(error),
        }
    } else {
        shared::exec_replacing(line)
    };
    CliError::total_failure(format!(
        "could not run {}: {error}",
        session::attach_display(line)
    ))
}
