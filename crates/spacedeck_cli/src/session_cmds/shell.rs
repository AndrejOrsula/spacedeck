//! Interactive login shell command.

use clap::Args;
use spacedeck::contract::ExitCode;
use spacedeck::inventory::Host;

use super::shared;
use super::shared::not_in_host_set;
use crate::error::CliError;
use spacedeck::contract::ErrorCode;
use spacedeck::{contract, schedule};
use std::slice;

/// Arguments for `shell`.
#[derive(Debug, Args)]
pub struct ShellArgs {
    /// The host, by its inventory name.
    #[arg(value_name = "HOST")]
    pub host: String,
}

/// `spacedeck shell <host>` — an interactive login, the CLI twin of the
/// cockpit's `s`.
///
/// The cockpit gained the ability to open a shell before the CLI had a verb for
/// it, which is the parity rule broken in the direction nobody checks: every
/// face is supposed to give the same answer, and for a while one face could do
/// something no other could. Both call
/// [`SshTransport::shell_argv`](spacedeck::ssh::SshTransport::shell_argv), so
/// they cannot drift. Local inventory hosts are refused before a transport is
/// built: a shell verb means an SSH login and must not silently execute against
/// the caller's account.
///
/// It contacts nothing first. Reaching a machine that is down is exactly when
/// somebody wants a shell on it, and a reachability check here would refuse the
/// case the verb is for. It also does *not* honour `tui.open_in`: a CLI verb
/// that opened a pane somewhere else would surprise a shell user, and placement
/// belongs to the cockpit.
///
/// `--json` prints the argv and runs nothing, because a caller asking for JSON
/// has no terminal to hand over.
///
/// # Errors
///
/// A host that is not in the inventory or is outside its host window, or an
/// `ssh` that could not be started.
pub fn shell(cli: &crate::Cli, args: &ShellArgs, hosts: &[Host]) -> Result<ExitCode, CliError> {
    let host = hosts
        .iter()
        .find(|h| h.name == args.host)
        .ok_or_else(|| not_in_host_set(&args.host))?;
    if host.local {
        return Err(CliError::usage(format!(
            "shell cannot target local host {}; use a local terminal directly",
            host.name
        ))
        .with_code(ErrorCode::InvalidArguments));
    }
    // A login is use of the host, printed or executed: neither is offered
    // outside its window.
    if let Some(refusal) = schedule::window_refusal_now(slice::from_ref(host)) {
        return Err(
            CliError::classified(refusal, ErrorCode::NoEligibleHost).with_host(host.name.clone())
        );
    }
    let transport = crate::transport_for(cli)?;
    let ssh = transport.ssh();
    let line = ssh.shell_argv(host);

    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": contract::SCHEMA,
                "ok": true,
                "command": "shell",
                "host": host.name,
                "argv": line,
                "executed": false,
            })
        );
        return Ok(ExitCode::Success);
    }

    // Replaces this process, so the login owns the terminal outright. Anything
    // less — a child, a pipe — is how an interactive session ends up with a
    // mangled TTY on exit.
    let error = shared::exec_replacing(&line);
    Err(CliError::total_failure(format!(
        "could not run {}: {error}",
        line.join(" ")
    )))
}
