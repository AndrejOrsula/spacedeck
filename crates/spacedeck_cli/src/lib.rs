//! Parser and runner for the `spacedeck` command-line interface.
//!
//! [`run`] executes commands. [`Cli`] and [`parse_from`] expose parsing to
//! callers and the generated CLI reference. Machine-readable output uses core
//! serde types, and commands do not prompt when stdout is not a terminal.
//! [`schema`] describes each command's output mode, including terminal handoffs
//! and commands without a JSON result.

#[macro_use]
mod stdio;
mod args;
mod completions;
mod config_file;
mod dispatch;
mod doctor;
#[cfg(test)]
mod documented_examples;
mod error;
mod job_cmds;
mod migration_cmds;
mod output;
mod parsing;
mod qr;
pub mod schema;

pub use args::Cli;
use args::{Command, TuiArgs};
mod session_cmds;
mod workflow_cmds;

use spacedeck::contract::ExitCode;
#[cfg(test)]
use spacedeck::ssh::HostKeyPolicy;
use std::process::ExitCode as ProcessExitCode;
#[cfg(test)]
use std::time::Duration;

#[cfg(test)]
use dispatch::cancel_selector;
#[cfg(test)]
use dispatch::json_failure;
#[cfg(test)]
use dispatch::parse_prune_window;
#[cfg(test)]
use dispatch::ping_row;
#[cfg(test)]
use dispatch::resolve_secret;
#[cfg(test)]
use dispatch::write_proposal;
use dispatch::{
    blocking_reads, invalid_arguments, load, parse_duration, parse_whole_seconds,
    parse_whole_seconds_u32, parse_window, record, resolved_hosts, transport, transport_for,
};
use parsing::dash_command_refusal;

/// Parses the command line, runs the command, and returns the process's exit
/// code.
///
/// This is `main` in everything but name: it owns the runtime and the exit-code
/// mapping so that `src/main.rs` can be a single call.
#[must_use]
pub fn run() -> ProcessExitCode {
    let mut cli = match parse_from(env::args_os()) {
        Ok(cli) => cli,
        Err(error) => error.exit(),
    };
    if cli.command.is_none() {
        // Both ends: a cockpit whose keys arrive from a pipe reads nothing and
        // never quits, and `echo | spacedeck` is a script asking for help.
        if IsTerminal::is_terminal(&io::stdout()) && IsTerminal::is_terminal(&io::stdin()) {
            cli.command = Some(Command::Tui(TuiArgs::default()));
            cli.implicit_tui = true;
        } else {
            // The pre-cockpit behaviour, kept for everything that is not a
            // person at a terminal.
            let _ = <Cli as CommandFactory>::command().print_help();
            return ProcessExitCode::from(0);
        }
    }
    let runtime = match runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            errln!("spacedeck: could not start the async runtime: {e}");
            return ProcessExitCode::from(2);
        }
    };
    let is_mcp = matches!(cli.command, Some(Command::Mcp(_)));
    let code = runtime.block_on(dispatch::dispatch(cli));
    if is_mcp {
        runtime.shutdown_background();
    }
    let code = if stdio::stdout_failed() && code == ExitCode::Success {
        ExitCode::TotalFailure
    } else {
        code
    };
    ProcessExitCode::from(u8::try_from(i32::from(code)).unwrap_or(2))
}

use clap::CommandFactory;
pub use parsing::{parse_from, run_payload};
use std::io::IsTerminal;
use std::{env, io};
use tokio::runtime;

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
