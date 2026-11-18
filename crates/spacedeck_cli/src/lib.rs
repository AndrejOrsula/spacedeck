//! The `spacedeck` binary, as a library.
//!
//! Machine-readable commands expose `--json` output using the core API's serde
//! types. [`schema`] describes each command's output mode, including terminal
//! handoffs and commands without a JSON result. No command prompts when stdout
//! is not a terminal.
//!
//! # Why this is a library and not only a binary
//!
//! The generated CLI reference (`docs/reference/cli.md`) walks the *real*
//! command line through [`clap::CommandFactory`], which needs [`Cli`] to be a
//! reachable type. A binary crate exposes no types, so the only alternative
//! would be scraping recursive `--help` text — a parser for output that was
//! written to be read, not parsed. The library target is what buys the page its
//! source of truth; `src/main.rs` is the thin shim that calls [`run`].
//!
//! Besides [`run`], [`Cli`] and the [`schema`], [`parse_from`] is public, so the
//! documentation tests read an example exactly as the binary does. [`Cli`]'s fields are private, so the argument
//! structs stay crate-internal even though clap builds a `Command` from them.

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
    parse_whole_seconds_u32, parse_window, record, transport, transport_for,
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
            eprintln!("spacedeck: could not start the async runtime: {e}");
            return ProcessExitCode::from(2);
        }
    };
    let code = runtime.block_on(dispatch::dispatch(cli));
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
