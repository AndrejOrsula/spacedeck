//! CLI adapter for target-owned host workflow leases.
//!
//! Workflow is deliberately a singleton-host interface. The target protocol
//! remains in [`spacedeck::workflow`]; this module assembles its CLI leaves.

mod args;
mod copy;
mod guard;
mod lease;
mod output;

#[cfg(test)]
mod tests;

pub use args::WorkflowCommand;

use spacedeck::contract::ExitCode;

use crate::error::CliError;

/// Dispatches one workflow subcommand.
pub async fn run(cli: &crate::Cli, command: &WorkflowCommand) -> Result<ExitCode, CliError> {
    match command {
        WorkflowCommand::Query(args) => lease::query(cli, args).await,
        WorkflowCommand::Acquire(args) => lease::acquire(cli, args).await,
        WorkflowCommand::Renew(args) => lease::renew(cli, args).await,
        WorkflowCommand::Fence(args) => lease::fence(cli, args).await,
        WorkflowCommand::Release(args) => lease::release(cli, args).await,
        WorkflowCommand::Submit(args) => lease::submit(cli, args).await,
        WorkflowCommand::Copy(args) => copy::copy(cli, args).await,
    }
}
