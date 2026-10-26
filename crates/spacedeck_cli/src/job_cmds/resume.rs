//! `spacedeck resume`: continuing a stored matrix, coordinated run or gang.

use super::ResumeArgs;
use crate::error::CliError;
use spacedeck::Host;
use spacedeck::jobs::JobClient;

mod gang;
mod implementation;

pub use implementation::resume;
#[cfg(test)]
use implementation::resume_head_json;

/// Shared inputs for coordinated and inspection-only resume paths.
struct ResumeContext<'a, 'client> {
    cli: &'a crate::Cli,
    args: &'a ResumeArgs,
    client: &'a JobClient<'client>,
    config: &'a spacedeck::Config,
    inventory: &'a [Host],
    hosts_for: &'a (dyn Fn(&str) -> Result<Vec<Host>, CliError> + Sync),
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
