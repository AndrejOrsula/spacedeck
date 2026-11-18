//! `spacedeck_dev` — the repository's own developer tool, reached as `cargo dev`.
//!
//! It writes the generated reference pages and, in `--mode check`, fails when
//! one has drifted from the code it describes. Drift is a red build, not a stale page:
//!
//! ```console
//! cargo dev generate-all --mode write     # regenerate (developer)
//! cargo dev generate-all --mode check     # fail on drift (CI)
//! cargo dev generate-all --mode dry-run   # print to stdout
//! ```
//!
//! The crate is `publish = false` and is never a dependency of anything shipped.

mod cockpit;
mod error;
mod generate_all;
mod generated_doc;
mod generators;
#[cfg(test)]
mod release_layout;

use clap::{Parser, Subcommand};
use generated_doc::Mode;
use std::path::PathBuf;
use std::process::ExitCode;

/// The developer tool's command line.
#[derive(Debug, Parser)]
#[command(name = "cargo dev", version, about, long_about = None)]
struct Dev {
    /// The task to run.
    #[command(subcommand)]
    task: Task,
}

/// The tasks.
#[derive(Debug, Subcommand)]
enum Task {
    /// Build the browser cockpit bundle.
    BuildCockpit {
        /// Where to write it. Defaults to `cockpit` inside the cargo target directory.
        #[arg(long, value_name = "DIR")]
        out: Option<PathBuf>,
    },
    /// Write, check or print every generated reference page.
    GenerateAll {
        /// What to do with the pages.
        #[arg(long, value_enum)]
        mode: Mode,
    },
}

fn main() -> ExitCode {
    let dev = Dev::parse();
    let result = match dev.task {
        Task::GenerateAll { mode } => generate_all::generate_all(mode),
        Task::BuildCockpit { out } => cockpit::build(out),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        // The individual failures were already printed by `generate_all`, which
        // runs every generator before returning, so a single invocation names
        // every drifted page rather than only the first.
        Err(_) => ExitCode::FAILURE,
    }
}
