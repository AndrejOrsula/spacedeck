//! The `spacedeck` binary.
//!
//! Everything lives in the library target next door, because the generated CLI
//! reference walks `spacedeck_cli::Cli` through `clap::CommandFactory` and a
//! binary crate exposes no types to walk.

use std::process::ExitCode;

fn main() -> ExitCode {
    spacedeck_cli::run()
}
