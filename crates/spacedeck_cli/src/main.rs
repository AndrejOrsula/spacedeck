//! The `spacedeck` binary.
//!
//! Everything lives in the library target next door, because the generated CLI
//! reference walks `spacedeck_cli::Cli` through `clap::CommandFactory` and a
//! binary crate exposes no types to walk.

use std::process::ExitCode;

fn main() -> ExitCode {
    // Rust ignores SIGPIPE at start-up, so a reader that closes early —
    // `spacedeck config hosts | head` — turns into a panic on the next
    // `println!` and a 101 exit with a backtrace, where every other Unix
    // tool quietly stops. Restoring the default disposition is what makes this
    // binary safe on the left of a pipe, which is where a script puts it.
    sigpipe::reset();
    spacedeck_cli::run()
}
