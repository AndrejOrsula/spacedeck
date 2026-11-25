//! Command deck for a personal compute fleet.
//!
//! Facade for [`spacedeck_core`]: re-exports its API and wires its features so
//! dependants can use one crate.

pub use spacedeck_core::*;

/// The crate version, for the `schema`/`version` fields of machine-readable
/// output.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
