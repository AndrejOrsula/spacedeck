//! Command deck for a personal compute fleet.
//!
//! This is the facade crate. It re-exports [`spacedeck_core`] and wires its
//! features, so a dependant names one crate rather than several.

pub use spacedeck_core::*;

/// The crate version, for the `schema`/`version` fields of machine-readable
/// output.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
