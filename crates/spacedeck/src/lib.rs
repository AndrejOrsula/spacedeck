//! Re-exports the public API from [`spacedeck_core`] and selects its features.

pub use spacedeck_core::*;

/// Crate version used in machine-readable output.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
