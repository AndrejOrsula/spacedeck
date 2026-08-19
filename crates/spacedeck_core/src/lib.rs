//! Fleet model, transport and execution core for spacedeck.
//!
//! This crate holds everything that is not a user interface: the host-set
//! algebra, the inventory model, the command-rendering layer, the SSH
//! transport, and the fan-out executor. Every face — CLI, MCP server, TUI —
//! is a thin adapter over these types.
//!
//! # Features
//!
//! Anything that touches the operating system — `russh`, `tokio` networking,
//! process handling — sits behind the `system` feature. Without it the crate is
//! types only, which keeps it clean for `wasm32-unknown-unknown` so a browser
//! frontend can render the same model types it would receive over HTTP.

pub mod audit;
pub mod contract;
pub mod hostset;
pub mod inventory;
pub mod render;

// `capability` and `telemetry` are model modules: their types are what a
// browser frontend renders, so they must exist without the `system` feature.
// Only the parts that reach a host — the probes themselves — are gated, inside
// each module. Putting the whole module behind the feature made the types
// unreachable in exactly the build the split exists for.
pub mod capability;
pub mod telemetry;

#[cfg(feature = "system")]
pub mod exec;
#[cfg(feature = "system")]
pub mod ssh;
#[cfg(feature = "system")]
pub mod transport;

pub use hostset::{Allowlist, HostCatalog, HostSet, HostSetError};
pub use inventory::{Config, Host, Inventory, InventoryError};
pub use render::{RenderError, Script, WireCommand};
