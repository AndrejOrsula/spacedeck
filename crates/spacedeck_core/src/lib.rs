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

pub mod alias_root;
pub mod audit;
pub mod contract;
pub mod diff;
pub mod env;
pub mod hostset;
pub mod inventory;
pub mod job_diagnostics;
#[cfg(feature = "system")]
mod placement_read;
pub mod recovery;
pub mod render;
pub mod ring;
pub mod run;
pub mod wake;
pub mod workflow;

// The job layer is model-and-strings only: manifests parse and expand, job
// state is a type, and the target-side recipe is generated text. None of it
// touches an operating system, which is what makes the whole engine testable
// by reading what it produced rather than by running it somewhere.
pub mod gang;
pub mod job;
pub mod launch;
pub mod manifest;
#[cfg(feature = "system")]
pub mod plan;
pub mod session;
#[cfg(feature = "system")]
pub mod statedir;
pub mod sync;
#[cfg(all(test, unix))]
mod test_exec;
pub mod token;
#[cfg(feature = "system")]
pub mod token_migration;
// `usage` is a mixed module: `Usage` is a configuration field the browser
// renders, and `UsageCounter` is a file. Only the counter is gated, inside.
pub mod usage;

// `capability` and `telemetry` are model modules: their types are what a
// browser frontend renders, so they must exist without the `system` feature.
// Only the parts that reach a host — the probes themselves — are gated, inside
// each module. Putting the whole module behind the feature made the types
// unreachable in exactly the build the split exists for.
pub mod capability;
// `ops` is a mixed module: `FleetError` is what a browser face renders, and the
// operations need a transport.
pub mod ops;
pub mod telemetry;

#[cfg(feature = "system")]
pub mod doctor;
#[cfg(feature = "system")]
pub mod exec;
#[cfg(feature = "system")]
pub mod fanout;
#[cfg(feature = "system")]
pub mod jobs;
#[cfg(feature = "system")]
pub mod local;
// One listing for every face: the fan-out, the reconciliation, the
// order and the retention sweep, in the place all four faces can reach.
#[cfg(feature = "system")]
pub mod ledger;
#[cfg(feature = "system")]
pub mod listing;
#[cfg(feature = "system")]
pub mod paths;
#[cfg(feature = "system")]
pub mod schedule;
// Behind the feature because it reads `~/.ssh/config` through `ssh`, which is
// system-gated. Nothing is lost in the browser build: the cockpit's host
// proposer is refused there anyway — the inventory is the allowlist and it
// belongs to the machine holding the keys, not to a phone driving the fleet
// over HTTP.
#[cfg(feature = "system")]
pub mod propose;
#[cfg(feature = "system")]
pub mod ssh;
#[cfg(feature = "system")]
pub mod transport;

pub use hostset::{Allowlist, HostCatalog, HostSet, HostSetError};
pub use inventory::{Config, Host, Inventory, InventoryError, LocalIdentity};
pub use job::{JobError, JobId, JobMeta, JobStatus, LogSlice, PollReport, StateRoot};
pub use job_diagnostics::{TelemetryContext, summarize};
pub use launch::{Launch, LaunchError, LaunchSpec};
#[cfg(feature = "system")]
pub use local::HostTransport;
pub use manifest::{Manifest, ManifestError, PlannedJob, Prefer, RenderedCommand, RenderedJob};
pub use render::{RenderError, Script, WireCommand};
