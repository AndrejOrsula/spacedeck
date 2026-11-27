//! Fleet model, transport and execution core for spacedeck.
//!
//! # Features
//!
//! OS access, networking and process handling require `system`. Without it,
//! the crate exposes types only and builds for `wasm32-unknown-unknown`.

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
pub mod usage;

pub mod capability;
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
pub mod ledger;
#[cfg(feature = "system")]
pub mod listing;
#[cfg(feature = "system")]
pub mod local;
#[cfg(feature = "system")]
pub mod paths;
#[cfg(feature = "system")]
pub mod propose;
#[cfg(feature = "system")]
pub mod schedule;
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
