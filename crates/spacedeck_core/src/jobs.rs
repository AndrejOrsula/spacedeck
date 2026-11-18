//! Public job engine declarations and their implementation modules.
//!
//! # Cached host facts and fresh boot identity
//!
//! Host capabilities and the context derived from them are kept in the shared
//! client cache. They describe the host as it was probed, so a poll also reads
//! the host's current boot id. Reconciliation uses that poll response; when a
//! valid current id differs from the cached probe's id, the cached context is
//! forgotten so later operations probe the restarted host again.

pub mod run;

mod authority;
mod cancel;
mod client;
mod clock;
mod context;
mod error;
mod gang_launch;
mod logs;
mod manifests;
mod meta;
mod model;
mod poll;
mod submit;

pub use cancel::resolve_cancel;
pub use client::{ContextCache, ContextEntry, JobClient};
pub use error::{CancelError, JobClientError};
pub use model::{
    CancelOutcome, CancelResolution, CancelSelector, CancelTarget, FoundManifest,
    GangLaunchOptions, GangRankAcknowledgement, HostContext, LOG_FOLLOW_CHUNK_BYTES,
    LaunchedGangRank, LogFollowEnd, LogFollowRecord, LogFollowReport, ManifestJob, ManifestJobKey,
    ManifestJobs, ManifestSearch, Occupancy, SubmitOrigin, SubmitRequest, UnreachableCancelHost,
    UnreachableManifestHost, UnreadableJob,
};
pub(crate) use model::{
    ExistingJobState, GangAcknowledgementSink, GangLaunchRequest, LaunchedGangRankWithOrigin,
};

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
