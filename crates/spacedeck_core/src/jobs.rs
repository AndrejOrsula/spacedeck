//! Public job engine declarations and implementation modules.
//!
//! Cached capabilities describe the last probe. Poll reconciliation also reads
//! the current boot id and drops that cache when a valid id shows the host
//! restarted, forcing later operations to probe again.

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
