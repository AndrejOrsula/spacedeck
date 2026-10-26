//! Job command declarations and compatibility re-exports.

mod admission;
mod args;
mod cancel;
mod classify;
mod drain;
mod list;
mod logs;
mod lookup;
mod plan;
mod resume;
mod shared;
mod show;
mod submit;
mod transfer;
mod watch;

pub use args::{
    CancelArgs, CopyArgs, FetchArgs, JobArgs, JobsArgs, LogArgs, ResumeArgs, SubmitArgs, SyncArgs,
    WatchArgs,
};
pub use cancel::cancel;
pub use list::list;
pub use logs::logs;
pub use resume::resume;
pub use shared::Placement;
use shared::{DEFAULT_GANG_WATCH_INTERVAL_SECS, Printer, expand_tilde};
pub(crate) use shared::{GangWatchEvent, GangWatchSummary};
pub use show::show;
pub(crate) use spacedeck::fanout::for_each_host;
pub(crate) use submit::placement_sampler;
pub use submit::submit;
pub use transfer::{copy, fetch, sync};
pub use watch::watch;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod test_support;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod resume_tests;
