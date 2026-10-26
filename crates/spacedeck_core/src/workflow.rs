//! Target-owned workflow authority, independent of GPU capacity.
//!
//! A workflow lease covers transfers as well as detached payloads. Expiry is
//! not evidence that a previous writer stopped. Target-side fencing keeps
//! admission closed until the launch-owned controllers have stopped their
//! supervised descendants. Ordinary jobs and sync profiles remain independent.

mod error;
mod model;
mod path;

#[cfg(test)]
use error::TARGET_FAULT_CODES;
pub use error::WorkflowError;
pub use model::{
    Acquire, Context, DEFAULT_TTL_SECONDS, Lease, MAX_TTL_SECONDS, MIN_TTL_SECONDS, Response,
    SCHEMA, Stage,
};
#[cfg(feature = "system")]
use model::{identifier, ttl};
pub use path::rsync_path_for_directory_command;
#[cfg(feature = "system")]
use path::{local_rsync_parent_prepare, rsync_parent_payload};

#[cfg(feature = "system")]
mod native;

#[cfg(feature = "system")]
pub use native::{
    acquire, fence, guarded_argv, guarded_argv_for_directory, guarded_argv_with_external_work,
    query, release, renew, rsync_path, rsync_path_for_directory,
};

#[cfg(test)]
mod tests;
