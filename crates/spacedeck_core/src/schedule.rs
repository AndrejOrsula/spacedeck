//! Client-side placement and queue draining. The queue stays in the client;
//! launched jobs survive its exit, and `resume` continues work from any machine.
//!
//! Each round reads target occupancy. Placement uses slots and labels; GPU
//! count may determine slot count but is optional.

mod drain_loop;
mod error;
mod model;
mod observer;
mod pick;
mod placement;
mod prepare;
mod record;
mod resume;
mod retry;
mod run_admission;
mod state;
mod submit;

pub use drain_loop::{drain, drain_with_clock};
pub use model::{
    Candidate, Claimed, CoordinatedDrainReport, CoordinatedResumption, DrainOptions, DrainReport,
    Exclusion, GangSubmitReport, JobOutcome, PlacementScope, Prepared, PreparedGang,
    PreparedSubmission, PruneFailure, Resumption, SelectedCoordinatedRun, SubmitOptions,
    SubmitReport, Submitted, SubmittedCoordinated, SubmittedSubmission,
};
use model::{InitialRunIdentity, Release, SubmissionRecordValidation};
pub use observer::{DrainObserver, Recorder, SilentObserver};
pub use pick::{Pick, PickOptions, pick_host, pick_host_now};
pub use placement::{
    AdmissionResult, CheckedPlacementRead, IdentityRefusal, ReservationSplit, admit, choose,
    no_room, rank_may_use, read_capacity, read_placement, read_placement_checked,
    reservation_reason, reserved_refusal, resolve_job_host_sets, split_by_reservation,
    split_by_reservation_now, window_reason, window_refusal, window_refusal_now,
};
pub use prepare::{
    prepare_submission, prepare_submission_with, prepare_submit, prepare_submit_with,
};
pub use resume::{
    axes_key, find_coordinated_resumption, find_resumption, remaining_after,
    resume_coordinated_manifest, resume_manifest, select_coordinated_run,
};
use state::{
    DrainState, EarlierJob, MatrixAdmission, RunGangAcknowledgementSink, RunMatrixAdmission,
};
pub use submit::{
    claim_store_and_prune, claim_store_and_prune_with_authority, drain_prepared,
    drain_prepared_with_environment, drain_prepared_with_submission_id_and_environment,
    submission_run_id, submit_gang_with_hook, submit_manifest, submit_manifest_with_authority,
    submit_manifest_with_authority_and_hook, submit_prepared, submit_prepared_with_authority,
    submit_prepared_with_run_authority, submit_prepared_with_run_authority_and_hook,
};

/// How often the poller runs while a manifest is draining.
pub const ACTIVE_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// How often the poller runs when nothing is draining.
pub const IDLE_POLL_INTERVAL: Duration = Duration::from_secs(15);

/// Maximum interval between capacity reads while queued work waits on another
/// client's lease release. Placements and this drain's completions also trigger
/// reads, but a long-running job must not hide external capacity changes.
pub const EXTERNAL_CAPACITY_REFRESH_INTERVAL: Duration = Duration::from_secs(5);

/// Consecutive rounds with no answer from any host before a drain gives up.
const SILENT_ROUNDS_BEFORE_GIVING_UP: u32 = 10;

/// Consecutive rounds without attributable observations of earlier capacity
/// before a drain gives up waiting to place its remaining queue.
const PRIOR_OBSERVATION_ROUNDS_BEFORE_GIVING_UP: u32 = 10;

/// Consecutive rounds on a reachable but immovable fleet before giving up.
const BARREN_ROUNDS_BEFORE_GIVING_UP: u32 = 60;

/// Time a reachable, otherwise-eligible but occupied fleet may take to free a
/// slot for a drain before the queued work is reported unplaced.
const OCCUPIED_FLEET_WAIT: Duration = Duration::from_secs(2 * 60 * 60);

/// Polls a finished job may spend in its supervisor's epilogue before what it
/// holds is treated as a static hold. The epilogue is a few file operations,
/// so only a lost probe (a recycled supervisor group reads alive) gets here.
const RELEASE_POLLS_BEFORE_HOLDING: u32 = 60;

pub use error::{CoordinatedResumeError, PrepareError, ResumeError, SubmitError};
use std::time::Duration;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
