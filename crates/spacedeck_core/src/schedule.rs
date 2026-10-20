//! Placement and the queue drain loop.
//!
//! The scheduler is client-side and in-process. Nothing runs on any target, so
//! the queue exists only while a client is draining it — a limitation stated
//! rather than hidden, and the reason the standard operating mode is
//! `spacedeck submit --drain` inside a session on an always-on host. Jobs
//! already launched survive the client's death; the *queue* pauses, and
//! `resume` picks it up, possibly from a different machine.
//!
//! Two facts shape everything here.
//!
//! **Capacity is read from targets, never remembered.** A client that counts
//! only the jobs it launched double-books the moment a second client exists,
//! and the documented topology has several. Every placement round re-reads
//! occupancy from the hosts themselves.
//!
//! **Placement is a decision about slots and labels, not about GPUs.** A GPU is
//! a capability that *feeds* the slot count; a fleet with no GPUs at all
//! schedules exactly the same way.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

use crate::inventory::Host;
use crate::job::{JobId, JobStatus};
use crate::jobs::{JobClient, JobClientError};
use crate::manifest::{Manifest, PlannedJob};

mod drain_loop;
mod pick;
mod placement;
mod prepare;
mod record;
mod resume;
mod retry;
mod run_admission;
mod submit;

pub use drain_loop::{drain, drain_with_clock};
pub use pick::{Pick, PickOptions, pick_host};
pub use placement::{
    IdentityRefusal, admit, choose, no_room, rank_may_use, read_capacity, read_placement,
    read_placement_checked, reservation_reason, reserved_refusal, resolve_job_host_sets,
    split_by_reservation, split_by_reservation_now,
};
pub use prepare::{
    prepare_submission, prepare_submission_with, prepare_submit, prepare_submit_with,
};
pub use resume::{
    axes_key, find_coordinated_resumption, find_resumption, remaining_after,
    resume_coordinated_manifest, resume_manifest, select_coordinated_run,
};
pub use submit::{
    claim_store_and_prune, claim_store_and_prune_with_authority, drain_prepared,
    drain_prepared_with_environment, drain_prepared_with_submission_id_and_environment,
    submission_run_id, submit_gang_with_hook, submit_manifest, submit_manifest_with_authority,
    submit_manifest_with_authority_and_hook, submit_prepared, submit_prepared_with_authority,
    submit_prepared_with_run_authority, submit_prepared_with_run_authority_and_hook,
};

/// How often the poller runs while a manifest is draining.
pub const ACTIVE_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// How often the poller runs when nothing is draining.
pub const IDLE_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_secs(15);

/// Maximum time a queued job may wait for a capacity change made by another
/// client while this drain still has one of its own jobs in flight.
///
/// A capacity read is normally triggered by a placement or by one of this
/// drain's jobs finishing. That optimization is safe only for changes made by
/// this client. Another client can release a lease at any time, so a long job
/// must not suppress reads forever.
pub const EXTERNAL_CAPACITY_REFRESH_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(5);

/// Consecutive rounds with no answer from any host before a drain gives up.
const SILENT_ROUNDS_BEFORE_GIVING_UP: u32 = 10;

/// Consecutive rounds without attributable observations of earlier capacity
/// before a drain gives up waiting to place its remaining queue.
const PRIOR_OBSERVATION_ROUNDS_BEFORE_GIVING_UP: u32 = 10;

/// Consecutive rounds on a reachable but immovable fleet before giving up.
const BARREN_ROUNDS_BEFORE_GIVING_UP: u32 = 60;

/// Polls a finished job may spend in its supervisor's epilogue before what it
/// holds is treated as a static hold. The epilogue is a few file operations,
/// so only a lost probe (a recycled supervisor group reads alive) gets here.
const RELEASE_POLLS_BEFORE_HOLDING: u32 = 60;

/// What a finished job still holds, as its polls show it.
///
/// The supervisor writes the outcome before it releases the slot lease and
/// exits, and a coordinated run permit is released only on quiescence, so a
/// reported exit is not yet room for the next job.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Release {
    /// Nothing: the supervisor is gone and no run permit is held.
    #[default]
    Done,
    /// About to release: the supervisor was alive, the observation was a
    /// diagnostic, or the permit release could not be written. Polled while
    /// queued work waits, for at most `RELEASE_POLLS_BEFORE_HOLDING` polls.
    Watching(u32),
    /// Still held with nothing about to release it (a permit whose member's
    /// group outlived its supervisor, or a probe that never settled): counted
    /// like `unkillable`, so a drain the hold blocks ends with that reason.
    Held,
}

impl Release {
    fn next(self, watching: bool, held: bool) -> Self {
        match (self, watching) {
            (Self::Held, true) => Self::Held,
            (Self::Watching(polls), true) if polls >= RELEASE_POLLS_BEFORE_HOLDING => Self::Held,
            (Self::Watching(polls), true) => Self::Watching(polls + 1),
            (Self::Done, true) => Self::Watching(1),
            (_, false) if held => Self::Held,
            (_, false) => Self::Done,
        }
    }

    fn is_watching(self) -> bool {
        matches!(self, Self::Watching(_))
    }
}

/// One host's state during a placement round.
#[derive(Debug, Clone, PartialEq)]
pub struct Candidate<'a> {
    /// The host itself.
    pub host: &'a Host,
    /// Slots free right now, as the host reports them.
    pub free: u32,
    /// This round's telemetry, when a preference or admission policy needs it.
    pub sample: Option<crate::telemetry::HostSample>,
}

/// A host refused by the manifest's placement policy for this round.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Exclusion {
    /// Inventory host name.
    pub host: String,
    /// Human-readable admission failure.
    pub reason: String,
}

impl<'a> Candidate<'a> {
    /// A candidate with no sample.
    #[must_use]
    pub fn new(host: &'a Host, free: u32) -> Self {
        Self {
            host,
            free,
            sample: None,
        }
    }

    /// The hottest GPU's temperature, when any GPU reported one.
    ///
    /// A card that reported none is left out rather than read as 0 C, which
    /// made a host of such cards the coolest.
    fn gpu_temp(&self) -> Option<u32> {
        self.sample.as_ref().and_then(|s| {
            s.gpus
                .iter()
                .filter(|g| !g.temperature_unknown)
                .map(|g| g.temperature_c)
                .max()
        })
    }

    /// The one-minute load average, when the host answered.
    fn load(&self) -> Option<f64> {
        self.sample.as_ref().and_then(|s| s.load.map(|l| l[0]))
    }

    /// Slots in use, by lease.
    fn used(&self) -> u32 {
        self.host.slots.saturating_sub(self.free)
    }
}

/// Knobs for a drain.
#[derive(Debug, Clone)]
pub struct DrainOptions {
    /// Most jobs from this manifest running at once.
    pub max_parallel: usize,
    /// Whether to place onto hosts probed `degraded`.
    pub allow_degraded: bool,
    /// Log cap for every job.
    pub log_cap_bytes: u64,
    /// Optional payload memory limit for every job, in bytes.
    pub memory_max_bytes: Option<u64>,
    /// How long to wait between polls while jobs are in flight.
    pub poll_interval: std::time::Duration,
    /// Stop after this many jobs have been placed; `None` drains everything.
    ///
    /// Exists for tests and for `--limit`, not as a scheduling policy.
    pub max_placements: Option<usize>,
    /// Whether to keep watching after everything placeable has been placed.
    ///
    /// False is `submit` without `--drain`: place what fits and return, leaving
    /// the jobs running. A detached job does not need a client, so waiting for
    /// one would make `submit` block for the job's whole lifetime — which is
    /// precisely the behaviour R5 exists to avoid.
    pub wait_for_completion: bool,
    /// Variable names lifted from this client's environment into every job's.
    ///
    /// `defaults.env_passthrough` in the configuration. It was parsed and
    /// defaulted and then read by nothing, so a fleet configured to forward an
    /// API key forwarded no such thing: the jobs ran without it, which for a
    /// logging client means succeeding while recording nothing.
    ///
    /// A name that is not set locally is skipped rather than exported empty. An
    /// empty `WANDB_API_KEY` is not the same as an absent one — the first looks
    /// to a library like a credential and fails deep inside it.
    pub env_passthrough: Vec<String>,
    /// Which hosts each `on` expression resolves to.
    ///
    /// A `[job]` block may narrow placement with its own `on`, which `expand`
    /// resolves onto every planned job — and which placement then ignored
    /// entirely, so a job saying `on = "edge"` went wherever the *manifest's*
    /// host set allowed. The expression cannot be resolved here, because
    /// resolving one needs the inventory and this module has none, so the
    /// caller resolves each distinct expression once and passes the answer.
    ///
    /// An expression with no entry places no restriction. That keeps a caller
    /// that has nothing to say from accidentally forbidding every host.
    pub host_sets: BTreeMap<String, std::collections::BTreeSet<String>>,
    /// Cap on zero-slot jobs per host, from `limits.max_tenants`.
    ///
    /// A manifest with `slots_per_job = 0` places jobs the slot mutex cannot
    /// see, so without this the cap the CLI spec documents applies to nothing.
    pub max_tenants: Option<usize>,
    /// Shared sampler for one fresh preference/admission sample per round.
    /// Absent, a preference breaks no telemetry tie and active admission
    /// policies exclude every host.
    ///
    /// Passed in rather than built here so that the face's ring — the one
    /// `status` appends to — is the one these samples land in too.
    pub sampler: Option<std::sync::Arc<crate::telemetry::Sampler>>,
    /// Injected wall clock for window evaluation; absent uses the real clock.
    pub wall_clock: Option<fn() -> jiff::Timestamp>,
    /// Maximum interval between capacity snapshots while work remains queued.
    ///
    /// This bounds how long an external lease release can remain invisible.
    /// Tests may set a shorter interval and inject their own clock through
    /// [`drain_with_clock`].
    pub capacity_refresh_interval: std::time::Duration,
    /// Coordinated run identity stamped into every target job record.
    pub run_id: Option<crate::run::RunId>,
}

impl Default for DrainOptions {
    fn default() -> Self {
        Self {
            max_parallel: 8,
            allow_degraded: false,
            log_cap_bytes: crate::launch::DEFAULT_LOG_CAP_BYTES,
            memory_max_bytes: None,
            poll_interval: ACTIVE_POLL_INTERVAL,
            max_placements: None,
            wait_for_completion: true,
            env_passthrough: Vec::new(),
            host_sets: BTreeMap::new(),
            max_tenants: None,
            sampler: None,
            wall_clock: None,
            capacity_refresh_interval: EXTERNAL_CAPACITY_REFRESH_INTERVAL,
            run_id: None,
        }
    }
}

/// What happened to one job during a drain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobOutcome {
    /// Its index in the manifest's expansion.
    pub index: usize,
    /// The id it was given.
    pub id: JobId,
    /// Where it ran.
    pub host: String,
    /// Its label, if the manifest set one.
    pub tag: Option<String>,
    /// How it ended.
    pub status: JobStatus,
    /// Slots it holds, for the ledger.
    pub slots: u32,
    /// When this client placed it, milliseconds since the Unix epoch on this
    /// client's clock — the start of the wall time the ledger charges.
    pub placed_at_unix_ms: u64,
}

/// The result of draining a manifest.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DrainReport {
    /// Every job that was launched, in completion order.
    pub finished: Vec<JobOutcome>,
    /// Jobs still running when the drain returned.
    pub running: Vec<JobOutcome>,
    /// Matrix points that were never placed, with the reason.
    pub unplaced: Vec<(usize, String)>,
}

impl DrainReport {
    /// Jobs that ran to completion with exit code zero.
    #[must_use]
    pub fn succeeded(&self) -> usize {
        self.finished
            .iter()
            .filter(|j| j.status.is_success())
            .count()
    }

    /// Jobs that reached a terminal state without succeeding.
    #[must_use]
    pub fn failed(&self) -> usize {
        self.finished.len() - self.succeeded()
    }
}

/// Errors from preparing a manifest for submission.
///
/// Three stages, kept apart because a face prefixes them differently: the CLI
/// says which file failed to parse, and the MCP face is holding the text
/// rather than a path.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PrepareError {
    /// The manifest text is not a manifest.
    #[error("{0}")]
    Parse(String),
    /// The matrix could not be expanded — usually past `max_jobs_per_manifest`.
    #[error("{0}")]
    Expand(String),
    /// A host-set expression, the manifest's or a job's own, did not resolve.
    #[error("{0}")]
    Hosts(String),
}

/// Everything a submit decides before anything reaches a host.
///
/// Produced by [`prepare_submit`] and consumed by [`submit_manifest`], with the
/// face's own plan-or-confirm step in between: the CLI's `--plan`, the MCP
/// face's gate, the cockpit's plan toggle. Each of those wants the same four
/// facts — which jobs, which candidate hosts, under which expression, how many
/// at a time — and each used to derive them from its own copy of these steps.
#[derive(Debug, Clone)]
pub struct Prepared {
    /// The manifest as parsed, with any `on` override already applied.
    pub manifest: Manifest,
    /// Its expansion, in matrix order.
    pub planned: Vec<PlannedJob>,
    /// The candidate pool: the union of what every planned job can reach.
    pub hosts: Vec<Host>,
    /// Which hosts each per-job expression confines its job to.
    pub host_sets: BTreeMap<String, std::collections::BTreeSet<String>>,
    /// The host-set expression actually used, override included.
    pub expression: String,
    /// Jobs in flight at once, after the configured cap has been applied.
    pub max_parallel: usize,
    /// The manifest text, as stored for `resume`.
    pub text: String,
    /// The limits used during preparation, retained for coordinated
    /// rediscovery.
    ///
    /// The run-authority submit re-expands the immutable run snapshot before
    /// it drains. That expansion and its running cap must be the ones this
    /// plan was shown under, not the compiled-in defaults: a deployment whose
    /// configured `[limits]` exceed them would otherwise refuse a valid large
    /// manifest or silently clamp its cap.
    pub limits: crate::inventory::Limits,
}

/// A gang prepared by the same submit seam as a matrix.
///
/// The planner remains responsible for admission and the job client remains
/// responsible for rank launch. Keeping the parsed manifest, resolved base
/// hosts and rank constraints together prevents a face from accidentally
/// expanding a gang as one ordinary matrix job.
#[derive(Debug, Clone)]
pub struct PreparedGang {
    /// The manifest as parsed, with its effective host expression.
    pub manifest: Manifest,
    /// The validated gang plan.
    pub plan: crate::gang::GangPlan,
    /// The candidate pool from the manifest's host expression.
    pub hosts: Vec<Host>,
    /// Resolved rank-specific host sets, keyed by expression.
    pub host_sets: BTreeMap<String, std::collections::BTreeSet<String>>,
    /// The host-set expression used by the manifest.
    pub expression: String,
    /// Effective configured concurrency cap.
    pub max_parallel: usize,
    /// The manifest text, as stored for resume and watch.
    pub text: String,
    /// The limits used during preparation, retained for target-side admission.
    ///
    /// A plan that was shown under one cap must not be launched under a
    /// different cap merely because the caller reached the execution seam
    /// later. The caller may still lower `max_tenants` through
    /// [`SubmitOptions`].
    pub limits: crate::inventory::Limits,
}

/// A prepared submission, with kind dispatch centralized in core.
///
/// Every face can inspect the same preparation result and then apply its own
/// presentation, approval and observer behavior. A gang never reaches the
/// matrix expander.
#[derive(Debug, Clone)]
pub enum PreparedSubmission {
    /// An independent matrix submission.
    Matrix(Prepared),
    /// A co-scheduled gang submission.
    Gang(PreparedGang),
}

impl PreparedSubmission {
    /// The parsed manifest shared by both submission kinds.
    #[must_use]
    pub fn manifest(&self) -> &Manifest {
        match self {
            Self::Matrix(prepared) => &prepared.manifest,
            Self::Gang(prepared) => &prepared.manifest,
        }
    }

    /// The candidate host pool shared by both submission kinds.
    #[must_use]
    pub fn hosts(&self) -> &[Host] {
        match self {
            Self::Matrix(prepared) => &prepared.hosts,
            Self::Gang(prepared) => &prepared.hosts,
        }
    }

    /// The effective manifest text stored for resume/watch.
    #[must_use]
    pub fn text(&self) -> &str {
        match self {
            Self::Matrix(prepared) => &prepared.text,
            Self::Gang(prepared) => &prepared.text,
        }
    }

    /// Effective concurrency cap for the prepared submission.
    #[must_use]
    pub fn max_parallel(&self) -> usize {
        match self {
            Self::Matrix(prepared) => prepared.max_parallel,
            Self::Gang(prepared) => prepared.max_parallel,
        }
    }

    /// Resolved host sets for placement constraints.
    #[must_use]
    pub fn host_sets(&self) -> &BTreeMap<String, std::collections::BTreeSet<String>> {
        match self {
            Self::Matrix(prepared) => &prepared.host_sets,
            Self::Gang(prepared) => &prepared.host_sets,
        }
    }

    /// The kind named by the manifest.
    #[must_use]
    pub fn kind(&self) -> crate::manifest::ManifestKind {
        match self {
            Self::Matrix(_) => crate::manifest::ManifestKind::Matrix,
            Self::Gang(_) => crate::manifest::ManifestKind::Gang,
        }
    }
}

/// The parts of a submit or resume that are the deployment's policy rather than
/// the manifest's.
#[derive(Debug, Clone, Default)]
pub struct SubmitOptions {
    /// The idempotency token, when the caller offered one. An empty
    /// string is treated as none.
    pub token: Option<String>,
    /// Place onto hosts that are missing an optional capability.
    pub allow_degraded: bool,
    /// Drain to completion rather than placing what fits now.
    pub drain_to_completion: bool,
    /// `defaults.job_retention_days`; zero disables the prune.
    pub retention_days: u32,
    /// `defaults.max_concurrent`, for the prune fan-out.
    pub concurrency: usize,
    /// `defaults.env_passthrough`.
    pub env_passthrough: Vec<String>,
    /// `limits.max_tenants`.
    pub max_tenants: Option<usize>,
    /// The face's sampler, so a `prefer` reads the ring the face appends to.
    pub sampler: Option<std::sync::Arc<crate::telemetry::Sampler>>,
    /// Explicit coordinated run selection for resume and retry adapters.
    ///
    /// New submissions choose their run identity from the token or mint an
    /// independent identity; callers cannot select or reuse an arbitrary ID.
    pub run_id: Option<crate::run::RunId>,
}

/// What a submit did.
#[derive(Debug, Clone)]
pub enum Submitted {
    /// The idempotency token had already been claimed, and nothing was sent.
    AlreadyDone {
        /// The manifest that claimed it first.
        owner: String,
    },
    /// The queue was placed or drained.
    Placed(Box<SubmitReport>),
}

/// The outcome of a submit that reached the fleet.
#[derive(Debug, Clone)]
pub struct SubmitReport {
    /// What the drain did.
    pub report: DrainReport,
    /// Hosts whose finished-job prune failed, with what went wrong, for the
    /// closing summary.
    ///
    /// Best effort throughout — a submit must not fail because a tidy-up did —
    /// but never silent: each job directory holds the mode-0600 `env` file
    /// carrying that job's secrets, so the retention window is what bounds a
    /// forwarded secret's life at rest, and a prune failing for a month on one
    /// host means that bound does not exist there.
    pub prune_failed: Vec<PruneFailure>,
    /// The host the manifest text was stored on, or `None` when no host took
    /// it because placement had no candidate; a submission that launches work
    /// always has a stored manifest.
    pub stored_on: Option<String>,
}

/// The result of submitting either manifest kind through the shared seam.
#[derive(Debug, Clone)]
pub enum SubmittedSubmission {
    /// The idempotency token already belongs to an earlier submission.
    AlreadyDone {
        /// The framed owner's decoded identity.
        owner: String,
    },
    /// An independent matrix drain.
    Matrix(Box<SubmitReport>),
    /// A co-scheduled gang launch.
    Gang(Box<GangSubmitReport>),
}

/// Result of a manifest submission under the strict run coordinator.
#[derive(Debug, Clone)]
pub struct SubmittedCoordinated {
    /// Durable identity shared by retries and resume.
    pub run_id: crate::run::RunId,
    /// Existing matrix or gang submission result.
    pub outcome: SubmittedSubmission,
}

/// A coordinated resume selection and its recovery snapshot.
#[derive(Debug, Clone)]
pub struct CoordinatedResumption {
    /// Selected durable run identity.
    pub run_id: crate::run::RunId,
    /// Original selector, preserving the distinction between explicit and omitted.
    pub requested_run_id: Option<crate::run::RunId>,
    /// Complete bounded catalog observed during selection, for approval binding.
    pub run_ids: Vec<crate::run::RunId>,
    /// Latest sidecar used to select and admit this run.
    pub record: crate::run::RunRecord,
    /// Existing discovery projection used by faces for prior-job summaries.
    pub inner: Resumption,
    /// The limits this selection expanded and capped the snapshot under.
    ///
    /// Resume revalidation re-runs discovery after approval and must reuse
    /// these rather than the compiled-in defaults, so the approved expansion
    /// and running cap are the ones that launch.
    pub limits: crate::inventory::Limits,
}

/// A selected coordinated run and its immutable manifest snapshot.
#[derive(Debug, Clone)]
pub struct SelectedCoordinatedRun {
    /// Validated run authority sidecar.
    pub record: crate::run::RunRecord,
    /// Exact immutable UTF-8 TOML bytes registered with the sidecar.
    pub snapshot: Vec<u8>,
    /// Complete bounded catalog observed during selection, for approval binding.
    pub run_ids: Vec<crate::run::RunId>,
}

/// Result of draining one coordinated run.
#[derive(Debug, Clone)]
pub struct CoordinatedDrainReport {
    /// Durable run identity.
    pub run_id: crate::run::RunId,
    /// Existing per-invocation drain report.
    pub report: DrainReport,
}

/// Errors after a coordinated run has been selected for placement.
#[derive(Debug, thiserror::Error)]
pub enum CoordinatedResumeError {
    /// The authority sidecar operation or target drain failed.
    #[error(transparent)]
    Client(#[from] JobClientError),
    /// The selected run's immutable snapshot or target identity no longer
    /// matches the current request.
    #[error("coordinated run {run_id:?} for manifest {manifest_id:?} cannot resume: {detail}")]
    Identity {
        /// Manifest identity.
        manifest_id: String,
        /// Run identity.
        run_id: crate::run::RunId,
        /// Refusal detail.
        detail: String,
    },
    /// The caller requested a higher cap than the immutable run cap.
    #[error(
        "coordinated run {run_id:?} has immutable max_parallel {persisted}; requested {requested}"
    )]
    CapIncrease {
        /// Run identity.
        run_id: crate::run::RunId,
        /// Persisted cap.
        persisted: usize,
        /// Requested cap.
        requested: usize,
    },
}

/// What a shared gang submission did after admission.
#[derive(Debug, Clone)]
pub struct GangSubmitReport {
    /// The deterministic rank-to-host admission.
    pub admission: crate::gang::Admission,
    /// Ranks accepted by the target job engine.
    pub launched: Vec<(u32, String, JobId)>,
    /// Hosts whose finished-job prune failed.
    pub prune_failed: Vec<PruneFailure>,
    /// The host holding the effective manifest text.
    pub stored_on: Option<String>,
}

/// A host whose finished-job prune failed, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PruneFailure {
    /// The inventory name.
    pub host: String,
    /// What the host or the transport said.
    pub error: String,
}

/// Errors from a submit that has passed preparation.
#[derive(Debug, thiserror::Error)]
pub enum SubmitError {
    /// The transport or the job engine failed.
    #[error(transparent)]
    Client(#[from] JobClientError),
    /// A manifest placement entrypoint without a run coordinator was used.
    #[error("manifest submissions require the configured coordinated-run authority")]
    RunCoordinationRequired,
    /// Run-sidecar selection failed before manifest placement.
    #[error(transparent)]
    RunSelection(Box<ResumeError>),
    /// A caller attempted to choose a run ID for a new submission.
    #[error(
        "run IDs are selected only by token retry or resume; a new submission cannot choose one"
    )]
    RunIdNotSelectable,
    /// The caller asked for a higher cap than the immutable run cap.
    #[error(
        "coordinated run {run_id:?} has immutable max_parallel {persisted}; requested {requested}"
    )]
    RunCapIncrease {
        /// Stable run identity.
        run_id: crate::run::RunId,
        /// Persisted run cap.
        persisted: usize,
        /// New requested ceiling.
        requested: usize,
    },
    /// Durable execution progress is uncertain and must not be replayed.
    #[error("coordinated run {run_id:?} has uncertain execution progress: {detail}")]
    RunProgressUnknown {
        /// Stable run identity.
        run_id: crate::run::RunId,
        /// Reconciliation detail.
        detail: String,
    },
    /// Another client is between the two `mkdir`s of a token claim.
    ///
    /// Retrying is right and guessing is not, because the answer arrives
    /// within a round trip.
    #[error("token {token} is being claimed by another client right now; retry in a moment")]
    TokenPending {
        /// The token in question.
        token: String,
    },
    /// The token names a different effective submission.
    #[error(
        "token {token} already belongs to a different submission (owner {owner}); refusing to launch the changed content"
    )]
    TokenConflict {
        /// The caller-supplied token.
        token: String,
        /// The existing framed owner's decoded identity.
        owner: String,
    },
    /// An existing authority claim has no durable stored manifest and no
    /// target job carrying the stable submission identity.
    ///
    /// The claim is deliberately retained. It may belong to a client whose
    /// response was lost between claim, storage or launch; treating absence of
    /// evidence as `AlreadyDone` would hide work, while taking it over could
    /// launch a duplicate.
    #[error(
        "token {token} has owner {owner}, but no execution proof was found; reconcile the authority before retrying ({detail})"
    )]
    TokenExecutionUnknown {
        /// The caller-supplied token.
        token: String,
        /// The existing framed owner's decoded identity.
        owner: String,
        /// What evidence was absent or inconsistent.
        detail: String,
    },
    /// A gang could not be admitted under the configured constraints.
    #[error("gang admission failed: {0}")]
    GangAdmission(String),
    /// The gang fitted, but its rank reservations lost to the run's other
    /// members: the run-wide cap filled, or a rank's winning host changed.
    /// Nothing the caller sent is wrong, and the same call can succeed once
    /// the run is reconciled.
    #[error(
        "gang admission failed: coordinated run capacity is full or a rank's winning host changed; retry after reconciliation"
    )]
    GangReservationRefused,
    /// The effective manifest could not be fingerprinted for token replay.
    #[error("could not fingerprint effective submission: {0}")]
    Fingerprint(String),
    /// The manifest could not be durably stored before placement.
    ///
    /// The submit order claims a token before it stores the manifest. A
    /// definite store failure therefore leaves that claim in place; callers
    /// must report this error and must not launch a job that cannot be resumed
    /// from the target's copy. Any token claim remains in place for explicit
    /// reconciliation; this path has no safe rollback operation.
    #[error(
        "manifest {manifest_id} could not be durably stored on {host}; no jobs were launched and any token claim remains in place: {source}"
    )]
    ManifestStore {
        /// The manifest identity being persisted.
        manifest_id: String,
        /// The target that owns the recoverable manifest copy.
        host: String,
        /// The definite storage failure.
        #[source]
        source: Box<JobClientError>,
    },
    /// The manifest store may have committed, but its acknowledgement was
    /// lost before the client could confirm it.
    ///
    /// No placement is attempted. Any token claim remains in place so a retry
    /// cannot race an unknown first write into a duplicate submission; the
    /// caller must reconcile the authority or target manifest first.
    #[error(
        "manifest {manifest_id} storage on {host} is indeterminate; no jobs were launched and any token claim remains in place until the target is reconciled: {source}"
    )]
    ManifestStoreIndeterminate {
        /// The manifest identity being persisted.
        manifest_id: String,
        /// The target that owns the recoverable manifest copy.
        host: String,
        /// The transport or response failure that lost the acknowledgement.
        #[source]
        source: Box<JobClientError>,
    },
    /// A caller-owned pre-launch side effect failed after claim and storage.
    ///
    /// The claim remains owned and no rank launch is attempted. Retrying the
    /// side effect blindly could apply it twice, so callers must reconcile the
    /// side effect and the retained claim before trying again.
    #[error(
        "pre-launch hook failed after the submission was claimed and stored; no gang ranks were launched and the claim remains in place until reconciliation: {detail}"
    )]
    PreLaunchHook {
        /// The hook's diagnostic.
        detail: String,
    },
}

impl From<ResumeError> for SubmitError {
    fn from(error: ResumeError) -> Self {
        Self::RunSelection(Box::new(error))
    }
}

/// What claiming, storing and pruning found, before anything is placed.
#[derive(Debug, Clone, Default)]
pub struct Claimed {
    /// The manifest that already holds this idempotency token, if one does —
    /// in which case nothing was sent and nothing should be.
    pub already_done: Option<String>,
    /// Hosts whose finished-job prune failed, with what went wrong.
    pub prune_failed: Vec<PruneFailure>,
    /// The host the manifest text was stored on, or `None` when no host took
    /// it because placement had no candidate; a submission that launches work
    /// always has a stored manifest.
    pub stored_on: Option<String>,
    /// Authority claim creation time used in stable job ULID prefixes.
    pub submission_created_at_ms: Option<u64>,
    /// Stable identity used for deterministic matrix point job ids.
    pub submission_id: Option<String>,
    /// Passthrough values captured before claim and reused for every launch.
    ///
    /// The type redacts values from `Debug`; values only enter target job
    /// environments through the private stdin channel.
    pub effective_environment: crate::env::CapturedEnvironment,
    /// The durable authority record, when this was a tokenized submission.
    pub submission_record: Option<crate::token::SubmissionRecord>,
    /// The owner frame used to authenticate progress updates.
    pub submission_owner: Option<crate::token::TokenOwner>,
}

/// Builds the immutable sidecar before any manifest store, hook, or launch.
///
/// The generated identity token for an untokened run exists only long enough
/// to derive the namespace-scoped `TokenIdentity`; neither the raw value nor
/// the environment values enter the run record.
struct InitialRunIdentity<'a> {
    run_id: crate::run::RunId,
    fingerprint: &'a str,
    created_at_ms: u64,
}

struct SubmissionRecordValidation<'a> {
    record: &'a crate::token::SubmissionRecord,
    submission_id: &'a str,
    manifest_id: &'a str,
    kind: crate::manifest::ManifestKind,
    fingerprint: &'a str,
    options: &'a crate::token::SubmissionOptions,
    members: &'a [crate::token::SubmissionMember],
    owner: &'a crate::token::TokenOwner,
}

/// A stored manifest, the jobs already on the fleet, and what is left to place.
#[derive(Debug, Clone)]
pub struct Resumption {
    /// The host the manifest text was found on.
    pub found_on: String,
    /// The manifest, as it was stored.
    pub manifest: Manifest,
    /// Its full expansion.
    pub planned: Vec<PlannedJob>,
    /// The jobs of this manifest already on the fleet, in any state.
    pub existing: Vec<(String, crate::job::JobMeta, JobStatus)>,
    /// Liveness diagnostics retained for matched jobs, keyed by host and job
    /// id. The existing job tuple stays unchanged so resume planning keeps
    /// its compatibility projection while faces can surface uncertainty.
    pub liveness_errors: BTreeMap<(String, JobId), String>,
    /// The matrix points not yet launched.
    pub remaining: Vec<PlannedJob>,
    /// The candidate pool for what remains.
    pub hosts: Vec<Host>,
    /// The complete host set used to read earlier jobs, before placement
    /// narrowing. These hosts are observation-only during resume.
    pub observation_hosts: Vec<Host>,
    /// Per-job confinement, as at submit.
    pub host_sets: BTreeMap<String, std::collections::BTreeSet<String>>,
    /// Jobs in flight at once, capped as at submit.
    pub max_parallel: usize,
    /// Hosts that could have held a point but did not answer, tolerated only
    /// because the caller's explicit narrowing leaves them out, sorted by name.
    ///
    /// Leaving a host out is the operator's "gone for good" choice, never a
    /// silent one: its points could not be counted, so whatever it
    /// still runs may be placed again inside the narrowing, and every face
    /// names these hosts in its plan and its answer. Always empty without a
    /// narrowing, because then any unanswered host refuses.
    pub unread_excluded: Vec<String>,
}

/// Errors from finding a manifest to resume.
#[derive(Debug, thiserror::Error)]
pub enum ResumeError {
    /// Name lookup found more than one coordinated run.
    #[error(
        "manifest {name:?} has multiple coordinated runs; select one with --run-id: {run_ids:?}"
    )]
    AmbiguousRuns {
        /// Manifest name.
        name: String,
        /// Selectable durable run identities.
        run_ids: Vec<crate::run::RunId>,
    },
    /// An explicit run selector did not match the authority catalog.
    #[error("coordinated run {run_id:?} for manifest {name:?} does not exist")]
    UnknownRun {
        /// Manifest name.
        name: String,
        /// Requested durable run identity.
        run_id: crate::run::RunId,
    },
    /// A legacy name-path manifest has no coordinated authority record and
    /// cannot authorize new placement.
    #[error("manifest {name:?} has no coordinated run record; legacy state is inspection-only")]
    LegacyPlacementRefused {
        /// Manifest name.
        name: String,
    },
    /// The caller tried to increase an immutable run cap.
    #[error(
        "coordinated run {run_id:?} has immutable max_parallel {persisted}; requested {requested}"
    )]
    RunCapIncrease {
        /// Selected run identity.
        run_id: crate::run::RunId,
        /// Persisted run cap.
        persisted: usize,
        /// Requested cap.
        requested: usize,
    },
    /// No host matching the expression holds this manifest.
    #[error("no stored manifest {name:?} on any host")]
    NotStored {
        /// The manifest id that was looked for.
        name: String,
    },
    /// The stored text no longer parses, or no longer expands.
    #[error("the manifest stored on {host} no longer works: {detail}")]
    Stored {
        /// The host holding it.
        host: String,
        /// What went wrong.
        detail: String,
    },
    /// A host-set expression did not resolve.
    #[error("{0}")]
    Hosts(String),
    /// The caller's narrowing leaves a job still to place with no host at all.
    ///
    /// A narrowing intersects each remaining job's own host set (the stored
    /// manifest's `on`, or the job's `on`) and never replaces it: a
    /// narrowing that replaced it sent a plain `resume` of an `on = "@queues"`
    /// sweep to every exec host, and `hosts = "queue9"` placed entirely outside
    /// the stored set. An empty intersection is refused rather than widened.
    #[error(
        "cannot resume manifest {name:?}: narrowing {narrowing:?} leaves no host for the jobs \
         on {on:?}; a resume narrowing only selects among the hosts the manifest already names"
    )]
    NarrowedAway {
        /// The manifest id being resumed.
        name: String,
        /// The remaining jobs' own host-set expression.
        on: String,
        /// The caller's narrowing.
        narrowing: String,
    },
    /// The transport or the job engine failed.
    #[error(transparent)]
    Client(#[from] JobClientError),
    /// Some host could not be read, so what is left to place is not known.
    ///
    /// A legacy resume reads the retained jobs completely or refuses:
    /// a matrix point still running on a host that did not answer would
    /// otherwise be placed again beside itself, and a stored manifest not
    /// found while a host did not answer may well be on that host. Coordinated
    /// resumes load the immutable snapshot from authority, but an unreachable
    /// job host still leaves target state uncertain and its run permits held.
    /// Narrowing the host set to leave out a machine known to be gone is the
    /// operator's explicit choice, and the hosts it leaves out are named in
    /// [`Resumption::unread_excluded`]; there is no flag that makes the
    /// omission silent.
    ///
    /// Build it with [`ResumeError::unreachable`], which works out
    /// `retryable` from every host's error rather than the first one's.
    #[error("cannot resume manifest {name:?}: hosts {hosts:?} could not be read: {source}")]
    Unreachable {
        /// The manifest id being resumed.
        name: String,
        /// Every host that did not answer, sorted by name.
        hosts: Vec<String>,
        /// The error from the first of `hosts`.
        source: JobClientError,
        /// Whether trying again unchanged could succeed: `Some(true)` only
        /// when every host's error is a transport failure the transport calls
        /// retryable, `None` when no host's error came from the transport.
        retryable: Option<bool>,
    },
    /// A host answered, but a retained job on it has no readable `meta.json`,
    /// so whether it is a point of this manifest is not known.
    ///
    /// Not [`ResumeError::Unreachable`]: the host is up, and waiting will not
    /// repair a broken record, so calling it unreachable sent operators to
    /// look at a network that was fine. Still a refusal, for the same reason
    /// — the record may be a point that already ran. Only records whose poll
    /// line does not name another manifest can cause this. `spacedeck cancel`
    /// is not the advice: it refuses a directory whose metadata is unreadable,
    /// because it cannot tell an ordinary job from a workflow one.
    #[error(
        "cannot resume manifest {name:?}: job {job_id} on {host} has no readable meta.json in \
         {path} ({detail}), so whether it is a point of this manifest is not known; if a launch \
         was in progress there, resume again once it has settled, and if nothing is running \
         under that directory, remove it on {host} and resume again"
    )]
    UnreadableRecord {
        /// The manifest id being resumed.
        name: String,
        /// The host holding the first unreadable record.
        host: String,
        /// The first unreadable record's job id.
        job_id: crate::job::JobId,
        /// The first unreadable record's job directory on `host`.
        path: String,
        /// Why the first record could not be read.
        detail: String,
        /// Every unreadable record, the first included, sorted by host name
        /// and then job id. Never empty.
        records: Vec<crate::jobs::UnreadableJob>,
    },
}

impl ResumeError {
    /// Builds [`ResumeError::Unreachable`] from the per-host errors a counted
    /// read collected, or `None` when every host answered.
    ///
    /// `retryable` is true only when every host's error is retryable: one host
    /// that will not come back by itself makes the whole resume one that
    /// retrying unchanged will not fix.
    #[must_use]
    pub fn unreachable(name: &str, mut unanswered: Vec<(String, JobClientError)>) -> Option<Self> {
        if unanswered.is_empty() {
            return None;
        }
        unanswered.sort_by(|a, b| a.0.cmp(&b.0));
        let hosts = unanswered.iter().map(|(host, _)| host.clone()).collect();
        let transport = |error: &JobClientError| match error {
            JobClientError::Transport(transport) => Some(transport.is_retryable()),
            _ => None,
        };
        let retryable = if unanswered
            .iter()
            .all(|(_, error)| transport(error).is_none())
        {
            None
        } else {
            Some(
                unanswered
                    .iter()
                    .all(|(_, error)| transport(error) == Some(true)),
            )
        };
        let source = unanswered.swap_remove(0).1;
        Some(Self::Unreachable {
            name: name.to_owned(),
            hosts,
            source,
            retryable,
        })
    }

    /// Builds the refusal for an incomplete [`crate::jobs::ManifestJobs`]
    /// read, taking the failures out of `read`: [`ResumeError::Unreachable`]
    /// when a host did not answer (that one may clear by itself), otherwise
    /// [`ResumeError::UnreadableRecord`] when a record could not be read,
    /// otherwise `None`, and `read.jobs` is the complete answer.
    #[must_use]
    pub fn incomplete_read(name: &str, read: &mut crate::jobs::ManifestJobs) -> Option<Self> {
        if let Some(error) = Self::unreachable(name, std::mem::take(&mut read.unreachable)) {
            return Some(error);
        }
        let records = std::mem::take(&mut read.unreadable);
        let first = records.first()?;
        Some(Self::UnreadableRecord {
            name: name.to_owned(),
            host: first.host.clone(),
            job_id: first.job_id.clone(),
            path: first.path.clone(),
            detail: first.error.to_string(),
            records,
        })
    }

    /// The one host a failure is about, when there is exactly one.
    #[must_use]
    pub fn host(&self) -> Option<&str> {
        match self {
            Self::Stored { host, .. } => Some(host),
            Self::Unreachable { hosts, .. } if hosts.len() == 1 => Some(&hosts[0]),
            Self::UnreadableRecord { records, .. }
                if records.iter().all(|r| r.host == records[0].host) =>
            {
                records.first().map(|r| r.host.as_str())
            }
            Self::Client(JobClientError::Transport(transport)) => Some(transport.host()),
            _ => None,
        }
    }

    /// Whether trying again unchanged could succeed, when the failure came
    /// from the transport and the transport can say.
    ///
    /// An unreadable record is `Some(false)`: the host answered, and a broken
    /// record does not repair itself.
    #[must_use]
    pub fn retryable(&self) -> Option<bool> {
        match self {
            Self::Client(JobClientError::Transport(transport)) => Some(transport.is_retryable()),
            Self::Unreachable { retryable, .. } => *retryable,
            Self::UnreadableRecord { .. } => Some(false),
            _ => None,
        }
    }
}

/// A read under [`crate::transport::within`] that ran out of time is a
/// transport failure of the client, as one the transport reported itself.
impl From<crate::transport::TransportError> for ResumeError {
    fn from(error: crate::transport::TransportError) -> Self {
        Self::Client(JobClientError::Transport(error))
    }
}

/// Something that wants to hear about a drain as it happens.
///
/// A trait rather than a channel because the two consumers want different
/// things: the CLI prints a line, the MCP face turns each event into a
/// subscription message, and neither should have to drain a queue it did not
/// ask for.
pub trait DrainObserver: Send + Sync {
    /// A job was launched.
    fn placed(&self, _outcome: &JobOutcome) {}
    /// A job reached a terminal state.
    fn finished(&self, _outcome: &JobOutcome) {}
    /// Placement entered a held state, such as a closed night window.
    fn held(&self, _reason: &str) {}
    /// A matrix point could not be placed on this round.
    fn waiting(&self, _index: usize, _reason: &str) {}
    /// A job this drain observed as `lost` kept its leases, because the
    /// reclaim that should have freed them failed.
    ///
    /// Non-fatal by design: the job is still reported with the status the
    /// target gave it and the drain carries on with the rest of the fleet. But
    /// it is not nothing — the host keeps those slots held until a later
    /// reclaim succeeds, which is exactly the slow capacity leak reclaim
    /// exists to close — so it is reported here rather than dropped. Nothing
    /// in a serialized drain report changes; a face that wants to show it
    /// overrides this, and [`Recorder`] also routes it to its warning sink.
    fn reclaim_failed(&self, _outcome: &JobOutcome, _error: &JobClientError) {}
}

/// The observer every face needs underneath its own: the ledger line and the
/// `job_done` hook.
///
/// Both are the *watching client's* job rather than the scheduler's — the
/// target's job directory is pruned, so this is the moment and the machine
/// that knows a job ended — and both were re-implemented per face,
/// which is why the cockpit's submit wrote no ledger line at all: work placed
/// from the cockpit reached the same fleet as work placed from a shell and was
/// invisible to `spacedeck usage`.
///
/// Wraps the face's own observer rather than replacing it, so a face that also
/// prints keeps printing.
pub struct Recorder<'a> {
    manifest: Option<String>,
    ledger: Option<crate::ledger::Ledger>,
    job_done: Vec<String>,
    /// Whether a failed hook has already been reported. Once, not once per
    /// job: a misspelled program name on a fifty-job sweep would otherwise
    /// produce fifty identical lines interleaved with the results they bury.
    hook_reported: std::sync::atomic::AtomicBool,
    inner: Option<&'a dyn DrainObserver>,
    warn: Option<&'a (dyn Fn(&str) + Send + Sync)>,
}

impl<'a> Recorder<'a> {
    /// A recorder for one manifest without an ambient ledger.
    ///
    /// Application boundaries may inject their selected ledger with
    /// [`Self::with_ledger`]. Keeping fieldnode out of this constructor makes
    /// a library drain independent of the caller's XDG state.
    #[must_use]
    pub fn for_manifest(manifest: &str) -> Self {
        Self {
            manifest: Some(manifest.to_owned()),
            ledger: None,
            job_done: Vec::new(),
            hook_reported: std::sync::atomic::AtomicBool::new(false),
            inner: None,
            warn: None,
        }
    }

    /// The optional ledger to write to.
    ///
    /// Both a [`crate::ledger::Ledger`] and an `Option<Ledger>` are accepted,
    /// so application boundaries can pass an optional explicitly selected
    /// store while existing callers can inject a concrete one.
    #[must_use]
    pub fn with_ledger(mut self, ledger: impl Into<Option<crate::ledger::Ledger>>) -> Self {
        self.ledger = ledger.into();
        self
    }

    /// The argv to run locally when a job reaches a terminal state, from
    /// `[hooks] job_done`.
    #[must_use]
    pub fn with_job_done(mut self, argv: Vec<String>) -> Self {
        self.job_done = argv;
        self
    }

    /// The face's own observer, called first so its output leads.
    #[must_use]
    pub fn with_inner(mut self, inner: &'a dyn DrainObserver) -> Self {
        self.inner = Some(inner);
        self
    }

    /// Where to report a ledger write, a hook, or a lost-job reclaim that
    /// failed.
    ///
    /// Absent, all three are silent here (the inner observer still hears about
    /// a failed reclaim): a cockpit has no stderr to print to, and none of
    /// them is worth ending a drain over.
    #[must_use]
    pub fn reporting_to(mut self, warn: &'a (dyn Fn(&str) + Send + Sync)) -> Self {
        self.warn = Some(warn);
        self
    }

    fn report(&self, message: &str) {
        if let Some(warn) = self.warn {
            warn(message);
        }
    }
}

impl std::fmt::Debug for Recorder<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Recorder")
            .field("manifest", &self.manifest)
            .field("job_done", &self.job_done)
            .finish_non_exhaustive()
    }
}

impl DrainObserver for Recorder<'_> {
    fn placed(&self, outcome: &JobOutcome) {
        if let Some(inner) = self.inner {
            inner.placed(outcome);
        }
    }

    fn held(&self, reason: &str) {
        if let Some(inner) = self.inner {
            inner.held(reason);
        }
    }

    fn waiting(&self, index: usize, reason: &str) {
        if let Some(inner) = self.inner {
            inner.waiting(index, reason);
        }
    }

    fn reclaim_failed(&self, outcome: &JobOutcome, error: &JobClientError) {
        if let Some(inner) = self.inner {
            inner.reclaim_failed(outcome, error);
        }
        // Every time, not once like the hook: each line names a different
        // job whose slots are still held, which is the thing to go and fix.
        self.report(&format!(
            "could not reclaim the leases of lost job {} on {}: {error}",
            outcome.id, outcome.host
        ));
    }

    fn finished(&self, outcome: &JobOutcome) {
        if let Some(inner) = self.inner {
            inner.finished(outcome);
        }
        if let Some(ledger) = &self.ledger {
            let entry = crate::ledger::LedgerEntry::of(
                outcome,
                self.manifest.as_deref(),
                crate::ring::now_unix_ms(),
            );
            if let Err(error) = ledger.append(&entry) {
                self.report(&format!("could not write the ledger line: {error}"));
            }
        }
        if let Some(problem) = crate::inventory::fire_hook(
            &self.job_done,
            &[
                ("job_id", outcome.id.as_str()),
                ("host", &outcome.host),
                ("tag", outcome.tag.as_deref().unwrap_or("")),
                ("status", &outcome.status.to_string()),
            ],
        ) && !self
            .hook_reported
            .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            self.report(&problem);
        }
    }
}

/// An observer that does nothing.
#[derive(Debug, Clone, Copy, Default)]
pub struct SilentObserver;

impl DrainObserver for SilentObserver {}

/// The moving parts of one drain, kept together so the round functions can be
/// read on their own.
struct DrainState<'a> {
    queue: std::collections::VecDeque<&'a PlannedJob>,
    in_flight: BTreeMap<JobId, JobOutcome>,
    earlier: BTreeMap<(String, JobId), EarlierJob>,
    terminal_holds: BTreeMap<JobId, JobOutcome>,
    /// This drain's finished jobs about to release what they held; one that
    /// stops being about to moves to `terminal_holds` (see [`Release`]).
    quiescing: BTreeMap<(String, JobId), u32>,
    observation_hosts: Vec<Host>,
    coordinated_admission: bool,
    report_earlier: bool,
    unavailable_observation_rounds: u32,
    cursor: usize,
    placements: usize,
    report: DrainReport,
}

#[derive(Debug, Clone)]
struct EarlierJob {
    outcome: JobOutcome,
    liveness_uncertain: bool,
    /// What it still holds once finished; see [`Release`].
    release: Release,
}

impl EarlierJob {
    fn holds_capacity(&self) -> bool {
        self.outcome.status.holds_slots()
            || self.liveness_uncertain
            || self.release != Release::Done
    }

    fn needs_observation(&self) -> bool {
        self.liveness_uncertain
            || (self.outcome.status.holds_slots() && !self.outcome.status.is_terminal())
    }

    fn update_observation(
        &mut self,
        observation: Option<(JobStatus, bool)>,
        (watching, held): (bool, bool),
    ) -> EarlierUpdate {
        let Some((status, liveness_uncertain)) = observation else {
            return EarlierUpdate {
                released: false,
                unavailable: true,
            };
        };
        let had_capacity = self.holds_capacity();
        if !liveness_uncertain {
            self.outcome.status = status;
        }
        self.liveness_uncertain = liveness_uncertain;
        // A slot-holding terminal status (`unkillable`) is a static hold.
        self.release = if self.outcome.status.is_terminal() && !self.outcome.status.holds_slots() {
            self.release.next(watching, held)
        } else {
            Release::Done
        };
        EarlierUpdate {
            released: had_capacity && !self.holds_capacity(),
            unavailable: liveness_uncertain,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct EarlierUpdate {
    released: bool,
    unavailable: bool,
}

impl DrainState<'_> {
    fn capacity_used(&self) -> usize {
        self.in_flight.len()
            + self.terminal_holds.len()
            + self.quiescing.len()
            + self
                .earlier
                .values()
                .filter(|job| job.holds_capacity())
                .count()
    }

    fn has_earlier_observation_work(&self) -> bool {
        ((self.coordinated_admission || !self.queue.is_empty())
            && self.earlier.values().any(EarlierJob::needs_observation))
            || self.awaits_release()
    }

    /// A finished job is watched to quiescence only while queued work waits
    /// on it: with nothing left to admit, the next drain or prune releases
    /// its permit, and a drain that stayed would outlive every job it placed.
    fn awaits_release(&self) -> bool {
        !self.queue.is_empty()
            && (!self.quiescing.is_empty()
                || self.earlier.values().any(|job| job.release.is_watching()))
    }

    fn has_static_capacity_hold(&self) -> bool {
        !self.terminal_holds.is_empty()
            || self.earlier.values().any(|job| {
                job.holds_capacity() && !job.needs_observation() && !job.release.is_watching()
            })
    }
}

/// A durable matrix admission fence used by authority-backed drains.
///
/// The scheduler chooses a host from the immutable candidate snapshot, then
/// asks this seam to persist the member-to-host choice before calling the
/// target job client. A retry can therefore restrict the same member to its
/// recorded host, while a concurrent CAS loser stops before launch.
trait MatrixAdmission: Send {
    fn pinned_host(&self, member_id: &str) -> Option<String>;

    fn admit<'a>(
        &'a mut self,
        member_id: &str,
        job_id: &str,
        host: &str,
    ) -> Pin<Box<dyn Future<Output = Result<bool, JobClientError>> + Send + 'a>>;

    fn submitted<'a>(
        &'a mut self,
        _member_id: &str,
        _job_id: &str,
        _host: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), JobClientError>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }

    fn observed<'a>(
        &'a mut self,
        _host: &'a str,
        _boot_id: &'a str,
        _observation: &'a crate::job::JobObservation,
    ) -> Pin<Box<dyn Future<Output = Result<(), JobClientError>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }

    /// Whether this job's run permit still counts against the run's cap.
    fn holds_permit(&self, _job_id: &str) -> bool {
        false
    }
}

struct RunMatrixAdmission<'client, 'transport, 'record> {
    client: &'client JobClient<'transport>,
    authority: &'client crate::token::TokenAuthority,
    inventory: &'client [Host],
    record: &'record mut crate::run::RunRecord,
    submission: Option<&'record mut crate::token::SubmissionRecord>,
    submission_identity: Option<&'record crate::token::TokenIdentity>,
    submission_owner: Option<&'record crate::token::TokenOwner>,
    caller_cap: usize,
}

struct RunGangAcknowledgementSink<'sink, 'client, 'transport, 'record> {
    run_admission: &'sink mut RunMatrixAdmission<'client, 'transport, 'record>,
    client: &'sink JobClient<'transport>,
    authority: &'sink crate::token::TokenAuthority,
    inventory: &'sink [Host],
    identity: &'sink crate::token::TokenIdentity,
    owner: &'sink crate::token::TokenOwner,
    submission: &'sink mut crate::token::SubmissionRecord,
    expected_submission: crate::token::SubmissionRecord,
    observer: &'sink dyn DrainObserver,
    admission: &'sink crate::gang::Admission,
    run_id: &'sink crate::run::RunId,
}

/// A candidate pool, and which hosts each job-level `on` expression names.
pub type PlacementScope = (
    Vec<Host>,
    BTreeMap<String, std::collections::BTreeSet<String>>,
);

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
