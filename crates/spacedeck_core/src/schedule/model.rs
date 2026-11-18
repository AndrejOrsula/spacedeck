//! Shared scheduling data types.

use std::collections::BTreeMap;

use super::{
    ACTIVE_POLL_INTERVAL, EXTERNAL_CAPACITY_REFRESH_INTERVAL, RELEASE_POLLS_BEFORE_HOLDING,
};
use crate::env::CapturedEnvironment;
use crate::gang::{Admission, GangPlan};
use crate::inventory::{Host, Limits};
use crate::job::{JobId, JobMeta, JobStatus};
use crate::launch;
use crate::manifest::{Manifest, ManifestKind, PlannedJob};
use crate::run::{RunId, RunRecord};
use crate::telemetry::{HostSample, Sampler};
use crate::token::{SubmissionMember, SubmissionOptions, SubmissionRecord, TokenOwner};
use jiff::Timestamp;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

/// What a finished job still holds, as its polls show it.
///
/// The supervisor writes the outcome before it releases the slot lease and
/// exits, and a coordinated run permit is released only on quiescence, so a
/// reported exit is not yet room for the next job.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum Release {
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
    pub(super) fn next(self, watching: bool, held: bool) -> Self {
        match (self, watching) {
            (Self::Held, true) => Self::Held,
            (Self::Watching(polls), true) if polls >= RELEASE_POLLS_BEFORE_HOLDING => Self::Held,
            (Self::Watching(polls), true) => Self::Watching(polls + 1),
            (Self::Done, true) => Self::Watching(1),
            (_, false) if held => Self::Held,
            (_, false) => Self::Done,
        }
    }

    pub(super) fn is_watching(self) -> bool {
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
    pub sample: Option<HostSample>,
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
    pub(super) fn gpu_temp(&self) -> Option<u32> {
        self.sample.as_ref().and_then(|s| {
            s.gpus
                .iter()
                .filter(|g| !g.temperature_unknown)
                .map(|g| g.temperature_c)
                .max()
        })
    }

    /// The one-minute load average, when the host answered.
    pub(super) fn load(&self) -> Option<f64> {
        self.sample.as_ref().and_then(|s| s.load.map(|l| l[0]))
    }

    /// Slots in use, by lease.
    pub(super) fn used(&self) -> u32 {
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
    pub poll_interval: Duration,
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
    pub host_sets: BTreeMap<String, BTreeSet<String>>,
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
    pub sampler: Option<Arc<Sampler>>,
    /// Injected wall clock for window evaluation; absent uses the real clock.
    pub wall_clock: Option<fn() -> Timestamp>,
    /// Maximum interval between capacity snapshots while work remains queued.
    ///
    /// This bounds how long an external lease release can remain invisible.
    /// Tests may set a shorter interval and inject their own clock through
    /// [`drain_with_clock`](crate::schedule::drain_with_clock).
    pub capacity_refresh_interval: Duration,
    /// How long a fleet occupied by other work may hold queued work before it
    /// is reported unplaced. `None` keeps the barren-round stop, which a
    /// resume wants: it answers now rather than waiting out another client.
    /// A manifest window replaces this bound with the window's close.
    pub occupied_wait: Option<Duration>,
    /// Coordinated run identity stamped into every target job record.
    pub run_id: Option<RunId>,
}

impl Default for DrainOptions {
    fn default() -> Self {
        Self {
            max_parallel: 8,
            allow_degraded: false,
            log_cap_bytes: launch::DEFAULT_LOG_CAP_BYTES,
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
            occupied_wait: None,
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

/// Everything a submit decides before anything reaches a host.
///
/// Produced by [`prepare_submit`](crate::schedule::prepare_submit) and consumed by
/// [`submit_manifest`](crate::schedule::submit_manifest), with the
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
    pub host_sets: BTreeMap<String, BTreeSet<String>>,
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
    pub limits: Limits,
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
    pub plan: GangPlan,
    /// The candidate pool from the manifest's host expression.
    pub hosts: Vec<Host>,
    /// Resolved rank-specific host sets, keyed by expression.
    pub host_sets: BTreeMap<String, BTreeSet<String>>,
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
    pub limits: Limits,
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
    pub fn host_sets(&self) -> &BTreeMap<String, BTreeSet<String>> {
        match self {
            Self::Matrix(prepared) => &prepared.host_sets,
            Self::Gang(prepared) => &prepared.host_sets,
        }
    }

    /// The kind named by the manifest.
    #[must_use]
    pub fn kind(&self) -> ManifestKind {
        match self {
            Self::Matrix(_) => ManifestKind::Matrix,
            Self::Gang(_) => ManifestKind::Gang,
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
    pub sampler: Option<Arc<Sampler>>,
    /// Explicit coordinated run selection for resume and retry adapters.
    ///
    /// New submissions choose their run identity from the token or mint an
    /// independent identity; callers cannot select or reuse an arbitrary ID.
    pub run_id: Option<RunId>,
    /// Injected wall clock for window evaluation; absent uses the real clock.
    ///
    /// One clock judges a gang's admission, its reservation and its first
    /// rank submit, and the drain a matrix submit runs.
    pub wall_clock: Option<fn() -> Timestamp>,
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
    pub run_id: RunId,
    /// Existing matrix or gang submission result.
    pub outcome: SubmittedSubmission,
}

/// A coordinated resume selection and its recovery snapshot.
#[derive(Debug, Clone)]
pub struct CoordinatedResumption {
    /// Selected durable run identity.
    pub run_id: RunId,
    /// Original selector, preserving the distinction between explicit and omitted.
    pub requested_run_id: Option<RunId>,
    /// Complete bounded catalog observed during selection, for approval binding.
    pub run_ids: Vec<RunId>,
    /// Latest sidecar used to select and admit this run.
    pub record: RunRecord,
    /// Existing discovery projection used by faces for prior-job summaries.
    pub inner: Resumption,
    /// The limits this selection expanded and capped the snapshot under.
    ///
    /// Resume revalidation re-runs discovery after approval and must reuse
    /// these rather than the compiled-in defaults, so the approved expansion
    /// and running cap are the ones that launch.
    pub limits: Limits,
}

/// A selected coordinated run and its immutable manifest snapshot.
#[derive(Debug, Clone)]
pub struct SelectedCoordinatedRun {
    /// Validated run authority sidecar.
    pub record: RunRecord,
    /// Exact immutable UTF-8 TOML bytes registered with the sidecar.
    pub snapshot: Vec<u8>,
    /// Complete bounded catalog observed during selection, for approval binding.
    pub run_ids: Vec<RunId>,
}

/// Result of draining one coordinated run.
#[derive(Debug, Clone)]
pub struct CoordinatedDrainReport {
    /// Durable run identity.
    pub run_id: RunId,
    /// Existing per-invocation drain report.
    pub report: DrainReport,
}

/// What a shared gang submission did after admission.
#[derive(Debug, Clone)]
pub struct GangSubmitReport {
    /// The deterministic rank-to-host admission.
    pub admission: Admission,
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
    pub effective_environment: CapturedEnvironment,
    /// The durable authority record, when this was a tokenized submission.
    pub submission_record: Option<SubmissionRecord>,
    /// The owner frame used to authenticate progress updates.
    pub submission_owner: Option<TokenOwner>,
}

/// Builds the immutable sidecar before any manifest store, hook, or launch.
///
/// The generated identity token for an untokened run exists only long enough
/// to derive the namespace-scoped `TokenIdentity`; neither the raw value nor
/// the environment values enter the run record.
pub(super) struct InitialRunIdentity<'a> {
    pub(super) run_id: RunId,
    pub(super) fingerprint: &'a str,
    pub(super) created_at_ms: u64,
}

pub(super) struct SubmissionRecordValidation<'a> {
    pub(super) record: &'a SubmissionRecord,
    pub(super) submission_id: &'a str,
    pub(super) manifest_id: &'a str,
    pub(super) kind: ManifestKind,
    pub(super) fingerprint: &'a str,
    pub(super) options: &'a SubmissionOptions,
    pub(super) members: &'a [SubmissionMember],
    pub(super) owner: &'a TokenOwner,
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
    pub existing: Vec<(String, JobMeta, JobStatus)>,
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
    pub host_sets: BTreeMap<String, BTreeSet<String>>,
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

/// A candidate pool, and which hosts each job-level `on` expression names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementScope {
    /// The candidate pool: the manifest's hosts, widened by every job-level
    /// `on` expression's hosts.
    pub hosts: Vec<Host>,
    /// The host names each job-level `on` expression resolves to.
    pub host_sets: BTreeMap<String, BTreeSet<String>>,
}
