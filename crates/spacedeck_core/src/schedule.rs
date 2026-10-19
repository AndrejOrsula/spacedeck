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
use std::fmt::Write as _;
use std::future::Future;
use std::pin::Pin;

use crate::inventory::Host;
use crate::job::{JobId, JobStatus};
use crate::jobs::{
    GangAcknowledgementSink, GangRankAcknowledgement, JobClient, JobClientError, SubmitOrigin,
    SubmitRequest,
};
use crate::manifest::{Manifest, PlacementPolicy, PlannedJob, Prefer};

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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Exclusion {
    /// Inventory host name.
    pub host: String,
    /// Human-readable admission failure.
    pub reason: String,
}

/// Filters candidates by required disk and interactive-session evidence.
///
/// An inactive policy preserves every candidate, including missing telemetry.
/// Required unknown evidence fails closed; probe and configured users are exempt.
#[must_use]
pub fn admit<'a>(
    candidates: &[Candidate<'a>],
    policy: &PlacementPolicy,
    host_user: impl Fn(&Host) -> Option<&str>,
) -> (Vec<Candidate<'a>>, Vec<Exclusion>) {
    let mut admitted = Vec::new();
    let mut excluded = Vec::new();
    for candidate in candidates {
        let reason = if policy.is_active() {
            admission_reason(candidate, policy, host_user(candidate.host))
        } else {
            None
        };
        if let Some(reason) = reason {
            excluded.push(Exclusion {
                host: candidate.host.name.clone(),
                reason,
            });
        } else {
            admitted.push(candidate.clone());
        }
    }
    (admitted, excluded)
}

fn admission_reason(
    candidate: &Candidate<'_>,
    policy: &PlacementPolicy,
    user: Option<&str>,
) -> Option<String> {
    let Some(sample) = candidate.sample.as_ref().filter(|s| s.reachable) else {
        return Some("no telemetry sample".to_owned());
    };
    if let Some(floor) = policy.min_disk_kib {
        let Some(avail) = sample.disk_available_kb else {
            return Some("free disk unknown".to_owned());
        };
        if avail < floor {
            return Some(format!("free disk {avail} KiB below {floor} KiB"));
        }
    }
    if let Some(unattended) = &policy.unattended {
        if let Some(error) = &sample.sessions_error {
            return Some(error.clone());
        }
        if sample.probe_user.is_none() {
            return Some("session telemetry unknown".to_owned());
        }
        for session in &sample.sessions {
            if Some(session.user.as_str()) != sample.probe_user.as_deref()
                && Some(session.user.as_str()) != user
                && (unattended.idle_hours == 0
                    || !session.idle.at_least_hours(unattended.idle_hours))
            {
                return Some(format!(
                    "session {} on {} idle {}",
                    session.user, session.line, session.idle
                ));
            }
        }
    }
    None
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

/// Chooses a host for one job, or `None` when nothing fits.
///
/// **Fill-first with a round-robin tiebreak.** Among the hosts that satisfy the
/// job's tag constraints and have room, the one with the *fewest* free slots
/// wins, so a fleet fills machine by machine instead of scattering a sweep
/// across every card in it. That matters more than it sounds: a run spread
/// one-job-per-host leaves no host able to take a later two-slot job, and
/// packing is also what lets idle machines actually go idle.
///
/// The tiebreak advances `cursor`, so a run of identical single-slot jobs on an
/// empty fleet still spreads rather than piling onto whichever host sorts
/// first — the degenerate case fill-first would otherwise handle badly.
///
/// With a `prefer`, the tie among equally free hosts is broken by that
/// preference first and the cursor second: `coolest` takes the host whose
/// hottest GPU is coolest, `least-loaded` the lowest one-minute load,
/// `fewest-jobs` the fewest leased slots, and `most-disk` the most available
/// disk space. A host without the figure sorts
/// last; `coolest` among hosts with no GPU temperature at all is
/// `least-loaded`.
#[must_use]
pub fn choose<'a>(
    job: &PlannedJob,
    candidates: &[Candidate<'a>],
    cursor: &mut usize,
    prefer: Option<Prefer>,
) -> Option<&'a Host> {
    let mut eligible: Vec<usize> = candidates
        .iter()
        .enumerate()
        .filter(|(_, candidate)| {
            job.require
                .iter()
                .all(|tag| candidate.host.tags.iter().any(|t| t == tag))
                && candidate.free >= job.slots
        })
        .map(|(index, _)| index)
        .collect();

    if eligible.is_empty() {
        return None;
    }

    // Fewest free slots first; the host name breaks the sort so the order does
    // not depend on inventory iteration order, which would make `--plan`
    // unreproducible.
    eligible.sort_by(|&a, &b| {
        candidates[a]
            .free
            .cmp(&candidates[b].free)
            .then_with(|| candidates[a].host.name.cmp(&candidates[b].host.name))
    });

    let tightest = candidates[eligible[0]].free;
    let mut tied: Vec<usize> = eligible
        .into_iter()
        .filter(|&i| candidates[i].free == tightest)
        .collect();
    if let Some(prefer) = prefer {
        tied = preferred(candidates, &tied, prefer);
    }
    let pick = tied[*cursor % tied.len()];
    *cursor = cursor.wrapping_add(1);
    Some(candidates[pick].host)
}

/// The subset of `tied` a preference picks, in the same order.
///
/// Never empty when `tied` is not: a preference narrows a tie and cannot
/// refuse a host, because it is a preference and not a constraint.
fn preferred(candidates: &[Candidate<'_>], tied: &[usize], prefer: Prefer) -> Vec<usize> {
    let effective = match prefer {
        // Where no tied host reports a GPU temperature the question has no
        // answer, and the honest fallback is the load.
        Prefer::Coolest if tied.iter().all(|&i| candidates[i].gpu_temp().is_none()) => {
            Prefer::LeastLoaded
        }
        other => other,
    };
    // A missing figure sorts after every present one: an unreachable host is
    // still a candidate — it had a free slot when asked — but it is not the
    // host the preference would name.
    let key = |i: usize| -> (bool, u64) {
        match effective {
            Prefer::Coolest => candidates[i]
                .gpu_temp()
                .map_or((true, 0), |t| (false, u64::from(t))),
            Prefer::LeastLoaded => candidates[i]
                .load()
                .map_or((true, 0), |l| (false, load_key(l))),
            Prefer::FewestJobs => (false, u64::from(candidates[i].used())),
            Prefer::MostDisk => candidates[i]
                .sample
                .as_ref()
                .and_then(|s| s.disk_available_kb)
                .map_or((true, 0), |disk| (false, u64::MAX - disk)),
        }
    };
    let best = tied.iter().map(|&i| key(i)).min();
    tied.iter()
        .copied()
        .filter(|&i| Some(key(i)) == best)
        .collect()
}

/// A load average as an ordering key, in hundredths and never negative.
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
fn load_key(load: f64) -> u64 {
    (load.max(0.0) * 100.0).round() as u64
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

/// Reads, overrides, expands and resolves a manifest, and decides nothing else.
///
/// The `on` override lands on the manifest *before* expansion, never beside it:
/// `expand` copies `manifest.on` onto every planned job and placement then
/// filters candidates by that copy, so an override applied only to the host
/// lookup widens the candidate list and is filtered straight back out. That
/// bug shipped once, in one face, and it sends work to the wrong machine —
/// which is why the ordering lives here now rather than in three places that
/// each have to remember it.
///
/// A `[job]` block's own `on` is deliberately left alone: `--on` overrides
/// *the manifest's* host set, and a job that names its own machine is the
/// narrower statement.
///
/// # Errors
///
/// [`PrepareError`], one variant per stage.
pub fn prepare_submit(
    text: &str,
    on: Option<&str>,
    max_parallel: Option<usize>,
    limits: &crate::inventory::Limits,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
) -> Result<Prepared, PrepareError> {
    prepare_submit_with(text, on, &[], max_parallel, limits, hosts_for)
}

/// [`prepare_submit`], with axis overrides.
///
/// The overrides are applied before expansion and *before* the stored text is
/// taken, so what the targets keep is the manifest that ran rather than the
/// one it was narrowed from. A `resume` reads that copy, and resuming a
/// one-seed run into a five-seed sweep would be the surprise this avoids.
///
/// # Errors
///
/// As [`prepare_submit`], plus [`PrepareError::Parse`] for an axis the
/// manifest does not have — refused by name, because an override that silently
/// added an axis would run the sweep the operator was narrowing away from.
pub fn prepare_submit_with(
    text: &str,
    on: Option<&str>,
    axes: &[(String, Vec<crate::manifest::AxisValue>)],
    max_parallel: Option<usize>,
    limits: &crate::inventory::Limits,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
) -> Result<Prepared, PrepareError> {
    let mut manifest = Manifest::from_toml(text).map_err(|e| PrepareError::Parse(e.to_string()))?;
    if let Some(on) = on {
        on.clone_into(&mut manifest.manifest.on);
    }
    for (axis, values) in axes {
        manifest
            .set_axis(axis, values.clone())
            .map_err(|e| PrepareError::Parse(e.to_string()))?;
    }
    // Re-serialised rather than patched whenever the command line narrowed
    // something: the document the targets store is the one that was planned,
    // and there is one place that turns a manifest into TOML.
    //
    // `on` is included for the reason `--set` is. `resume` reads the stored
    // text and takes its `on` from it, so a submit narrowed to one host that
    // stored the manifest's original expression would be resumed across every
    // host that expression matches — a narrowing that survives only until the
    // next verb is not a narrowing.
    let text = if on.is_some() || !axes.is_empty() {
        toml::to_string(&manifest).map_err(|e| {
            PrepareError::Parse(format!("could not write the narrowed manifest: {e}"))
        })?
    } else {
        text.to_owned()
    };
    let expression = manifest.manifest.on.clone();
    let planned = manifest
        .expand(limits.max_jobs_per_manifest)
        .map_err(|e| PrepareError::Expand(e.to_string()))?;
    let manifest_hosts = hosts_for(&expression).map_err(PrepareError::Hosts)?;
    let (hosts, host_sets) =
        resolve_job_host_sets(&planned, &manifest_hosts, &expression, hosts_for)
            .map_err(PrepareError::Hosts)?;
    Ok(Prepared {
        max_parallel: bounded_parallelism(max_parallel, &manifest, limits),
        manifest,
        planned,
        hosts,
        host_sets,
        expression,
        text,
        limits: limits.clone(),
    })
}

/// Reads, overrides and prepares either a matrix or a gang.
///
/// This is the shared kind-dispatch seam for CLI, HTTP and MCP callers. Matrix
/// preparation keeps the existing expansion and per-job host resolution.
/// Gang preparation builds a `crate::gang::GangPlan` and resolves every
/// rank-specific host expression without performing target I/O.
///
/// # Errors
///
/// `PrepareError` for parsing, expansion, host resolution or gang planning.
pub fn prepare_submission(
    text: &str,
    on: Option<&str>,
    max_parallel: Option<usize>,
    limits: &crate::inventory::Limits,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
) -> Result<PreparedSubmission, PrepareError> {
    prepare_submission_with(text, on, &[], max_parallel, limits, hosts_for)
}

/// `prepare_submission`, with matrix axis overrides.
///
/// Overrides are applied before the kind branch, so the stored text and all
/// planning facts describe the same effective manifest on every face.
///
/// # Errors
///
/// Returns [`PrepareError`] when parsing, expansion, host resolution, or gang
/// planning fails.
pub fn prepare_submission_with(
    text: &str,
    on: Option<&str>,
    axes: &[(String, Vec<crate::manifest::AxisValue>)],
    max_parallel: Option<usize>,
    limits: &crate::inventory::Limits,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
) -> Result<PreparedSubmission, PrepareError> {
    let mut manifest = Manifest::from_toml(text).map_err(|e| PrepareError::Parse(e.to_string()))?;
    if let Some(on) = on {
        on.clone_into(&mut manifest.manifest.on);
    }
    for (axis, values) in axes {
        manifest
            .set_axis(axis, values.clone())
            .map_err(|e| PrepareError::Parse(e.to_string()))?;
    }

    if manifest.manifest.kind == crate::manifest::ManifestKind::Matrix {
        let effective_text =
            text_with_overrides(&manifest, text, on.is_some() || !axes.is_empty())?;
        return prepare_submit_with(&effective_text, None, &[], max_parallel, limits, hosts_for)
            .map(PreparedSubmission::Matrix);
    }

    let effective_text = text_with_overrides(&manifest, text, on.is_some() || !axes.is_empty())?;
    manifest
        .validate()
        .map_err(|e| PrepareError::Expand(e.to_string()))?;
    if !axes.is_empty() {
        return Err(PrepareError::Expand(
            "gang submissions cannot carry matrix axis overrides".to_owned(),
        ));
    }
    let plan = crate::gang::GangPlan::from_manifest(&manifest)
        .map_err(|e| PrepareError::Expand(e.to_string()))?;
    if usize::try_from(plan.workers).unwrap_or(usize::MAX) > limits.max_jobs_per_manifest {
        return Err(PrepareError::Expand(format!(
            "gang {:?} has {} workers, above max_jobs_per_manifest {}",
            manifest.manifest.name, plan.workers, limits.max_jobs_per_manifest
        )));
    }
    let expression = manifest.manifest.on.clone();
    let hosts = hosts_for(&expression).map_err(PrepareError::Hosts)?;
    let mut host_sets = BTreeMap::new();
    host_sets.insert(
        expression.clone(),
        hosts.iter().map(|host| host.name.clone()).collect(),
    );
    for rank in &plan.ranks {
        if let Some(expression) = rank.on.as_deref() {
            let matched = hosts_for(expression).map_err(PrepareError::Hosts)?;
            host_sets.insert(
                expression.to_owned(),
                matched.iter().map(|host| host.name.clone()).collect(),
            );
        }
    }
    let max_parallel = bounded_parallelism(max_parallel, &manifest, limits);
    Ok(PreparedSubmission::Gang(PreparedGang {
        manifest,
        plan,
        hosts,
        host_sets,
        expression,
        max_parallel,
        text: effective_text,
        limits: limits.clone(),
    }))
}

fn text_with_overrides(
    manifest: &Manifest,
    original: &str,
    changed: bool,
) -> Result<String, PrepareError> {
    if changed {
        toml::to_string(manifest)
            .map_err(|e| PrepareError::Parse(format!("could not write the narrowed manifest: {e}")))
    } else {
        Ok(original.to_owned())
    }
}

/// A manifest may lower the configured cap but never raise it.
///
/// A blast-radius limit that a submitted file can widen is not a limit.
fn bounded_parallelism(
    requested: Option<usize>,
    manifest: &Manifest,
    limits: &crate::inventory::Limits,
) -> usize {
    requested
        .or(manifest.manifest.max_parallel)
        .unwrap_or(limits.max_running_per_manifest)
        .min(limits.max_running_per_manifest)
        .max(1)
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

/// Resolves the run identity that a submit plan and approval must bind.
///
/// Token-backed submits have a deterministic identity derived from the
/// effective request. Untokened submits use the caller's previewed identity
/// when present, otherwise mint a fresh independent identity.
///
/// # Errors
///
/// Returns [`SubmitError`] when the request fingerprint is invalid or a
/// caller-selected run ID conflicts with the token-derived identity.
pub fn submission_run_id(
    prepared: &PreparedSubmission,
    options: &SubmitOptions,
) -> Result<crate::run::RunId, SubmitError> {
    let manifest = prepared.manifest();
    let effective_environment = crate::env::CapturedEnvironment::capture(&options.env_passthrough);
    let fingerprint = effective_submission_fingerprint(
        manifest,
        options,
        prepared.kind(),
        &effective_environment,
    )?;
    let token = options.token.as_deref().filter(|token| !token.is_empty());
    if let Some(token) = token {
        let id = crate::run::RunId::parse(submission_identity(
            &manifest.manifest.name,
            prepared.kind(),
            token,
            &fingerprint,
        ))
        .map_err(|error| SubmitError::Fingerprint(error.to_string()))?;
        if options
            .run_id
            .as_ref()
            .is_some_and(|selected| selected != &id)
        {
            return Err(SubmitError::RunIdNotSelectable);
        }
        return Ok(id);
    }
    options
        .run_id
        .clone()
        .map_or_else(mint_run_id, Ok)
        .map_err(|error| SubmitError::Fingerprint(error.to_string()))
}

fn mint_run_id() -> Result<crate::run::RunId, crate::run::RunError> {
    // Keep the shared `RunId` model free of a randomness dependency. The
    // scheduler is the authority-facing adapter and mints independent
    // untokened submissions from fresh ULID entropy.
    let entropy = ulid::Ulid::generate().to_bytes();
    crate::run::RunId::parse(crate::token::fingerprint_fields(&[(
        "independent-manifest-run",
        &entropy,
    )]))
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

async fn prune_finished_jobs_with_run_authority(
    client: &JobClient<'_>,
    hosts: &[Host],
    retention_days: u32,
    concurrency: usize,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
) -> Vec<PruneFailure> {
    if retention_days == 0 {
        return Vec::new();
    }

    let prunes = hosts.iter().cloned().map(|host| async move {
        client
            .prune_with_run_authority(&host, retention_days, Some(authority), inventory)
            .await
    });
    let results = crate::fanout::buffered(prunes, concurrency.max(1)).await;
    hosts
        .iter()
        .zip(results)
        .filter_map(|(host, result)| {
            result.err().map(|error| PruneFailure {
                host: host.name.clone(),
                error: error.to_string(),
            })
        })
        .collect()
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

/// Legacy claim/store entrypoint retained as a fail-closed compatibility API.
///
/// # Errors
///
/// Always returns [`SubmitError::RunCoordinationRequired`].
#[expect(
    clippy::unused_async,
    reason = "preserve the public async signature while fencing legacy manifest placement"
)]
pub async fn claim_store_and_prune(
    client: &JobClient<'_>,
    prepared: &Prepared,
    options: &SubmitOptions,
) -> Result<Claimed, SubmitError> {
    let _ = (client, prepared, options);
    Err(SubmitError::RunCoordinationRequired)
}

/// Legacy claim/store entrypoint retained as a fail-closed compatibility API.
///
/// Manifest placement must use the coordinated run authority path.
///
/// # Errors
///
/// Always returns [`SubmitError::RunCoordinationRequired`].
#[expect(
    clippy::unused_async,
    reason = "preserve the public async signature while fencing legacy manifest placement"
)]
pub async fn claim_store_and_prune_with_authority(
    client: &JobClient<'_>,
    prepared: &Prepared,
    options: &SubmitOptions,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
) -> Result<Claimed, SubmitError> {
    let _ = (client, prepared, options, authority, inventory);
    Err(SubmitError::RunCoordinationRequired)
}

/// Submits a prepared matrix through the stable authority protocol.
///
/// # Errors
///
/// Returns [`SubmitError`] when claiming, storing, pruning, or draining fails.
pub async fn submit_manifest_with_authority(
    client: &JobClient<'_>,
    prepared: &Prepared,
    options: &SubmitOptions,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
    observer: &dyn DrainObserver,
) -> Result<Submitted, SubmitError> {
    let coordinated = submit_prepared_with_run_authority(
        client,
        &PreparedSubmission::Matrix(prepared.clone()),
        options,
        authority,
        inventory,
        observer,
    )
    .await?;
    match coordinated.outcome {
        SubmittedSubmission::AlreadyDone { owner } => Ok(Submitted::AlreadyDone { owner }),
        SubmittedSubmission::Matrix(report) => Ok(Submitted::Placed(report)),
        SubmittedSubmission::Gang(_) => Err(SubmitError::RunCoordinationRequired),
    }
}

/// Strict matrix submit with the caller's durable pre-launch hook.
///
/// # Errors
///
/// Returns [`SubmitError`] when authority validation, claim, storage, hook,
/// admission, or launch fails.
pub async fn submit_manifest_with_authority_and_hook<F, Fut>(
    client: &JobClient<'_>,
    prepared: &Prepared,
    options: &SubmitOptions,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
    observer: &dyn DrainObserver,
    before_launch: F,
) -> Result<Submitted, SubmitError>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<(), SubmitError>>,
{
    let coordinated = submit_prepared_with_run_authority_and_hook(
        client,
        &PreparedSubmission::Matrix(prepared.clone()),
        options,
        authority,
        inventory,
        observer,
        before_launch,
    )
    .await?;
    match coordinated.outcome {
        SubmittedSubmission::AlreadyDone { owner } => Ok(Submitted::AlreadyDone { owner }),
        SubmittedSubmission::Matrix(report) => Ok(Submitted::Placed(report)),
        SubmittedSubmission::Gang(_) => Err(SubmitError::RunCoordinationRequired),
    }
}

/// Legacy manifest-submit entrypoint retained as a fail-closed compatibility API.
///
/// Use [`submit_prepared_with_run_authority`] with a configured authority and
/// complete inventory to submit a matrix or gang.
///
/// # Errors
///
/// Always returns [`SubmitError::RunCoordinationRequired`].
#[expect(
    clippy::unused_async,
    reason = "preserve the public async signature while fencing legacy manifest placement"
)]
pub async fn submit_prepared(
    client: &JobClient<'_>,
    prepared: &PreparedSubmission,
    options: &SubmitOptions,
    observer: &dyn DrainObserver,
) -> Result<SubmittedSubmission, SubmitError> {
    let _ = (client, prepared, options, observer);
    Err(SubmitError::RunCoordinationRequired)
}

/// The authority-backed variant of [`submit_prepared`].
///
/// # Errors
///
/// Returns [`SubmitError`] when authority validation, claiming, storing,
/// pruning, admission, or launching fails.
pub async fn submit_prepared_with_authority(
    client: &JobClient<'_>,
    prepared: &PreparedSubmission,
    options: &SubmitOptions,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
    observer: &dyn DrainObserver,
) -> Result<SubmittedSubmission, SubmitError> {
    Ok(submit_prepared_with_run_authority(
        client, prepared, options, authority, inventory, observer,
    )
    .await?
    .outcome)
}

/// Submits a prepared manifest through the strict authority sidecar.
///
/// The immutable run snapshot and sidecar are committed before durable hook
/// progress, target slot admission, or launch. The supplied authority must
/// have an explicit absolute state root; no name-path manifest is written.
///
/// # Errors
///
/// Returns [`SubmitError`] when authority validation, claim, storage,
/// admission, or launch fails.
pub async fn submit_prepared_with_run_authority(
    client: &JobClient<'_>,
    prepared: &PreparedSubmission,
    options: &SubmitOptions,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
    observer: &dyn DrainObserver,
) -> Result<SubmittedCoordinated, SubmitError> {
    submit_prepared_with_run_authority_and_hook(
        client,
        prepared,
        options,
        authority,
        inventory,
        observer,
        || async { Ok(()) },
    )
    .await
}

/// Strict coordinated submit with a durable once-only pre-launch hook seam.
///
/// Matrix permits are reserved with sidecar CAS before target slot claims.
/// Target job IDs are deterministic from the selected run and member, so a
/// lost acknowledgement is reconciled as existing work.
///
/// # Errors
///
/// Returns [`SubmitError`] when authority validation, claim, storage, hook,
/// admission, or launch fails.
#[allow(clippy::too_many_lines)]
pub async fn submit_prepared_with_run_authority_and_hook<F, Fut>(
    client: &JobClient<'_>,
    prepared: &PreparedSubmission,
    options: &SubmitOptions,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
    observer: &dyn DrainObserver,
    before_launch: F,
) -> Result<SubmittedCoordinated, SubmitError>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<(), SubmitError>>,
{
    let run_id = submission_run_id(prepared, options)?;
    let mut run_options = options.clone();
    run_options.run_id = Some(run_id.clone());
    let effective_environment = crate::env::CapturedEnvironment::capture(&options.env_passthrough);
    let fingerprint = effective_submission_fingerprint(
        prepared.manifest(),
        options,
        prepared.kind(),
        &effective_environment,
    )?;
    // Validate the configured physical authority root before taking the
    // idempotency claim. The token claim is the first durable mutation.
    client
        .measure_run_authority_pin(Some(authority), inventory)
        .await?;
    let raw_token = options
        .token
        .as_deref()
        .filter(|token| !token.is_empty())
        .map_or_else(
            || format!("spacedeck-internal-run-{}", run_id.as_str()),
            str::to_owned,
        );
    let preflight_identity = authority
        .token(&raw_token)
        .map_err(|error| SubmitError::Client(JobClientError::Authority(error)))?;
    let preflight_owner = crate::token::TokenOwner::new(run_id.as_str(), Some(&fingerprint))
        .map_err(|error| SubmitError::Client(JobClientError::Authority(error)))?;
    if let Some(record) = client
        .read_submission_record_with_identity(
            authority,
            inventory,
            &preflight_identity,
            &preflight_owner,
        )
        .await?
    {
        record.validate_coordinated().map_err(|error| {
            SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                host: authority.locator.clone(),
                message: error.to_string(),
            })
        })?;
    }
    let authority_owner = match client
        .claim_token_with_authority(
            authority,
            inventory,
            &raw_token,
            run_id.as_str(),
            &fingerprint,
        )
        .await?
    {
        crate::token::AuthorityClaim::Won(owner)
        | crate::token::AuthorityClaim::Existing(owner) => owner,
        crate::token::AuthorityClaim::Pending | crate::token::AuthorityClaim::Absent => {
            return Err(SubmitError::TokenPending { token: raw_token });
        }
        crate::token::AuthorityClaim::Conflict { existing, .. } => {
            return Err(SubmitError::TokenConflict {
                token: raw_token,
                owner: owner_display(&existing)?,
            });
        }
    };
    let created_at_ms =
        authority_owner
            .created_at_ms
            .ok_or_else(|| SubmitError::TokenExecutionUnknown {
                token: raw_token.clone(),
                owner: run_id.as_str().to_owned(),
                detail: "the authority token claim has no creation timestamp".to_owned(),
            })?;
    let (proposed, identity) = initial_run_record(
        client,
        prepared,
        options,
        authority,
        inventory,
        InitialRunIdentity {
            run_id: run_id.clone(),
            fingerprint: &fingerprint,
            created_at_ms,
        },
    )
    .await?;

    // Inspect the durable submission record before creating the new run
    // sidecar. A recognized v3 record is valid for inspection only and must
    // stop this retry before it writes coordinated authority state.
    validate_existing_coordinated_submission_record(
        client, &proposed, &identity, authority, inventory,
    )
    .await?;

    let mut run = match client
        .read_run_with_authority(Some(authority), inventory, &proposed.manifest_id, &run_id)
        .await
    {
        Ok(existing) => {
            validate_coordinated_retry(
                &existing.record,
                &proposed,
                &existing.snapshot,
                prepared.text().as_bytes(),
                options,
            )?;
            existing.record
        }
        Err(JobClientError::RunNotFound { .. }) => {
            match client
                .create_run_with_authority(
                    Some(authority),
                    inventory,
                    &proposed,
                    prepared.text().as_bytes(),
                )
                .await
            {
                Ok(()) => proposed,
                Err(create_error) => {
                    let raced = client
                        .read_run_with_authority(
                            Some(authority),
                            inventory,
                            &proposed.manifest_id,
                            &run_id,
                        )
                        .await
                        .map_err(|_| SubmitError::Client(create_error))?;
                    validate_coordinated_retry(
                        &raced.record,
                        &proposed,
                        &raced.snapshot,
                        prepared.text().as_bytes(),
                        options,
                    )?;
                    raced.record
                }
            }
        }
        Err(error) => return Err(SubmitError::Client(error)),
    };

    let (mut submission, owner) =
        load_or_create_run_submission_record(client, &run, &identity, authority, inventory).await?;

    match submission.progress.hook {
        crate::token::SubmissionHookPhase::Pending => {
            let expected = submission.clone();
            submission.mark_hook_running().map_err(|error| {
                SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                    host: authority.locator.clone(),
                    message: error.to_string(),
                })
            })?;
            store_run_submission_progress(
                client,
                authority,
                inventory,
                &identity,
                &owner,
                &expected,
                &submission,
            )
            .await?;
            before_launch().await?;
            let expected = submission.clone();
            submission.mark_hook_completed().map_err(|error| {
                SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                    host: authority.locator.clone(),
                    message: error.to_string(),
                })
            })?;
            store_run_submission_progress(
                client,
                authority,
                inventory,
                &identity,
                &owner,
                &expected,
                &submission,
            )
            .await?;
        }
        crate::token::SubmissionHookPhase::Running => {
            return Err(SubmitError::RunProgressUnknown {
                run_id,
                detail: "the durable pre-launch hook started but completion is unknown".to_owned(),
            });
        }
        crate::token::SubmissionHookPhase::Completed => {}
    }

    reconcile_submission_progress_from_run(
        client,
        authority,
        inventory,
        &mut run,
        &mut submission,
        &identity,
        &owner,
    )
    .await?;

    let prune_hosts = prepared.hosts().to_vec();
    let mut outcome = if submission.is_completed() {
        SubmittedSubmission::AlreadyDone {
            owner: owner_display(&owner)?,
        }
    } else {
        match prepared {
            PreparedSubmission::Matrix(matrix) => {
                if matrix.max_parallel > run.options.max_parallel {
                    return Err(SubmitError::RunCapIncrease {
                        run_id,
                        persisted: run.options.max_parallel,
                        requested: matrix.max_parallel,
                    });
                }
                let resolve = |expression: &str| -> Result<Vec<Host>, String> {
                    if expression == matrix.expression {
                        return Ok(matrix.hosts.clone());
                    }
                    let names = matrix.host_sets.get(expression).ok_or_else(|| {
                        format!("host expression {expression:?} was not in the prepared selection")
                    })?;
                    Ok(inventory
                        .iter()
                        .filter(|host| names.contains(&host.name))
                        .cloned()
                        .collect())
                };
                let selected = find_coordinated_resumption(
                    client,
                    authority,
                    inventory,
                    &run.manifest_id,
                    Some(&run_id),
                    Some(matrix.max_parallel),
                    &matrix.limits,
                    &resolve,
                    options.concurrency,
                    Some(&matrix.expression),
                )
                .await
                .map_err(|error| {
                    SubmitError::Client(JobClientError::RunSidecarProtocol {
                        host: authority.locator.clone(),
                        message: error.to_string(),
                    })
                })?;
                run = selected.record;
                let resumption = selected.inner;
                let earlier = resumption_prior_jobs(&resumption, Some(&run));
                let (remaining, excluded_reserved_pins) = exclude_reserved_pins_outside_selection(
                    &resumption.remaining,
                    &resumption.host_sets,
                    &resumption.existing,
                    &run,
                );
                let prepared_matrix = Prepared {
                    manifest: resumption.manifest.clone(),
                    planned: remaining,
                    hosts: resumption.hosts.clone(),
                    host_sets: resumption.host_sets.clone(),
                    expression: resumption.manifest.manifest.on.clone(),
                    max_parallel: resumption.max_parallel,
                    text: String::from_utf8_lossy(prepared.text().as_bytes()).into_owned(),
                    limits: matrix.limits.clone(),
                };
                let created_at_ms = run.created_at_ms;
                let mut admission = RunMatrixAdmission {
                    client,
                    authority,
                    inventory,
                    record: &mut run,
                    submission: Some(&mut submission),
                    submission_identity: Some(&identity),
                    submission_owner: Some(&owner),
                    caller_cap: matrix.max_parallel,
                };
                reconcile_reserved_submission_progress(&mut admission, &resumption.existing)
                    .await
                    .map_err(SubmitError::Client)?;
                let mut report = drain_prepared_with_earlier(
                    client,
                    &prepared_matrix,
                    &run_options,
                    observer,
                    run_id.as_str(),
                    Some(created_at_ms),
                    &effective_environment,
                    Some(&mut admission),
                    earlier,
                    &resumption.observation_hosts,
                    true,
                )
                .await?;
                report.unplaced.extend(excluded_reserved_pins);
                SubmittedSubmission::Matrix(Box::new(SubmitReport {
                    report,
                    prune_failed: Vec::new(),
                    stored_on: Some(authority.locator.clone()),
                }))
            }
            PreparedSubmission::Gang(gang) => {
                if gang.max_parallel > run.options.max_parallel {
                    return Err(SubmitError::RunCapIncrease {
                        run_id,
                        persisted: run.options.max_parallel,
                        requested: gang.max_parallel,
                    });
                }
                let original_hosts = selected_run_candidates(client, inventory, &run, None).await?;
                let selected_names: std::collections::BTreeSet<&str> =
                    gang.hosts.iter().map(|host| host.name.as_str()).collect();
                let submission_hosts: Vec<Host> = original_hosts
                    .into_iter()
                    .filter(|host| selected_names.contains(host.name.as_str()))
                    .collect();
                let admission = if let Some(token_admission) = submission.admission.as_ref() {
                    validate_gang_admission_selection(&submission, gang)?;
                    gang_from_token_admission(token_admission).map_err(|detail| {
                        SubmitError::RunProgressUnknown {
                            run_id: run_id.clone(),
                            detail,
                        }
                    })?
                } else {
                    let candidates: Vec<(Host, u32)> = read_capacity(client, &submission_hosts)
                        .await
                        .into_iter()
                        .map(|candidate| (candidate.host.clone(), candidate.free))
                        .collect();
                    let constrained = |expression: &str, host: &Host| {
                        gang.host_sets
                            .get(expression)
                            .is_some_and(|names| names.contains(&host.name))
                    };
                    let mut limits = gang.limits.clone();
                    if let Some(max_tenants) = options.max_tenants {
                        limits.max_tenants = limits.max_tenants.min(max_tenants);
                    }
                    let admission = gang
                        .plan
                        .admit_with_limits(
                            &candidates,
                            &constrained,
                            &limits,
                            Some(gang.max_parallel.min(run.options.max_parallel)),
                        )
                        .map_err(|error| SubmitError::GangAdmission(error.to_string()))?;
                    let token_admission = token_admission_from_gang(&admission)?;
                    let expected = submission.clone();
                    submission
                        .mark_launch_ready(token_admission)
                        .map_err(|error| {
                            SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                                host: authority.locator.clone(),
                                message: error.to_string(),
                            })
                        })?;
                    store_run_submission_progress(
                        client,
                        authority,
                        inventory,
                        &identity,
                        &owner,
                        &expected,
                        &submission,
                    )
                    .await?;
                    admission
                };
                if admission.assignments.is_empty()
                    || admission.assignments.len() > gang.max_parallel.min(run.options.max_parallel)
                {
                    return Err(SubmitError::GangAdmission(format!(
                        "gang has {} ranks but the coordinated run cap is {}",
                        admission.assignments.len(),
                        gang.max_parallel.min(run.options.max_parallel)
                    )));
                }
                preflight_partial_gang_retry(
                    client,
                    &submission_hosts,
                    &run,
                    &submission,
                    &admission,
                    &gang.manifest.manifest.name,
                    &run_id,
                )
                .await?;
                if run.permits.iter().any(|permit| {
                    permit.state == crate::run::RunPermitState::Released
                        && admission.assignments.iter().any(|assignment| {
                            permit.member_id == format!("gang-rank:{}", assignment.rank)
                        })
                }) {
                    return Err(SubmitError::RunProgressUnknown {
                    run_id,
                    detail: "a gang rank has a released run permit; refusing to relaunch a retained tombstone".to_owned(),
                });
                }
                let caller_cap = gang.max_parallel.min(run.options.max_parallel);
                let created_at_ms = run.created_at_ms;
                let mut run_admission = RunMatrixAdmission {
                    client,
                    authority,
                    inventory,
                    record: &mut run,
                    submission: None,
                    submission_identity: None,
                    submission_owner: None,
                    caller_cap,
                };
                let mut reservations = Vec::with_capacity(admission.assignments.len());
                for assignment in &admission.assignments {
                    let member_id = format!("gang-rank:{}", assignment.rank);
                    let job_id =
                        crate::token::stable_job_id(run_id.as_str(), &member_id, created_at_ms);
                    reservations.push((member_id, job_id.to_string(), assignment.host.clone()));
                }
                if !run_admission.reserve_gang(&reservations).await? {
                    return Err(SubmitError::GangReservationRefused);
                }
                let launch_options = crate::jobs::GangLaunchOptions {
                    log_cap_bytes: gang
                        .manifest
                        .manifest
                        .log_cap_bytes
                        .unwrap_or(crate::launch::DEFAULT_LOG_CAP_BYTES),
                    allow_degraded: options.allow_degraded,
                    env_passthrough: options.env_passthrough.clone(),
                    max_tenants: options.max_tenants,
                    run_id: Some(run_id.clone()),
                };
                let expected_submission = submission.clone();
                let mut acknowledgement_sink = RunGangAcknowledgementSink {
                    run_admission: &mut run_admission,
                    client,
                    authority,
                    inventory,
                    identity: &identity,
                    owner: &owner,
                    submission: &mut submission,
                    expected_submission,
                    observer,
                    admission: &admission,
                    run_id: &run_id,
                };
                let launch_request = crate::jobs::GangLaunchRequest {
                    hosts: &submission_hosts,
                    plan: &gang.plan,
                    admission: &admission,
                    gang_id: &gang.manifest.manifest.name,
                    submission_id: run_id.as_str(),
                    created_at_ms,
                    options: &launch_options,
                    effective_environment: &effective_environment,
                };
                let launched = client
                    .launch_gang_request(&launch_request, &mut acknowledgement_sink)
                    .await?;
                SubmittedSubmission::Gang(Box::new(GangSubmitReport {
                    admission,
                    launched: launched
                        .into_iter()
                        .map(|(rank, host, id, _origin)| (rank, host, id))
                        .collect(),
                    prune_failed: Vec::new(),
                    stored_on: Some(authority.locator.clone()),
                }))
            }
        }
    };
    let prune_failed = prune_finished_jobs_with_run_authority(
        client,
        &prune_hosts,
        options.retention_days,
        options.concurrency,
        authority,
        inventory,
    )
    .await;
    match &mut outcome {
        SubmittedSubmission::Matrix(report) => report.prune_failed = prune_failed,
        SubmittedSubmission::Gang(report) => report.prune_failed = prune_failed,
        SubmittedSubmission::AlreadyDone { .. } => {}
    }
    Ok(SubmittedCoordinated { run_id, outcome })
}

fn validate_coordinated_retry(
    actual: &crate::run::RunRecord,
    proposed: &crate::run::RunRecord,
    actual_snapshot: &[u8],
    proposed_snapshot: &[u8],
    options: &SubmitOptions,
) -> Result<(), SubmitError> {
    let requested_cap = proposed.options.max_parallel;
    if requested_cap > actual.options.max_parallel {
        return Err(SubmitError::RunCapIncrease {
            run_id: actual.run_id.clone(),
            persisted: actual.options.max_parallel,
            requested: requested_cap,
        });
    }
    let mut actual_options = actual.options.clone();
    let proposed_options = proposed.options.clone();
    actual_options.max_parallel = proposed_options.max_parallel;
    if actual.run_id != proposed.run_id
        || actual.manifest_id != proposed.manifest_id
        || actual.kind != proposed.kind
        || actual.fingerprint != proposed.fingerprint
        || actual_options != proposed_options
        || actual.snapshot_digest != crate::jobs::run::run_snapshot_digest(actual_snapshot)
        || actual.snapshot_digest != crate::jobs::run::run_snapshot_digest(proposed_snapshot)
        || actual.authority != proposed.authority
        || proposed.candidates.iter().any(|candidate| {
            !actual
                .candidates
                .iter()
                .any(|original| original == candidate)
        })
        || !coordinated_members_match(&actual.members, &proposed.members)
        || actual.token_identity != proposed.token_identity
    {
        return Err(SubmitError::Client(JobClientError::RunSidecarProtocol {
            host: actual.authority.locator.clone(),
            message: "retry differs from the immutable coordinated run identity".to_owned(),
        }));
    }
    if options
        .run_id
        .as_ref()
        .is_some_and(|selected| selected != &actual.run_id)
    {
        return Err(SubmitError::RunIdNotSelectable);
    }
    Ok(())
}

/// Compares immutable member facts while allowing a target to be pinned after
/// the initial coordinated record was created. `RunRecord` validates that any
/// resolved host is an original candidate and agrees with its permit.
fn coordinated_members_match(
    actual: &[crate::token::SubmissionMember],
    proposed: &[crate::token::SubmissionMember],
) -> bool {
    actual.len() == proposed.len()
        && actual.iter().zip(proposed).all(|(actual, proposed)| {
            actual.id == proposed.id
                && actual.ordinal == proposed.ordinal
                && actual.local_rank == proposed.local_rank
                && actual.slots == proposed.slots
                && proposed
                    .host
                    .as_ref()
                    .is_none_or(|host| actual.host.as_ref() == Some(host))
        })
}

/// Legacy prepared-manifest drain retained as a fail-closed compatibility API.
///
/// Use the coordinated submit or resume entrypoints to place manifest work.
///
/// # Errors
///
/// Always returns [`JobClientError::RunAuthorityRequired`].
#[expect(
    clippy::unused_async,
    reason = "preserve the public async signature while fencing legacy manifest placement"
)]
pub async fn drain_prepared(
    client: &JobClient<'_>,
    prepared: &Prepared,
    options: &SubmitOptions,
    observer: &dyn DrainObserver,
) -> Result<DrainReport, JobClientError> {
    let _ = (client, prepared, options, observer);
    Err(JobClientError::RunAuthorityRequired)
}

/// Legacy prepared-manifest drain retained as a fail-closed compatibility API.
///
/// Coordinated submission captures and carries the environment snapshot
/// through its authority-backed placement path.
///
/// # Errors
///
/// Always returns [`JobClientError::RunAuthorityRequired`].
#[expect(
    clippy::unused_async,
    reason = "preserve the public async signature while fencing legacy manifest placement"
)]
pub async fn drain_prepared_with_environment(
    client: &JobClient<'_>,
    prepared: &Prepared,
    options: &SubmitOptions,
    observer: &dyn DrainObserver,
    effective_environment: &crate::env::CapturedEnvironment,
) -> Result<DrainReport, JobClientError> {
    let _ = (client, prepared, options, observer, effective_environment);
    Err(JobClientError::RunAuthorityRequired)
}

/// Legacy prepared-manifest drain retained as a fail-closed compatibility API.
///
/// Coordinated placement binds stable job identity to the durable run and
/// carries the captured environment through its placement path.
///
/// # Errors
///
/// Always returns [`JobClientError::RunAuthorityRequired`].
#[expect(
    clippy::unused_async,
    reason = "preserve the public async signature while fencing legacy manifest placement"
)]
pub async fn drain_prepared_with_submission_id_and_environment(
    client: &JobClient<'_>,
    prepared: &Prepared,
    options: &SubmitOptions,
    observer: &dyn DrainObserver,
    submission_id: &str,
    created_at_ms: Option<u64>,
    effective_environment: &crate::env::CapturedEnvironment,
) -> Result<DrainReport, JobClientError> {
    let _ = (
        client,
        prepared,
        options,
        observer,
        submission_id,
        created_at_ms,
        effective_environment,
    );
    Err(JobClientError::RunAuthorityRequired)
}

#[allow(
    clippy::too_many_arguments,
    reason = "the recovery drain keeps its earlier observations and admission fence explicit"
)]
async fn drain_prepared_with_earlier(
    client: &JobClient<'_>,
    prepared: &Prepared,
    options: &SubmitOptions,
    observer: &dyn DrainObserver,
    submission_id: &str,
    created_at_ms: Option<u64>,
    effective_environment: &crate::env::CapturedEnvironment,
    admission: Option<&mut dyn MatrixAdmission>,
    earlier: Vec<EarlierJob>,
    observation_hosts: &[Host],
    report_earlier: bool,
) -> Result<DrainReport, JobClientError> {
    Box::pin(drain_with_clock_and_submission_id(
        client,
        &prepared.hosts,
        &prepared.manifest,
        &prepared.planned,
        &drain_options(prepared, options),
        observer,
        Some(submission_id),
        created_at_ms,
        effective_environment,
        admission,
        earlier,
        observation_hosts,
        report_earlier,
        &std::time::Instant::now,
    ))
    .await
}

/// Legacy manifest-submit entrypoint retained as a fail-closed compatibility API.
///
/// Use [`submit_manifest_with_authority`] or
/// [`submit_prepared_with_run_authority`] to place coordinated manifest work.
///
/// # Errors
///
/// Always returns [`SubmitError::RunCoordinationRequired`].
pub async fn submit_manifest(
    client: &JobClient<'_>,
    prepared: &Prepared,
    options: &SubmitOptions,
    observer: &dyn DrainObserver,
) -> Result<Submitted, SubmitError> {
    let claimed = claim_store_and_prune(client, prepared, options).await?;
    if let Some(owner) = claimed.already_done {
        return Ok(Submitted::AlreadyDone { owner });
    }
    let submission_id = claimed.submission_id.as_deref().ok_or_else(|| {
        SubmitError::Fingerprint("submission identity was not captured".to_owned())
    })?;
    let report = drain_prepared_with_submission_id_and_environment(
        client,
        prepared,
        options,
        observer,
        submission_id,
        None,
        &claimed.effective_environment,
    )
    .await?;
    Ok(Submitted::Placed(Box::new(SubmitReport {
        report,
        prune_failed: claimed.prune_failed,
        stored_on: claimed.stored_on,
    })))
}

/// The drain options a prepared manifest and a deployment's policy imply.
fn drain_options(prepared: &Prepared, options: &SubmitOptions) -> DrainOptions {
    DrainOptions {
        max_parallel: prepared.max_parallel,
        allow_degraded: options.allow_degraded,
        log_cap_bytes: prepared
            .manifest
            .manifest
            .log_cap_bytes
            .unwrap_or(crate::launch::DEFAULT_LOG_CAP_BYTES),
        poll_interval: ACTIVE_POLL_INTERVAL,
        max_placements: if options.drain_to_completion {
            None
        } else {
            Some(prepared.max_parallel)
        },
        wait_for_completion: options.drain_to_completion,
        env_passthrough: options.env_passthrough.clone(),
        max_tenants: options.max_tenants,
        sampler: options.sampler.clone(),
        wall_clock: None,
        host_sets: prepared.host_sets.clone(),
        capacity_refresh_interval: EXTERNAL_CAPACITY_REFRESH_INTERVAL,
        run_id: options.run_id.clone(),
    }
}

/// Computes the immutable identity bound to an idempotency token.
///
/// The manifest fingerprint alone is insufficient: changing the effective
/// degraded-job policy, tenant cap, or passthrough names changes what reaches a
/// target. The passthrough digest includes each requested name's presence and
/// value, while the raw values remain in the private launch channel and never
/// enter owner metadata.
fn effective_submission_fingerprint(
    manifest: &Manifest,
    options: &SubmitOptions,
    kind: crate::manifest::ManifestKind,
    effective_environment: &crate::env::CapturedEnvironment,
) -> Result<String, SubmitError> {
    let manifest_fingerprint = manifest
        .effective_fingerprint()
        .map_err(|error| SubmitError::Fingerprint(error.to_string()))?;
    let kind = kind.to_string();
    let allow_degraded = options.allow_degraded.to_string();
    let drain_to_completion = options.drain_to_completion.to_string();
    let retention_days = options.retention_days.to_string();
    let concurrency = options.concurrency.to_string();
    let max_tenants = options
        .max_tenants
        .map_or_else(|| "none".to_owned(), |value| value.to_string());
    let env_passthrough = effective_environment.fingerprint();
    Ok(crate::token::fingerprint_fields(&[
        ("manifest", manifest_fingerprint.as_bytes()),
        ("kind", kind.as_bytes()),
        ("allow_degraded", allow_degraded.as_bytes()),
        ("drain_to_completion", drain_to_completion.as_bytes()),
        ("retention_days", retention_days.as_bytes()),
        ("concurrency", concurrency.as_bytes()),
        ("max_tenants", max_tenants.as_bytes()),
        ("env_passthrough", env_passthrough.as_bytes()),
    ]))
}

fn owner_display(owner: &crate::token::TokenOwner) -> Result<String, SubmitError> {
    owner
        .decode_owner()
        .map_err(|error| SubmitError::Client(JobClientError::Authority(error)))
}

/// Builds the identity that is persisted in an authority owner record and
/// reused by every retry of the same effective submission.
fn submission_identity(
    manifest_id: &str,
    kind: crate::manifest::ManifestKind,
    token: &str,
    fingerprint: &str,
) -> String {
    crate::token::stable_submission_id(manifest_id, &kind.to_string(), token, fingerprint)
}

/// The non-secret scheduler choices retained by a durable submission record.
fn submission_record_options(
    max_parallel: usize,
    manifest: &Manifest,
    options: &SubmitOptions,
) -> crate::token::SubmissionOptions {
    crate::token::SubmissionOptions {
        allow_degraded: options.allow_degraded,
        drain_to_completion: options.drain_to_completion,
        max_parallel,
        max_tenants: options.max_tenants,
        retention_days: options.retention_days,
        log_cap_bytes: manifest
            .manifest
            .log_cap_bytes
            .unwrap_or(crate::launch::DEFAULT_LOG_CAP_BYTES),
        env_passthrough: options.env_passthrough.clone(),
    }
}

fn matrix_submission_members(
    planned: &[PlannedJob],
) -> Result<Vec<crate::token::SubmissionMember>, SubmitError> {
    planned
        .iter()
        .map(|job| {
            let ordinal = u32::try_from(job.index).map_err(|_| {
                SubmitError::Fingerprint("matrix member index exceeds u32".to_owned())
            })?;
            Ok(crate::token::SubmissionMember::new(
                format!("matrix:{}", job.index),
                ordinal,
            ))
        })
        .collect()
}

fn gang_submission_members(plan: &crate::gang::GangPlan) -> Vec<crate::token::SubmissionMember> {
    plan.ranks
        .iter()
        .map(|rank| {
            crate::token::SubmissionMember::new(format!("gang-rank:{}", rank.rank), rank.rank)
        })
        .collect()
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

async fn initial_run_record(
    client: &JobClient<'_>,
    prepared: &PreparedSubmission,
    options: &SubmitOptions,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
    identity: InitialRunIdentity<'_>,
) -> Result<(crate::run::RunRecord, crate::token::TokenIdentity), SubmitError> {
    let manifest = prepared.manifest();
    let candidate_identities = capture_submission_host_identities(client, prepared.hosts()).await?;
    let pin = client
        .measure_run_authority_pin(Some(authority), inventory)
        .await?;
    let token = options.token.as_deref().filter(|token| !token.is_empty());
    let private_token = token.map_or_else(
        || format!("spacedeck-internal-run-{}", identity.run_id.as_str()),
        str::to_owned,
    );
    let token_identity = authority
        .token(&private_token)
        .map_err(|error| SubmitError::Client(JobClientError::Authority(error)))?;
    let members = match prepared {
        PreparedSubmission::Matrix(matrix) => matrix_submission_members(&matrix.planned)?,
        PreparedSubmission::Gang(gang) => gang_submission_members(&gang.plan),
    };
    let record = crate::run::RunRecord::new(
        identity.run_id,
        manifest.manifest.name.clone(),
        prepared.kind(),
        identity.fingerprint,
        identity.created_at_ms,
        submission_record_options(prepared.max_parallel(), manifest, options),
        crate::jobs::run::run_snapshot_digest(prepared.text().as_bytes()),
        pin,
        candidate_identities,
        members,
        Some(token_identity.clone()),
    )
    .map_err(|error| {
        SubmitError::Client(JobClientError::RunSidecarProtocol {
            host: authority.locator.clone(),
            message: error.to_string(),
        })
    })?;
    Ok((record, token_identity))
}

async fn load_or_create_run_submission_record(
    client: &JobClient<'_>,
    run: &crate::run::RunRecord,
    identity: &crate::token::TokenIdentity,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
) -> Result<(crate::token::SubmissionRecord, crate::token::TokenOwner), SubmitError> {
    let owner = crate::token::TokenOwner::new_at(
        run.run_id.as_str(),
        Some(&run.fingerprint),
        Some(run.created_at_ms),
    )
    .map_err(|error| SubmitError::Client(JobClientError::Authority(error)))?;
    if let Some(record) = client
        .read_submission_record_with_identity(authority, inventory, identity, &owner)
        .await?
    {
        record.validate_coordinated().map_err(|error| {
            JobClientError::SubmissionRecordProtocol {
                host: authority.locator.clone(),
                message: error.to_string(),
            }
        })?;
        validate_submission_record(&SubmissionRecordValidation {
            record: &record,
            submission_id: run.run_id.as_str(),
            manifest_id: &run.manifest_id,
            kind: run.kind,
            fingerprint: &run.fingerprint,
            options: &run.options,
            members: &run.members,
            owner: &owner,
        })?;
        return Ok((record, owner));
    }
    let record = crate::token::SubmissionRecord::new_with_candidates_and_identities(
        run.run_id.as_str(),
        run.manifest_id.clone(),
        run.kind,
        run.fingerprint.clone(),
        run.created_at_ms,
        run.options.clone(),
        run.candidates
            .iter()
            .map(|candidate| candidate.name.clone())
            .collect(),
        run.candidates.clone(),
        run.members.clone(),
    )
    .map_err(|error| {
        SubmitError::Client(JobClientError::SubmissionRecordProtocol {
            host: authority.locator.clone(),
            message: error.to_string(),
        })
    })?;
    match client
        .store_submission_record_with_identity(authority, inventory, identity, &owner, &record)
        .await
    {
        Ok(()) => Ok((record, owner)),
        Err(JobClientError::SubmissionRecordConflict { .. }) => {
            let Some(existing) = client
                .read_submission_record_with_identity(authority, inventory, identity, &owner)
                .await?
            else {
                return Err(SubmitError::Client(
                    JobClientError::SubmissionRecordProtocol {
                        host: authority.locator.clone(),
                        message: "submission record raced creation but could not be reread"
                            .to_owned(),
                    },
                ));
            };
            existing.validate_coordinated().map_err(|error| {
                JobClientError::SubmissionRecordProtocol {
                    host: authority.locator.clone(),
                    message: error.to_string(),
                }
            })?;
            validate_submission_record(&SubmissionRecordValidation {
                record: &existing,
                submission_id: run.run_id.as_str(),
                manifest_id: &run.manifest_id,
                kind: run.kind,
                fingerprint: &run.fingerprint,
                options: &run.options,
                members: &run.members,
                owner: &owner,
            })?;
            Ok((existing, owner))
        }
        Err(error) => Err(SubmitError::Client(error)),
    }
}

async fn validate_existing_coordinated_submission_record(
    client: &JobClient<'_>,
    run: &crate::run::RunRecord,
    identity: &crate::token::TokenIdentity,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
) -> Result<(), SubmitError> {
    let owner = crate::token::TokenOwner::new_at(
        run.run_id.as_str(),
        Some(&run.fingerprint),
        Some(run.created_at_ms),
    )
    .map_err(|error| SubmitError::Client(JobClientError::Authority(error)))?;
    let Some(record) = client
        .read_submission_record_with_identity(authority, inventory, identity, &owner)
        .await?
    else {
        return Ok(());
    };
    record.validate_coordinated().map_err(|error| {
        SubmitError::Client(JobClientError::SubmissionRecordProtocol {
            host: authority.locator.clone(),
            message: error.to_string(),
        })
    })?;
    if run.options.max_parallel > record.options.max_parallel {
        return Err(SubmitError::RunCapIncrease {
            run_id: run.run_id.clone(),
            persisted: record.options.max_parallel,
            requested: run.options.max_parallel,
        });
    }
    let mut expected_options = run.options.clone();
    // A lower retry cap is a per-call admission ceiling. The immutable
    // SubmissionRecord retains the original cap and is checked against the
    // actual run sidecar again after selection.
    expected_options.max_parallel = record.options.max_parallel;
    validate_submission_record(&SubmissionRecordValidation {
        record: &record,
        submission_id: run.run_id.as_str(),
        manifest_id: &run.manifest_id,
        kind: run.kind,
        fingerprint: &run.fingerprint,
        options: &expected_options,
        members: &run.members,
        owner: &owner,
    })
}

async fn store_run_submission_progress(
    client: &JobClient<'_>,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
    identity: &crate::token::TokenIdentity,
    owner: &crate::token::TokenOwner,
    expected: &crate::token::SubmissionRecord,
    next: &crate::token::SubmissionRecord,
) -> Result<(), SubmitError> {
    client
        .store_submission_record_cas_with_identity(
            authority, inventory, identity, owner, expected, next,
        )
        .await?;
    Ok(())
}

/// Captures the target identity behind every candidate before an authority
/// record is claimed, and freshly validates that identity on retries.
async fn capture_submission_host_identities(
    client: &JobClient<'_>,
    hosts: &[Host],
) -> Result<Vec<crate::token::SubmissionCandidateHost>, SubmitError> {
    let mut identities = Vec::with_capacity(hosts.len());
    for host in hosts {
        let local_identity = submission_local_identity(client, host)?;
        // A candidate alias can be retargeted without changing its inventory
        // name. Do not trust a cached probe at this identity boundary.
        client.forget(&host.name).await;
        let context = client.context(host).await.map_err(SubmitError::Client)?;
        let machine_id = context
            .capabilities
            .machine_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| {
                SubmitError::Client(JobClientError::NoMachineId {
                    host: host.name.clone(),
                })
            })?;
        let identity = crate::token::SubmissionCandidateHost::new(
            host.name.clone(),
            host.addr.clone(),
            machine_id,
            context.state_root.path().to_owned(),
        )
        .map_err(|error| {
            SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                host: host.name.clone(),
                message: error.to_string(),
            })
        })?;
        let identity = if let Some(local_identity) = local_identity {
            identity
                .with_local_identity(local_identity)
                .map_err(|error| {
                    SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                        host: host.name.clone(),
                        message: error.to_string(),
                    })
                })?
        } else {
            identity
        };
        identities.push(identity);
    }
    Ok(identities)
}

/// Captures the local backend identity from the transport approval seam.
///
/// The local identity is deliberately not derived from the environment or
/// from an inventory value. A custom transport that does not identify itself
/// as the local backend therefore cannot authorize a local submission.
fn submission_local_identity(
    client: &JobClient<'_>,
    host: &Host,
) -> Result<Option<crate::inventory::LocalIdentity>, SubmitError> {
    let approval = client
        .transport()
        .approval_identity(host)
        .map_err(JobClientError::Transport)
        .map_err(SubmitError::Client)?;
    let backend = approval.get("backend").and_then(serde_json::Value::as_str);
    if !host.local {
        if backend == Some("local") {
            return Err(SubmitError::Client(
                JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "SSH inventory host resolved to the local transport backend"
                        .to_owned(),
                },
            ));
        }
        return Ok(None);
    }
    if backend != Some("local") {
        return Err(SubmitError::Client(
            JobClientError::SubmissionRecordProtocol {
                host: host.name.clone(),
                message: "local inventory host has no local transport approval identity".to_owned(),
            },
        ));
    }
    let uid = approval
        .get("uid")
        .and_then(serde_json::Value::as_u64)
        .and_then(|uid| u32::try_from(uid).ok())
        .ok_or_else(|| {
            SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                host: host.name.clone(),
                message: "local transport approval identity has no valid uid".to_owned(),
            })
        })?;
    let hostname = approval
        .get("hostname")
        .and_then(serde_json::Value::as_str)
        .filter(|hostname| !hostname.is_empty())
        .ok_or_else(|| {
            SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                host: host.name.clone(),
                message: "local transport approval identity has no hostname".to_owned(),
            })
        })?;
    Ok(Some(crate::inventory::LocalIdentity {
        uid,
        hostname: hostname.to_owned(),
    }))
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

fn validate_submission_record(
    validation: &SubmissionRecordValidation<'_>,
) -> Result<(), SubmitError> {
    validation.record.validate_coordinated().map_err(|error| {
        SubmitError::TokenExecutionUnknown {
            token: validation.submission_id.to_owned(),
            owner: owner_display(validation.owner).unwrap_or_else(|_| "<invalid owner>".to_owned()),
            detail: error.to_string(),
        }
    })?;
    let owner_text = owner_display(validation.owner)?;
    if owner_text != validation.submission_id
        || validation.record.submission_id != validation.submission_id
        || validation.record.manifest_id != validation.manifest_id
        || validation.record.kind != validation.kind
        || validation.record.fingerprint != validation.fingerprint
        || validation.record.options != *validation.options
        || !coordinated_members_match(validation.members, &validation.record.member_ids)
        || validation.record.created_at_ms != validation.owner.created_at_ms.unwrap_or_default()
    {
        return Err(SubmitError::TokenExecutionUnknown {
            token: validation.submission_id.to_owned(),
            owner: owner_text,
            detail: "the durable submission record does not match the retry".to_owned(),
        });
    }
    Ok(())
}

/// Compares the complete candidate snapshot before any durable manifest or
/// hook side effect. The optional local field preserves older SSH entries
/// because both sides carry `None`; a local candidate must carry a value.
#[cfg(test)]
fn submission_candidate_identities_match(
    stored: &[crate::token::SubmissionCandidateHost],
    current: &[crate::token::SubmissionCandidateHost],
) -> bool {
    stored == current
}

fn admission_fingerprint(admission: &crate::gang::Admission) -> String {
    let mut material = format!(
        "{}\0{}\0{}\0",
        admission.world_size, admission.coord_addr, admission.coord_port
    );
    for assignment in &admission.assignments {
        let _ = write!(
            material,
            "{}\0{}\0{}\0{}\0",
            assignment.rank, assignment.host, assignment.local_rank, assignment.slots
        );
    }
    for peer in &admission.peers {
        material.push_str(peer);
        material.push('\0');
    }
    crate::token::fingerprint(material.as_bytes())
}

fn token_admission_from_gang(
    admission: &crate::gang::Admission,
) -> Result<crate::token::SubmissionAdmission, SubmitError> {
    let mut hosts: Vec<String> = admission
        .assignments
        .iter()
        .map(|assignment| assignment.host.clone())
        .collect();
    hosts.sort();
    hosts.dedup();
    let mut members: Vec<crate::token::SubmissionMember> = admission
        .assignments
        .iter()
        .map(|assignment| {
            crate::token::SubmissionMember::on_host(
                format!("gang-rank:{}", assignment.rank),
                assignment.rank,
                assignment.host.clone(),
            )
            .with_admission_facts(assignment.local_rank, assignment.slots)
        })
        .collect();
    members.sort_by_key(|member| member.ordinal);
    let mut token_admission =
        crate::token::SubmissionAdmission::new(hosts, members, admission_fingerprint(admission))
            .map_err(|error| SubmitError::Fingerprint(error.to_string()))?;
    token_admission.world_size = admission.world_size;
    token_admission.coord_addr.clone_from(&admission.coord_addr);
    token_admission.coord_port = admission.coord_port;
    token_admission.peers.clone_from(&admission.peers);
    token_admission
        .validate()
        .map_err(|error| SubmitError::Fingerprint(error.to_string()))?;
    Ok(token_admission)
}

fn gang_from_token_admission(
    token_admission: &crate::token::SubmissionAdmission,
) -> Result<crate::gang::Admission, String> {
    if token_admission.peers.len() != token_admission.members.len()
        || token_admission.coord_addr.is_empty()
        || token_admission.coord_port == 0
    {
        return Err("the stored gang admission has incomplete rendezvous facts".to_owned());
    }
    let assignments = token_admission
        .members
        .iter()
        .map(|member| {
            let host = member
                .host
                .clone()
                .ok_or_else(|| "the stored gang admission has an unpinned member".to_owned())?;
            let rank = member
                .id
                .strip_prefix("gang-rank:")
                .ok_or_else(|| "the stored gang admission has an invalid rank id".to_owned())?
                .parse::<u32>()
                .map_err(|_| "the stored gang admission has an invalid rank id".to_owned())?;
            Ok(crate::gang::Assignment {
                rank,
                host,
                local_rank: member.local_rank,
                slots: member.slots,
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(crate::gang::Admission {
        world_size: token_admission.world_size,
        assignments,
        coord_addr: token_admission.coord_addr.clone(),
        coord_port: token_admission.coord_port,
        peers: token_admission.peers.clone(),
    })
}

/// Resolves the immutable candidate-host snapshot carried by a durable
/// submission record.
#[cfg(test)]
async fn submission_candidate_hosts(
    client: &JobClient<'_>,
    record: &crate::token::SubmissionRecord,
    inventory: &[Host],
) -> Result<Vec<Host>, SubmitError> {
    if record.candidate_hosts.is_empty() || record.candidate_host_identities.is_empty() {
        return Err(SubmitError::TokenExecutionUnknown {
            token: record.submission_id.clone(),
            owner: record.submission_id.clone(),
            detail: "durable submission record has no immutable candidate-host identity snapshot"
                .to_owned(),
        });
    }
    let hosts = record
        .candidate_hosts
        .iter()
        .map(|name| {
            inventory
                .iter()
                .find(|host| host.name == *name)
                .cloned()
                .ok_or_else(|| SubmitError::TokenExecutionUnknown {
                    token: record.submission_id.clone(),
                    owner: record.submission_id.clone(),
                    detail: format!(
                        "original candidate host {name:?} is absent from the current complete inventory"
                    ),
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let current_identities = capture_submission_host_identities(client, &hosts).await?;
    if !submission_candidate_identities_match(
        &record.candidate_host_identities,
        &current_identities,
    ) {
        return Err(SubmitError::TokenExecutionUnknown {
            token: record.submission_id.clone(),
            owner: record.submission_id.clone(),
            detail: "an original candidate alias now resolves to a different target identity"
                .to_owned(),
        });
    }
    Ok(hosts)
}

fn token_execution_unknown(
    record: &crate::token::SubmissionRecord,
    detail: impl Into<String>,
) -> SubmitError {
    SubmitError::TokenExecutionUnknown {
        token: record.submission_id.clone(),
        owner: record.submission_id.clone(),
        detail: detail.into(),
    }
}

/// Confirms that every acknowledged rank in a partial coordinated retry is
/// still attributable and live before another rank can be launched.
///
/// Acknowledgement is a target fact, not only a durable record. A rank whose
/// launch succeeded but whose permit CAS then failed (or whose client stopped
/// first) keeps only a Reserved permit, and the launch path would later
/// accept its deterministic id as an existing job without asking whether it
/// still runs. Such ranks are found by probing each Reserved rank's
/// deterministic id on its pinned target and are reconciled exactly like
/// recorded ones; an unreadable probe refuses the retry.
async fn preflight_partial_gang_retry(
    client: &JobClient<'_>,
    hosts: &[Host],
    run: &crate::run::RunRecord,
    submission: &crate::token::SubmissionRecord,
    admission: &crate::gang::Admission,
    gang_id: &str,
    run_id: &crate::run::RunId,
) -> Result<(), SubmitError> {
    let unknown = |detail: String| SubmitError::RunProgressUnknown {
        run_id: run_id.clone(),
        detail,
    };
    let recorded = recorded_gang_acknowledgements(run, submission, admission).map_err(unknown)?;
    // Every acknowledgement durably recorded is a fully recorded idempotent
    // retry; it launches no new peer and keeps its existing behavior.
    if recorded.len() == admission.assignments.len() {
        return Ok(());
    }
    let unrecorded =
        unrecorded_gang_acknowledgements(client, hosts, run, admission, run_id, &recorded)
            .await
            .map_err(unknown)?;
    let mut ranks = recorded;
    ranks.extend(unrecorded.iter().copied());
    // Nothing acknowledged is an initial launch. Otherwise at least one rank
    // is unrecorded, and the launch path would accept its existing job without
    // asking whether it still runs, so reconcile every acknowledged rank even
    // when they cover all assignments (for example a one-rank gang).
    if ranks.is_empty() {
        return Ok(());
    }
    let peers = pinned_gang_retry_peers(
        hosts,
        run,
        submission,
        admission,
        run_id,
        &ranks,
        &unrecorded,
    )
    .map_err(unknown)?;
    validate_gang_retry_metadata(client, run, run_id, gang_id, &peers)
        .await
        .map_err(unknown)?;
    validate_gang_retry_liveness(client, run_id, &peers)
        .await
        .map_err(unknown)
}

#[derive(Debug)]
struct AcknowledgedGangPeer<'a> {
    rank: u32,
    job_id: JobId,
    host: &'a Host,
}

/// Ranks whose acknowledgement is durably recorded: a Submitted permit or a
/// launched submission member.
fn recorded_gang_acknowledgements(
    run: &crate::run::RunRecord,
    submission: &crate::token::SubmissionRecord,
    admission: &crate::gang::Admission,
) -> Result<std::collections::BTreeSet<u32>, String> {
    let expected_world = u32::try_from(admission.assignments.len()).unwrap_or(u32::MAX);
    if admission.world_size != expected_world {
        return Err(format!(
            "gang admission world size {} does not match {} ranks",
            admission.world_size,
            admission.assignments.len()
        ));
    }
    if submission
        .admission
        .as_ref()
        .is_none_or(|saved| saved.world_size != admission.world_size)
    {
        return Err("saved gang world size does not match its immutable admission".to_owned());
    }
    let mut acknowledged = std::collections::BTreeSet::new();
    for permit in &run.permits {
        if permit.state == crate::run::RunPermitState::Submitted {
            let Some(rank) = permit
                .member_id
                .strip_prefix("gang-rank:")
                .and_then(|rank| rank.parse::<u32>().ok())
            else {
                return Err(format!(
                    "submitted permit has unknown gang member {:?}",
                    permit.member_id
                ));
            };
            acknowledged.insert(rank);
        }
    }
    for id in &submission.progress.launched_members {
        let Some(rank) = id
            .strip_prefix("gang-rank:")
            .and_then(|rank| rank.parse::<u32>().ok())
        else {
            return Err(format!("submission records unknown launched member {id:?}"));
        };
        acknowledged.insert(rank);
    }
    if let Some(rank) = acknowledged
        .iter()
        .find(|rank| !admission.assignments.iter().any(|item| item.rank == **rank))
    {
        return Err(format!("acknowledgement names unknown gang rank {rank}"));
    }
    Ok(acknowledged)
}

/// Ranks that hold only a Reserved permit although their deterministic job
/// exists on the pinned target. Absence means the rank never launched; an
/// indeterminate or failed probe cannot tell and therefore refuses.
async fn unrecorded_gang_acknowledgements(
    client: &JobClient<'_>,
    hosts: &[Host],
    run: &crate::run::RunRecord,
    admission: &crate::gang::Admission,
    run_id: &crate::run::RunId,
    recorded: &std::collections::BTreeSet<u32>,
) -> Result<std::collections::BTreeSet<u32>, String> {
    let mut unrecorded = std::collections::BTreeSet::new();
    for assignment in &admission.assignments {
        if recorded.contains(&assignment.rank) {
            continue;
        }
        let id = format!("gang-rank:{}", assignment.rank);
        let Some(permit) = run.permits.iter().find(|permit| permit.member_id == id) else {
            // Gang permits are reserved in one transaction before any launch,
            // so an unreserved rank cannot have reached its target.
            continue;
        };
        if permit.state != crate::run::RunPermitState::Reserved {
            continue;
        }
        let expected_job = crate::token::stable_job_id(run_id.as_str(), &id, run.created_at_ms);
        if permit.job_id != expected_job.to_string() || permit.host != assignment.host {
            return Err(format!(
                "reserved rank {} does not match its durable job and host pin",
                assignment.rank
            ));
        }
        let Some(host) = hosts.iter().find(|host| host.name == assignment.host) else {
            return Err(format!("pinned host {:?} is unavailable", assignment.host));
        };
        match client.deterministic_job_state(host, &expected_job).await {
            Ok(crate::jobs::ExistingJobState::Absent) => {}
            Ok(crate::jobs::ExistingJobState::Present) => {
                unrecorded.insert(assignment.rank);
            }
            Ok(crate::jobs::ExistingJobState::Indeterminate { reason }) => {
                return Err(format!(
                    "cannot establish whether reserved rank {} launched on {:?}: {reason}",
                    assignment.rank, host.name
                ));
            }
            Err(error) => {
                return Err(format!(
                    "cannot probe reserved rank {} on {:?}: {error}",
                    assignment.rank, host.name
                ));
            }
        }
    }
    Ok(unrecorded)
}

fn pinned_gang_retry_peers<'a>(
    hosts: &'a [Host],
    run: &crate::run::RunRecord,
    submission: &crate::token::SubmissionRecord,
    admission: &crate::gang::Admission,
    run_id: &crate::run::RunId,
    ranks: &std::collections::BTreeSet<u32>,
    unrecorded: &std::collections::BTreeSet<u32>,
) -> Result<Vec<AcknowledgedGangPeer<'a>>, String> {
    let mut peers = Vec::new();
    for rank in ranks {
        let Some(assignment) = admission.assignments.iter().find(|item| item.rank == *rank) else {
            return Err(format!("acknowledgement names unknown gang rank {rank}"));
        };
        let id = format!("gang-rank:{rank}");
        let expected_job = crate::token::stable_job_id(run_id.as_str(), &id, run.created_at_ms);
        let Some(permit) = run.permits.iter().find(|permit| permit.member_id == id) else {
            return Err(format!(
                "acknowledged rank {rank} has no retained run permit"
            ));
        };
        let expected_state = if unrecorded.contains(rank) {
            crate::run::RunPermitState::Reserved
        } else {
            crate::run::RunPermitState::Submitted
        };
        if permit.state != expected_state
            || permit.job_id != expected_job.to_string()
            || permit.host != assignment.host
        {
            return Err(format!(
                "acknowledged rank {rank} does not match its durable job and host pin"
            ));
        }
        let Some(member) = submission
            .admission
            .as_ref()
            .and_then(|saved| saved.members.iter().find(|item| item.id == id))
        else {
            return Err(format!(
                "acknowledged rank {rank} is absent from saved admission"
            ));
        };
        if member.host.as_deref() != Some(assignment.host.as_str()) {
            return Err(format!(
                "saved host pin for acknowledged rank {rank} changed"
            ));
        }
        let Some(host) = hosts.iter().find(|host| host.name == assignment.host) else {
            return Err(format!("pinned host {:?} is unavailable", assignment.host));
        };
        peers.push(AcknowledgedGangPeer {
            rank: *rank,
            job_id: expected_job,
            host,
        });
    }
    Ok(peers)
}

async fn validate_gang_retry_metadata(
    client: &JobClient<'_>,
    run: &crate::run::RunRecord,
    run_id: &crate::run::RunId,
    gang_id: &str,
    peers: &[AcknowledgedGangPeer<'_>],
) -> Result<(), String> {
    // One framed metadata batch per host, as the liveness check polls once per
    // host: a packed gang otherwise paid one exec per acknowledged rank.
    let mut by_host: BTreeMap<&str, (&Host, Vec<&AcknowledgedGangPeer<'_>>)> = BTreeMap::new();
    for peer in peers {
        by_host
            .entry(&peer.host.name)
            .or_insert_with(|| (peer.host, Vec::new()))
            .1
            .push(peer);
    }
    for (host_name, (host, expected)) in by_host {
        let ids: Vec<JobId> = expected.iter().map(|peer| peer.job_id.clone()).collect();
        // `check` sees each judged record in `ids` order, so the number seen
        // names the rank a read failure belongs to, and refusing a mismatch
        // ends the walk where the per-rank loop stopped.
        let mut seen = 0;
        let mut mismatch = None;
        let walked = client
            .check_meta_records(host, &ids, |id, meta| {
                let Some(peer) = expected.get(seen).copied() else {
                    return Ok(());
                };
                seen += 1;
                if !meta.is_supported_version()
                    || meta.job_id.as_str() != peer.job_id.as_str()
                    || meta.run_id.as_ref() != Some(run_id)
                    || meta.manifest_id.as_deref() != Some(run.manifest_id.as_str())
                    || meta.gang_id.as_deref() != Some(gang_id)
                    || meta.rank != Some(peer.rank)
                    || meta.host != peer.host.name
                {
                    mismatch = Some(peer.rank);
                    return Err(crate::jobs::JobClientError::CorruptMetadata {
                        id: id.to_string(),
                        host: host_name.to_owned(),
                        message: "does not match its saved run".to_owned(),
                    });
                }
                Ok(())
            })
            .await;
        if let Some(rank) = mismatch {
            return Err(format!(
                "acknowledged rank {rank} metadata does not match its saved run, member, rank, or host"
            ));
        }
        if let Err(error) = walked {
            let rank = expected
                .get(seen)
                .map_or_else(String::new, |peer| format!(" {}", peer.rank));
            return Err(format!(
                "cannot read acknowledged rank{rank} metadata on {host_name:?}: {error}"
            ));
        }
    }
    Ok(())
}

async fn validate_gang_retry_liveness(
    client: &JobClient<'_>,
    run_id: &crate::run::RunId,
    peers: &[AcknowledgedGangPeer<'_>],
) -> Result<(), String> {
    let mut by_host: BTreeMap<&str, (&Host, Vec<&AcknowledgedGangPeer<'_>>)> = BTreeMap::new();
    for peer in peers {
        by_host
            .entry(&peer.host.name)
            .or_insert_with(|| (peer.host, Vec::new()))
            .1
            .push(peer);
    }
    for (host_name, (host, expected)) in by_host {
        let extra: Vec<JobId> = expected.iter().map(|peer| peer.job_id.clone()).collect();
        let poll = client
            .poll_scoped(host, &extra, crate::launch::PollScope::Active)
            .await
            .map_err(|error| format!("cannot poll acknowledged peers on {host_name:?}: {error}"))?;
        for peer in expected {
            let matches: Vec<_> = poll
                .jobs
                .iter()
                .filter(|observation| observation.id.as_str() == peer.job_id.as_str())
                .collect();
            if matches.is_empty() {
                return Err(format!(
                    "acknowledged rank {} is missing from poll on {host_name:?}",
                    peer.rank
                ));
            }
            if matches.len() > 2
                || matches.iter().any(|observation| {
                    observation.run_id_error.is_some()
                        || observation.run_id.as_ref() != Some(run_id)
                        || observation.liveness_error.is_some()
                        || match &observation.status {
                            JobStatus::Running => !observation.group_alive,
                            JobStatus::Launching => !observation.supervisor_alive,
                            _ => true,
                        }
                })
            {
                return Err(format!(
                    "acknowledged rank {} on {host_name:?} is terminal, diagnostic, mismatched, or not affirmatively live",
                    peer.rank
                ));
            }
        }
    }
    Ok(())
}

/// Refuses a pending or partially admitted gang retry whose durable rank pin
/// falls outside the current explicit selection. A pending gang is admitted
/// only from the intersection of the current and immutable candidate sets.
fn validate_gang_admission_selection(
    record: &crate::token::SubmissionRecord,
    prepared: &PreparedGang,
) -> Result<(), SubmitError> {
    let Some(admission) = &record.admission else {
        return Ok(());
    };
    for member in &admission.members {
        let Some(host) = member.host.as_deref() else {
            return Err(token_execution_unknown(
                record,
                format!("gang member {:?} has no pinned host", member.id),
            ));
        };
        let Some(rank) = member
            .id
            .strip_prefix("gang-rank:")
            .and_then(|rank| rank.parse::<u32>().ok())
            .and_then(|rank| {
                prepared
                    .plan
                    .ranks
                    .iter()
                    .find(|candidate| candidate.rank == rank)
            })
        else {
            return Err(token_execution_unknown(
                record,
                format!(
                    "durable admission names unknown gang member {:?}",
                    member.id
                ),
            ));
        };
        let selected = prepared
            .hosts
            .iter()
            .any(|candidate| candidate.name == host)
            && rank.on.as_ref().is_none_or(|expression| {
                prepared
                    .host_sets
                    .get(expression)
                    .is_some_and(|names| names.contains(host))
            });
        if !selected {
            return Err(token_execution_unknown(
                record,
                format!(
                    "gang member {:?} is pinned to {host:?}, outside the current host selection",
                    member.id
                ),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
fn retry_submission_hosts(
    record: &crate::token::SubmissionRecord,
    original_hosts: Vec<Host>,
    current_hosts: &[Host],
    has_remaining: bool,
) -> Result<Vec<Host>, SubmitError> {
    let current_names: std::collections::BTreeSet<&str> = current_hosts
        .iter()
        .map(|host| host.name.as_str())
        .collect();
    let submission_hosts: Vec<Host> = original_hosts
        .into_iter()
        .filter(|host| current_names.contains(host.name.as_str()))
        .collect();
    if has_remaining && submission_hosts.is_empty() {
        return Err(token_execution_unknown(
            record,
            "the current candidate set has no host in common with the immutable submission candidates",
        ));
    }
    Ok(submission_hosts)
}

#[cfg(test)]
type MatrixRetryPlan = (Vec<PlannedJob>, Vec<(usize, String)>);

#[cfg(test)]
fn narrow_matrix_retry(
    record: &crate::token::SubmissionRecord,
    prepared: &Prepared,
    planned: Vec<PlannedJob>,
) -> Result<MatrixRetryPlan, SubmitError> {
    let Some(admission) = &record.admission else {
        return Ok((planned, Vec::new()));
    };
    for member in &admission.members {
        let launched = record
            .progress
            .launched_members
            .iter()
            .any(|id| id == &member.id);
        if !launched
            && !prepared
                .planned
                .iter()
                .any(|job| format!("matrix:{}", job.index) == member.id)
        {
            return Err(token_execution_unknown(
                record,
                format!(
                    "durable admission names unknown matrix member {:?}",
                    member.id
                ),
            ));
        }
    }
    let mut remaining = Vec::with_capacity(planned.len());
    let mut unplaced = Vec::new();
    for job in planned {
        let member_id = format!("matrix:{}", job.index);
        if record
            .progress
            .launched_members
            .iter()
            .any(|member| member == &member_id)
        {
            continue;
        }
        let Some(member) = admission
            .members
            .iter()
            .find(|member| member.id == member_id)
        else {
            remaining.push(job);
            continue;
        };
        let Some(host) = member.host.as_deref() else {
            return Err(token_execution_unknown(
                record,
                format!("matrix member {member_id:?} has no pinned host"),
            ));
        };
        let selected = prepared.host_sets.get(&job.on).is_some_and(|names| {
            names.contains(host)
                && prepared
                    .hosts
                    .iter()
                    .any(|candidate| candidate.name == host)
        });
        if selected {
            remaining.push(job);
        } else {
            unplaced.push((
                job.index,
                format!(
                    "matrix member {:?} is durably pinned to {host:?}, outside the current host selection",
                    member.id
                ),
            ));
        }
    }
    Ok((remaining, unplaced))
}

/// Classifies a failed manifest publication without changing the claim that
/// preceded it.
///
/// `JobClient::store_manifest` returns a normal typed command/transport error
/// for a write that is known not to have completed. A timeout, a channel with
/// no exit status, or a bounded response that was cut off can also mean that
/// the target completed the atomic rename and only the acknowledgement was
/// lost. Those outcomes are deliberately surfaced as indeterminate so a
/// caller cannot retry by claiming a new home or launch around the missing
/// response.
#[cfg(test)]
fn manifest_store_error(host: &Host, manifest_id: &str, source: JobClientError) -> SubmitError {
    if manifest_store_is_indeterminate(&source) {
        SubmitError::ManifestStoreIndeterminate {
            manifest_id: manifest_id.to_owned(),
            host: host.name.clone(),
            source: Box::new(source),
        }
    } else {
        SubmitError::ManifestStore {
            manifest_id: manifest_id.to_owned(),
            host: host.name.clone(),
            source: Box::new(source),
        }
    }
}

/// Whether the target may have published the manifest before its answer was
/// lost.
#[cfg(test)]
fn manifest_store_is_indeterminate(error: &JobClientError) -> bool {
    match error {
        JobClientError::Transport(crate::transport::TransportError::TimedOut { .. }) => true,
        JobClientError::RemoteFailed { exit, stderr, .. } => {
            *exit < 0
                || stderr.contains("response exceeded the output ceiling")
                // Older JobClient implementations collapse a missing
                // `result=stored` acknowledgement into this generic message.
                // Treat it conservatively until the storage seam can preserve
                // the target's exact result separately.
                || stderr == "the target could not decode the manifest"
        }
        _ => false,
    }
}

/// Legacy gang placement is intentionally closed until the strict run
/// coordinator owns rank permits and the immutable snapshot.
///
/// # Errors
///
/// Returns [`SubmitError::RunCoordinationRequired`] until coordinated gang
/// placement is available through the run authority.
#[expect(
    clippy::unused_async,
    reason = "preserve the public async signature while fencing legacy gang placement"
)]
pub async fn submit_gang_with_hook<F, Fut>(
    client: &JobClient<'_>,
    prepared: &PreparedGang,
    options: &SubmitOptions,
    authority: Option<&crate::token::TokenAuthority>,
    inventory: &[Host],
    observer: &dyn DrainObserver,
    before_launch: F,
) -> Result<SubmittedSubmission, SubmitError>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<(), SubmitError>>,
{
    let _ = (
        client,
        prepared,
        options,
        authority,
        inventory,
        observer,
        before_launch,
    );
    Err(SubmitError::RunCoordinationRequired)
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

/// Selects exactly one coordinated run from the configured authority.
///
/// Explicit IDs are matched only against that manifest's bounded authority
/// catalog. Name-only lookup succeeds only when exactly one coordinated run
/// exists; legacy manifests never authorize placement here.
///
/// # Errors
///
/// Returns [`ResumeError::UnknownRun`] for an absent explicit selector,
/// [`ResumeError::AmbiguousRuns`] for multiple name matches, and a typed
/// authority/client error when the sidecar, snapshot or pin cannot be trusted.
pub async fn select_coordinated_run(
    client: &JobClient<'_>,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
    manifest_id: &str,
    run_id: Option<&crate::run::RunId>,
) -> Result<SelectedCoordinatedRun, ResumeError> {
    let pin = client
        .measure_run_authority_pin(Some(authority), inventory)
        .await?;
    let records = client
        .list_runs_with_authority(Some(authority), inventory, manifest_id)
        .await?;
    let run_ids = records.iter().map(|record| record.run_id.clone()).collect();
    let selected = if let Some(run_id) = run_id {
        records
            .iter()
            .find(|record| &record.run_id == run_id)
            .ok_or_else(|| ResumeError::UnknownRun {
                name: manifest_id.to_owned(),
                run_id: run_id.clone(),
            })?
            .run_id
            .clone()
    } else {
        match records.as_slice() {
            [] => {
                return Err(ResumeError::LegacyPlacementRefused {
                    name: manifest_id.to_owned(),
                });
            }
            [record] => record.run_id.clone(),
            many => {
                return Err(ResumeError::AmbiguousRuns {
                    name: manifest_id.to_owned(),
                    run_ids: many.iter().map(|record| record.run_id.clone()).collect(),
                });
            }
        }
    };
    let selected_run_id = selected;
    let selected = client
        .read_run_with_authority(Some(authority), inventory, manifest_id, &selected_run_id)
        .await?;
    selected
        .record
        .validate()
        .map_err(|error| ResumeError::Stored {
            host: authority.locator.clone(),
            detail: error.to_string(),
        })?;
    if selected.record.authority != pin {
        return Err(ResumeError::Stored {
            host: authority.locator.clone(),
            detail: "the run authority pin changed since the run was created".to_owned(),
        });
    }
    if selected.record.manifest_id != manifest_id
        || selected.record.run_id != selected_run_id
        || crate::jobs::run::run_snapshot_digest(&selected.snapshot)
            != selected.record.snapshot_digest
    {
        return Err(ResumeError::Stored {
            host: authority.locator.clone(),
            detail: "the selected run identity or immutable snapshot does not match its sidecar"
                .to_owned(),
        });
    }
    Ok(SelectedCoordinatedRun {
        record: selected.record,
        snapshot: selected.snapshot,
        run_ids,
    })
}

/// Discovers remaining matrix work from one selected run's immutable snapshot.
///
/// The run catalog selects lineage before target jobs are read. Target records
/// are then restricted to `run_id`, so an identical manifest name and axes in
/// a separate run cannot satisfy or suppress this run's members.
///
/// # Errors
///
/// Returns [`ResumeError`] when authority selection, snapshot validation,
/// candidate identity checks, or target observation fails.
#[allow(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "coordinated discovery validates authority, immutable candidates, and exact run jobs"
)]
pub async fn find_coordinated_resumption(
    client: &JobClient<'_>,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
    manifest_id: &str,
    run_id: Option<&crate::run::RunId>,
    max_parallel: Option<usize>,
    limits: &crate::inventory::Limits,
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, String> + Sync),
    concurrency: usize,
    narrowing: Option<&str>,
) -> Result<CoordinatedResumption, ResumeError> {
    let requested_run_id = run_id.cloned();
    let narrowed = narrowing
        .map(|expression| {
            hosts_for(expression).map(|hosts| hosts.into_iter().map(|host| host.name).collect())
        })
        .transpose()
        .map_err(ResumeError::Hosts)?;
    let selected =
        select_coordinated_run(client, authority, inventory, manifest_id, run_id).await?;
    let run_id = selected.record.run_id.clone();
    let catalog_run_ids = selected.run_ids.clone();
    if selected.record.kind != crate::manifest::ManifestKind::Matrix {
        return Err(ResumeError::Stored {
            host: authority.locator.clone(),
            detail: "selected run is a gang; matrix resume cannot place it".to_owned(),
        });
    }
    let caller_cap = max_parallel.unwrap_or(selected.record.options.max_parallel);
    if caller_cap > selected.record.options.max_parallel {
        return Err(ResumeError::RunCapIncrease {
            run_id,
            persisted: selected.record.options.max_parallel,
            requested: caller_cap,
        });
    }

    let original_hosts =
        selected_run_candidates(client, inventory, &selected.record, narrowed.as_ref()).await?;
    let authority_host = authority
        .host(inventory)
        .map_err(JobClientError::Authority)?;
    let mut search_hosts = original_hosts.clone();
    if !search_hosts
        .iter()
        .any(|host| host.name == authority_host.name)
    {
        search_hosts.push(authority_host.clone());
    }
    let text = std::str::from_utf8(&selected.snapshot).map_err(|error| ResumeError::Stored {
        host: authority.locator.clone(),
        detail: format!("the immutable run snapshot is not UTF-8 TOML: {error}"),
    })?;
    let mut inner = find_resumption_from_snapshot(
        client,
        &search_hosts,
        manifest_id,
        authority.locator.clone(),
        text.to_owned(),
        Some(caller_cap),
        limits,
        hosts_for,
        concurrency,
        narrowed,
        narrowing,
        Some(&run_id),
    )
    .await?;
    inner.observation_hosts = search_hosts;
    inner.max_parallel = caller_cap.min(inner.max_parallel).max(1);

    validate_run_target_evidence(&selected.record, &inner.existing)?;
    let completed_or_present: std::collections::BTreeSet<String> = selected
        .record
        .permits
        .iter()
        .filter(|permit| permit.state != crate::run::RunPermitState::Reserved)
        .map(|permit| permit.member_id.clone())
        .collect();
    inner
        .remaining
        .retain(|job| !completed_or_present.contains(&format!("matrix:{}", job.index)));
    Ok(CoordinatedResumption {
        run_id,
        requested_run_id,
        run_ids: catalog_run_ids,
        record: selected.record,
        inner,
        limits: limits.clone(),
    })
}

async fn selected_run_candidates(
    client: &JobClient<'_>,
    inventory: &[Host],
    record: &crate::run::RunRecord,
    narrowed: Option<&std::collections::BTreeSet<String>>,
) -> Result<Vec<Host>, ResumeError> {
    let hosts = record
        .candidates
        .iter()
        .map(|candidate| {
            inventory
                .iter()
                .find(|host| host.name == candidate.name)
                .cloned()
                .ok_or_else(|| ResumeError::Stored {
                    host: record.authority.locator.clone(),
                    detail: format!(
                        "original candidate host {:?} is absent from the complete inventory",
                        candidate.name
                    ),
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    for (host, expected) in hosts.iter().zip(&record.candidates) {
        let current = capture_submission_host_identities(client, std::slice::from_ref(host)).await;
        match current {
            Ok(current) if current.first() == Some(expected) => {}
            Ok(_) => {
                return Err(ResumeError::Stored {
                    host: record.authority.locator.clone(),
                    detail: format!(
                        "original candidate alias {:?} now resolves to a different target identity",
                        host.name
                    ),
                });
            }
            Err(error) if narrowed.is_some_and(|names| !names.contains(&host.name)) => {
                // The design permits an explicitly excluded, unreachable host to
                // remain in the observation set. Keep its immutable identity
                // and pin; it cannot be selected or authorize a replacement.
                let _ = error;
            }
            Err(error) => {
                return Err(match error {
                    SubmitError::Client(error) => ResumeError::Client(error),
                    other => ResumeError::Stored {
                        host: record.authority.locator.clone(),
                        detail: other.to_string(),
                    },
                });
            }
        }
    }
    Ok(hosts)
}

#[expect(
    clippy::result_large_err,
    reason = "preserve the public ResumeError layout while retaining typed coordinated evidence failures"
)]
fn validate_run_target_evidence(
    record: &crate::run::RunRecord,
    existing: &[(String, crate::job::JobMeta, JobStatus)],
) -> Result<(), ResumeError> {
    // Each member's stable ID is a digest; computed once per member rather
    // than once per (record, member) pair, and the first member wins as the
    // scan's `find` did. Built only when some record belongs to this run.
    let mut stable_ids = None;
    let mut permits_by_member = BTreeMap::new();
    for permit in &record.permits {
        permits_by_member
            .entry(permit.member_id.as_str())
            .or_insert(permit);
    }
    for (host, meta, _) in existing {
        let Some(run_id) = meta.run_id.as_ref() else {
            continue;
        };
        if run_id != &record.run_id {
            continue;
        }
        let stable_ids = stable_ids.get_or_insert_with(|| {
            let mut ids = BTreeMap::new();
            for member in &record.members {
                ids.entry(crate::token::stable_job_id(
                    record.run_id.as_str(),
                    &member.id,
                    record.created_at_ms,
                ))
                .or_insert(member);
            }
            ids
        });
        let member = stable_ids.get(&meta.job_id);
        let Some(member) = member else {
            return Err(ResumeError::Stored {
                host: host.clone(),
                detail: format!(
                    "target job {} carries run {} but does not match a stable run member ID",
                    meta.job_id,
                    record.run_id.as_str()
                ),
            });
        };
        let Some(permit) = permits_by_member.get(member.id.as_str()) else {
            return Err(ResumeError::Stored {
                host: host.clone(),
                detail: format!(
                    "target job {} exists without its durable run permit",
                    meta.job_id
                ),
            });
        };
        if permit.host != *host || permit.job_id != meta.job_id.to_string() {
            return Err(ResumeError::Stored {
                host: host.clone(),
                detail: format!(
                    "target job {} does not match its run permit pin",
                    meta.job_id
                ),
            });
        }
    }
    let attributable: std::collections::BTreeSet<(&str, &str)> = existing
        .iter()
        .map(|(host, meta, _)| (host.as_str(), meta.job_id.as_str()))
        .collect();
    for permit in record
        .permits
        .iter()
        .filter(|permit| permit.state == crate::run::RunPermitState::Submitted)
    {
        if !attributable.contains(&(permit.host.as_str(), permit.job_id.as_str())) {
            return Err(ResumeError::Stored {
                host: permit.host.clone(),
                detail: format!(
                    "submitted run member {:?} has no attributable target record",
                    permit.member_id
                ),
            });
        }
    }
    Ok(())
}

fn exclude_reserved_pins_outside_selection(
    remaining: &[PlannedJob],
    host_sets: &BTreeMap<String, std::collections::BTreeSet<String>>,
    existing: &[(String, crate::job::JobMeta, JobStatus)],
    run: &crate::run::RunRecord,
) -> (Vec<PlannedJob>, Vec<(usize, String)>) {
    let mut excluded = Vec::new();
    let remaining = remaining
        .iter()
        .filter_map(|job| {
            let member_id = format!("matrix:{}", job.index);
            let Some(permit) = run.permits.iter().find(|permit| {
                permit.member_id == member_id
                    && permit.state == crate::run::RunPermitState::Reserved
            }) else {
                return Some(job.clone());
            };
            if host_sets
                .get(&job.on)
                .is_none_or(|hosts| hosts.contains(&permit.host))
            {
                return Some(job.clone());
            }
            let target_record_exists = existing.iter().any(|(observed_host, meta, _)| {
                observed_host == &permit.host
                    && meta.host == permit.host
                    && meta.job_id.as_str() == permit.job_id
                    && meta.manifest_id.as_deref() == Some(run.manifest_id.as_str())
                    && meta.run_id.as_ref() == Some(&run.run_id)
                    && meta.is_supported_version()
            });
            if target_record_exists {
                return Some(job.clone());
            }
            excluded.push((
                job.index,
                format!(
                    "matrix member {:?} is durably pinned to {:?}, outside the current host selection",
                    permit.member_id, permit.host
                ),
            ));
            None
        })
        .collect();
    (remaining, excluded)
}

/// Revalidates and drains one selected matrix run.
///
/// The selector, authority pin, immutable snapshot, target run IDs and member
/// permits are reread before placement. The selected caller cap may be lower
/// than the persisted run cap but cannot be raised here.
///
/// # Errors
///
/// Returns [`CoordinatedResumeError`] when approval identity changed, authority
/// reconciliation fails, or the coordinated drain cannot continue.
pub async fn resume_coordinated_manifest(
    client: &JobClient<'_>,
    coordinated: &CoordinatedResumption,
    options: &SubmitOptions,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
    observer: &dyn DrainObserver,
) -> Result<CoordinatedDrainReport, CoordinatedResumeError> {
    let fresh =
        revalidate_coordinated_selection(client, coordinated, options, authority, inventory)
            .await?;
    let (mut run, submission_identity, submission_owner, mut submission) =
        coordinated_resume_submission_progress(client, authority, inventory, fresh.record).await?;
    reconcile_submission_progress_from_run(
        client,
        authority,
        inventory,
        &mut run,
        &mut submission,
        &submission_identity,
        &submission_owner,
    )
    .await?;
    let resumption = fresh.inner;
    let (remaining, excluded_reserved_pins) = exclude_reserved_pins_outside_selection(
        &resumption.remaining,
        &resumption.host_sets,
        &resumption.existing,
        &run,
    );
    let prepared = Prepared {
        manifest: resumption.manifest.clone(),
        planned: remaining,
        hosts: resumption.hosts.clone(),
        host_sets: resumption.host_sets.clone(),
        expression: resumption.manifest.manifest.on.clone(),
        max_parallel: resumption.max_parallel,
        text: String::new(),
        limits: coordinated.limits.clone(),
    };
    let mut run_options = options.clone();
    run_options.run_id = Some(coordinated.run_id.clone());
    let effective_environment = crate::env::CapturedEnvironment::capture(&options.env_passthrough);
    let created_at_ms = run.created_at_ms;
    let earlier = resumption_prior_jobs(&resumption, Some(&run));
    let mut admission = RunMatrixAdmission {
        client,
        authority,
        inventory,
        record: &mut run,
        submission: Some(&mut submission),
        submission_identity: Some(&submission_identity),
        submission_owner: Some(&submission_owner),
        caller_cap: resumption.max_parallel,
    };
    reconcile_reserved_submission_progress(&mut admission, &resumption.existing).await?;
    let mut report = drain_prepared_with_earlier(
        client,
        &prepared,
        &run_options,
        observer,
        coordinated.run_id.as_str(),
        Some(created_at_ms),
        &effective_environment,
        Some(&mut admission),
        earlier,
        &resumption.observation_hosts,
        false,
    )
    .await?;
    report.unplaced.extend(excluded_reserved_pins);
    Ok(CoordinatedDrainReport {
        run_id: coordinated.run_id.clone(),
        report,
    })
}

async fn coordinated_resume_submission_progress(
    client: &JobClient<'_>,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
    run: crate::run::RunRecord,
) -> Result<
    (
        crate::run::RunRecord,
        crate::token::TokenIdentity,
        crate::token::TokenOwner,
        crate::token::SubmissionRecord,
    ),
    CoordinatedResumeError,
> {
    let submission_identity =
        run.token_identity
            .clone()
            .ok_or_else(|| CoordinatedResumeError::Identity {
                manifest_id: run.manifest_id.clone(),
                run_id: run.run_id.clone(),
                detail: "the coordinated run has no durable submission identity".to_owned(),
            })?;
    let submission_owner = crate::token::TokenOwner::new_at(
        run.run_id.as_str(),
        Some(&run.fingerprint),
        Some(run.created_at_ms),
    )
    .map_err(|error| CoordinatedResumeError::Client(JobClientError::Authority(error)))?;
    let submission = client
        .read_submission_record_with_identity(
            authority,
            inventory,
            &submission_identity,
            &submission_owner,
        )
        .await?
        .ok_or_else(|| CoordinatedResumeError::Identity {
            manifest_id: run.manifest_id.clone(),
            run_id: run.run_id.clone(),
            detail: "the coordinated run has no durable submission progress record".to_owned(),
        })?;
    validate_submission_record(&SubmissionRecordValidation {
        record: &submission,
        submission_id: run.run_id.as_str(),
        manifest_id: &run.manifest_id,
        kind: run.kind,
        fingerprint: &run.fingerprint,
        options: &run.options,
        members: &run.members,
        owner: &submission_owner,
    })
    .map_err(|error| CoordinatedResumeError::Identity {
        manifest_id: run.manifest_id.clone(),
        run_id: run.run_id.clone(),
        detail: error.to_string(),
    })?;
    if submission.progress.hook != crate::token::SubmissionHookPhase::Completed {
        return Err(CoordinatedResumeError::Identity {
            manifest_id: run.manifest_id.clone(),
            run_id: run.run_id.clone(),
            detail: "the durable pre-launch hook is not complete; resume cannot launch this run"
                .to_owned(),
        });
    }
    Ok((run, submission_identity, submission_owner, submission))
}

async fn revalidate_coordinated_selection(
    client: &JobClient<'_>,
    coordinated: &CoordinatedResumption,
    options: &SubmitOptions,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
) -> Result<CoordinatedResumption, CoordinatedResumeError> {
    if options.run_id != coordinated.requested_run_id {
        return Err(CoordinatedResumeError::Identity {
            manifest_id: coordinated.record.manifest_id.clone(),
            run_id: coordinated.run_id.clone(),
            detail: "the requested run selector changed after approval".to_owned(),
        });
    }
    let resolve = |expression: &str| -> Result<Vec<Host>, String> {
        if expression == coordinated.inner.manifest.manifest.on {
            return Ok(coordinated.inner.hosts.clone());
        }
        let names =
            coordinated.inner.host_sets.get(expression).ok_or_else(|| {
                format!("host expression {expression:?} was not in the selected run")
            })?;
        Ok(inventory
            .iter()
            .filter(|host| names.contains(&host.name))
            .cloned()
            .collect())
    };
    let caller_cap = coordinated.inner.max_parallel;
    let fresh = find_coordinated_resumption(
        client,
        authority,
        inventory,
        &coordinated.record.manifest_id,
        coordinated.requested_run_id.as_ref(),
        Some(caller_cap),
        &coordinated.limits,
        &resolve,
        options.concurrency,
        Some(&coordinated.inner.manifest.manifest.on),
    )
    .await
    .map_err(|error| match error {
        ResumeError::Client(error) => CoordinatedResumeError::Client(error),
        ResumeError::RunCapIncrease {
            run_id,
            persisted,
            requested,
        } => CoordinatedResumeError::CapIncrease {
            run_id,
            persisted,
            requested,
        },
        other => CoordinatedResumeError::Identity {
            manifest_id: coordinated.record.manifest_id.clone(),
            run_id: coordinated.run_id.clone(),
            detail: other.to_string(),
        },
    })?;
    if fresh.run_ids != coordinated.run_ids {
        return Err(CoordinatedResumeError::Identity {
            manifest_id: coordinated.record.manifest_id.clone(),
            run_id: coordinated.run_id.clone(),
            detail: "the coordinated run catalog changed after approval".to_owned(),
        });
    }
    Ok(fresh)
}

/// Finds a stored manifest and works out what a resume would still place.
///
/// The counterpart of [`prepare_submit`]: everything up to the point where a
/// face wants to say what it is about to do. The host resolution is the real
/// resolver rather than a name match against the hosts already in hand —
/// `@queues` and `%gpu` are expressions, and matching them by name would
/// quietly resolve to nothing.
///
/// `search_hosts` is where the stored manifest is looked for. The retained
/// jobs are read somewhere wider: on every host a point of the manifest could
/// have been placed on — the manifest's own `on` and every job's `on`,
/// resolved through `hosts_for` — as well as on `search_hosts`. A job's `on`
/// that no longer resolves adds nothing to that read set rather than failing
/// it; only the jobs still to place need their host set to resolve. A face with a
/// token authority searches the authority alone, and reading jobs only there
/// counted every point already running or finished on a worker as remaining,
/// so the resume launched it again.
///
/// `narrowing` is the caller's explicit host-set expression, resolved through
/// the same `hosts_for`, and it applies to the manifest this call loads, not
/// to one a face looked up separately. It *intersects* the placement: every
/// remaining job's candidates are its own `on` (the manifest's, or the job's)
/// resolved and then cut down to the narrowing, and a job left with none is
/// [`ResumeError::NarrowedAway`]. It never widens the placement, and it never
/// shrinks the read: retained jobs are still read on every host above, so a
/// point running on a healthy host the narrowing leaves out is still counted
/// and is not placed again inside the narrowing.
///
/// Every one of those hosts must answer, both for the manifest search and for
/// the retained jobs: a host that does not is [`ResumeError::Unreachable`],
/// never a host with nothing on it. The one exception is a read host
/// that did not answer and that an explicit narrowing leaves out: the operator
/// has said that host is gone for good, so the resume proceeds and names it in
/// [`Resumption::unread_excluded`]. A host inside the narrowing, or any host
/// when there is no narrowing, still refuses. A job directory removed between
/// the poll and its metadata read is skipped, since it is definitively gone;
/// one still there whose metadata cannot be read is
/// [`ResumeError::UnreadableRecord`]. `concurrency` bounds the fan-out of the
/// retained-job reads; callers pass their configured contact concurrency.
///
/// # Errors
///
/// [`ResumeError`], one variant per stage.
#[allow(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "resume discovery reads, validates, and narrows one durable recovery snapshot"
)]
pub async fn find_resumption(
    client: &JobClient<'_>,
    search_hosts: &[Host],
    manifest_id: &str,
    max_parallel: Option<usize>,
    limits: &crate::inventory::Limits,
    // `Sync` because this reference is held across an await: the future has to
    // be `Send` for a server face to spawn it.
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, String> + Sync),
    concurrency: usize,
    narrowing: Option<&str>,
) -> Result<Resumption, ResumeError> {
    // Resolved first, so a narrowing that does not resolve is refused before
    // any host is asked anything.
    let narrowed: Option<std::collections::BTreeSet<String>> = narrowing
        .map(|expression| {
            hosts_for(expression).map(|hosts| hosts.into_iter().map(|host| host.name).collect())
        })
        .transpose()
        .map_err(ResumeError::Hosts)?;
    let (found_on, text) = match client
        .find_manifest_counted(search_hosts, manifest_id)
        .await
    {
        crate::jobs::ManifestSearch::Found { host, text } => (host, text),
        crate::jobs::ManifestSearch::Missing => {
            return Err(ResumeError::NotStored {
                name: manifest_id.to_owned(),
            });
        }
        // Not stored on any host that answered is not "not stored": the copy
        // may be on a host that did not.
        crate::jobs::ManifestSearch::Unanswered(unanswered) => {
            return Err(
                ResumeError::unreachable(manifest_id, unanswered).unwrap_or_else(|| {
                    ResumeError::NotStored {
                        name: manifest_id.to_owned(),
                    }
                }),
            );
        }
    };
    find_resumption_from_snapshot(
        client,
        search_hosts,
        manifest_id,
        found_on,
        text,
        max_parallel,
        limits,
        hosts_for,
        concurrency,
        narrowed,
        narrowing,
        None,
    )
    .await
}

#[allow(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "resume discovery reads, validates, and narrows one durable recovery snapshot"
)]
async fn find_resumption_from_snapshot(
    client: &JobClient<'_>,
    search_hosts: &[Host],
    manifest_id: &str,
    found_on: String,
    text: String,
    max_parallel: Option<usize>,
    limits: &crate::inventory::Limits,
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, String> + Sync),
    concurrency: usize,
    narrowed: Option<std::collections::BTreeSet<String>>,
    narrowing: Option<&str>,
    coordinated_run_id: Option<&crate::run::RunId>,
) -> Result<Resumption, ResumeError> {
    let stored = |detail: String| ResumeError::Stored {
        host: found_on.clone(),
        detail,
    };
    let manifest = Manifest::from_toml(&text).map_err(|e| stored(e.to_string()))?;
    let planned = manifest
        .expand(limits.max_jobs_per_manifest)
        .map_err(|e| stored(e.to_string()))?;
    let expression = manifest.manifest.on.clone();
    let manifest_hosts = hosts_for(&expression).map_err(ResumeError::Hosts)?;

    // The placement universe of the *whole* manifest, not of what remains:
    // what remains is not known until every host a point could be on has been
    // read. The search hosts are added because a face may have placed there
    // under a narrower or older resolution of the same expression.
    //
    // Resolved leniently, unlike the placement below. A job whose own `on` no
    // longer resolves — its host left the inventory, or is now `no-exec` —
    // made a resume of a finished manifest fail with a host-set error once the
    // read set covered every job, where it used to succeed. Reading is
    // harmless, so such a set contributes nothing beyond the manifest's hosts
    // and the search hosts; a host the inventory no longer names cannot be
    // read at all, and placing a *remaining* job there still fails strictly.
    let mut read_hosts = manifest_hosts.clone();
    for job_expression in planned
        .iter()
        .map(|job| job.on.as_str())
        .filter(|on| *on != expression)
        .collect::<std::collections::BTreeSet<_>>()
    {
        if let Ok(resolved) = hosts_for(job_expression) {
            for host in resolved {
                if !read_hosts.iter().any(|h| h.name == host.name) {
                    read_hosts.push(host);
                }
            }
        }
    }
    for host in search_hosts {
        if !read_hosts.iter().any(|h| h.name == host.name) {
            read_hosts.push(host.clone());
        }
    }
    // Complete or refused, except for a host the explicit narrowing
    // leaves out: that one is named, not refused. The read itself is never
    // narrowed, so a host that answers is always counted.
    let mut read = client
        .jobs_of_manifest_counted(&read_hosts, manifest_id, concurrency.max(1))
        .await;
    if let Some(run_id) = coordinated_run_id {
        read.jobs
            .retain(|(_, meta, _)| meta.run_id.as_ref() == Some(run_id));
    }
    let mut unread_excluded = Vec::new();
    if let Some(narrowed) = &narrowed {
        read.unreachable.retain(|(host, _)| {
            let inside = narrowed.contains(host);
            if !inside {
                unread_excluded.push(host.clone());
            }
            inside
        });
    }
    if let Some(error) = ResumeError::incomplete_read(manifest_id, &mut read) {
        return Err(error);
    }
    let existing = read.jobs;
    let liveness_errors = read.liveness_errors;
    let remaining = remaining_after(&planned, &existing);

    let (mut candidates, mut host_sets) =
        resolve_job_host_sets(&remaining, &manifest_hosts, &expression, hosts_for)
            .map_err(ResumeError::Hosts)?;
    if let (Some(narrowed), Some(narrowing)) = (&narrowed, narrowing)
        && let Some(on) = narrow_placement(narrowed, &mut candidates, &mut host_sets)
    {
        return Err(ResumeError::NarrowedAway {
            name: manifest_id.to_owned(),
            on,
            narrowing: narrowing.to_owned(),
        });
    }
    Ok(Resumption {
        found_on,
        max_parallel: bounded_parallelism(max_parallel, &manifest, limits),
        manifest,
        planned,
        existing,
        liveness_errors,
        remaining,
        hosts: candidates,
        observation_hosts: read_hosts,
        host_sets,
        unread_excluded,
    })
}

/// Cuts a resume's placement down to the caller's narrowing.
///
/// An intersection, per job expression: the narrowing selects among the hosts
/// each remaining job may already use. Returns the first job expression it
/// leaves with no host, which the caller refuses as
/// [`ResumeError::NarrowedAway`] rather than sending that job somewhere its
/// manifest never named.
fn narrow_placement(
    narrowed: &std::collections::BTreeSet<String>,
    candidates: &mut Vec<Host>,
    host_sets: &mut BTreeMap<String, std::collections::BTreeSet<String>>,
) -> Option<String> {
    for (on, names) in host_sets.iter_mut() {
        names.retain(|name| narrowed.contains(name));
        if names.is_empty() {
            return Some(on.clone());
        }
    }
    candidates.retain(|host| narrowed.contains(&host.name));
    None
}

/// Legacy manifest-resume entrypoint retained as a fail-closed compatibility API.
///
/// Use [`resume_coordinated_manifest`] to resume work from a selected run.
///
/// # Errors
///
/// Always returns [`JobClientError::RunAuthorityRequired`].
pub async fn resume_manifest(
    client: &JobClient<'_>,
    resumption: &Resumption,
    options: &SubmitOptions,
    observer: &dyn DrainObserver,
) -> Result<DrainReport, JobClientError> {
    let _ = (client, resumption, options, observer);
    return Err(JobClientError::RunAuthorityRequired);
    #[allow(unreachable_code)]
    {
        let prepared = Prepared {
            manifest: resumption.manifest.clone(),
            planned: resumption.remaining.clone(),
            hosts: resumption.hosts.clone(),
            host_sets: resumption.host_sets.clone(),
            expression: resumption.manifest.manifest.on.clone(),
            max_parallel: resumption.max_parallel,
            text: String::new(),
            // Unreachable legacy path: a bare `Resumption` carries no limits,
            // and this block never reaches a drain or a rediscovery.
            limits: crate::inventory::Limits::default(),
        };
        // Capture passthrough values once for the whole recovery operation. The
        // same snapshot determines the retry identity and every job request; a
        // client environment change between those steps must not fork recovery.
        let effective_environment =
            crate::env::CapturedEnvironment::capture(&options.env_passthrough);
        let fingerprint = effective_submission_fingerprint(
            &resumption.manifest,
            options,
            crate::manifest::ManifestKind::Matrix,
            &effective_environment,
        )
        .unwrap_or_else(|_| resumption.manifest.manifest.name.clone());
        let submission_id = submission_identity(
            &resumption.manifest.manifest.name,
            crate::manifest::ManifestKind::Matrix,
            options.token.as_deref().unwrap_or_default(),
            &fingerprint,
        );
        drain_with_clock_and_submission_id(
            client,
            &resumption.hosts,
            &resumption.manifest,
            &resumption.remaining,
            &drain_options(&prepared, options),
            observer,
            Some(&submission_id),
            None,
            &effective_environment,
            None,
            resumption_prior_jobs(resumption, None),
            &resumption.observation_hosts,
            false,
            &std::time::Instant::now,
        )
        .await
    }
}

/// The planned jobs a resume still has to place.
///
/// A matrix point is identified by its axis values: the cartesian product makes
/// each combination unique, so two jobs with the same axes are the same point.
/// Anything already launched — running, finished, *or lost* — is not re-queued.
/// `lost` is the interesting one: it means the host stopped being able to say
/// what happened, not that nothing happened, and a job that wrote half a
/// checkpoint before its machine rebooted must not be silently started again
/// beside itself. Re-running a lost point is a decision, and `submit` is where
/// a person makes it.
#[must_use]
pub fn remaining_after(
    planned: &[PlannedJob],
    existing: &[(String, crate::job::JobMeta, JobStatus)],
) -> Vec<PlannedJob> {
    let done: std::collections::HashSet<String> = existing
        .iter()
        .map(|(_, meta, _)| axes_key(&meta.axes))
        .collect();
    planned
        .iter()
        .filter(|job| !done.contains(&axes_key(&job.axes)))
        .cloned()
        .collect()
}

/// A matrix point's identity, as a string that cannot be forged.
///
/// Length-prefixed rather than delimiter-joined. An axis value is whatever a
/// manifest author typed, so any separator can also appear *inside* a value:
/// joining on one lets two different points produce the same key, and a
/// collision here does not raise an error — it silently drops a job from what
/// [`remaining_after`] decides is left to run. Counting bytes first removes the
/// question. The `BTreeMap` gives the ordering.
#[must_use]
pub fn axes_key(axes: &BTreeMap<String, String>) -> String {
    use std::fmt::Write as _;

    let mut key = String::new();
    for (k, v) in axes {
        let _ = write!(key, "{}:{k}={}:{v};", k.len(), v.len());
    }
    key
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

fn resumption_prior_jobs(
    resumption: &Resumption,
    coordinated_run: Option<&crate::run::RunRecord>,
) -> Vec<EarlierJob> {
    // Keyed once rather than formatted twice per (existing, planned) pair;
    // the first planned job with a key wins, as the scan's `find` did.
    let mut planned_by_axes = BTreeMap::new();
    for job in &resumption.planned {
        planned_by_axes.entry(axes_key(&job.axes)).or_insert(job);
    }
    let unreleased: std::collections::BTreeSet<&str> = coordinated_run
        .map(|run| {
            run.permits
                .iter()
                .filter(|permit| permit.state != crate::run::RunPermitState::Released)
                .map(|permit| permit.job_id.as_str())
                .collect()
        })
        .unwrap_or_default();
    resumption
        .existing
        .iter()
        .map(|(host, meta, status)| {
            let planned = planned_by_axes.get(&axes_key(&meta.axes)).copied();
            EarlierJob {
                outcome: JobOutcome {
                    index: planned.map_or(usize::MAX, |job| job.index),
                    id: meta.job_id.clone(),
                    host: host.clone(),
                    tag: meta.tag.clone(),
                    status: status.clone(),
                    slots: planned.map_or_else(
                        || u32::try_from(meta.slots.len()).unwrap_or(u32::MAX),
                        |job| job.slots,
                    ),
                    placed_at_unix_ms: meta.job_id.submitted_at_ms().unwrap_or_default(),
                },
                liveness_uncertain: resumption
                    .liveness_errors
                    .contains_key(&(host.clone(), meta.job_id.clone()))
                    || unreleased.contains(meta.job_id.as_str()),
                release: Release::Done,
            }
        })
        .collect()
}

fn append_earlier_report(report: &mut DrainReport, earlier: impl IntoIterator<Item = EarlierJob>) {
    let mut earlier = earlier
        .into_iter()
        .map(|job| job.outcome)
        .collect::<Vec<_>>();
    earlier.sort_by_key(|outcome| outcome.index);
    for outcome in earlier {
        if outcome.status.is_terminal() {
            report.finished.push(outcome);
        } else {
            report.running.push(outcome);
        }
    }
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

impl GangAcknowledgementSink for RunGangAcknowledgementSink<'_, '_, '_, '_> {
    fn acknowledged(
        &mut self,
        acknowledgement: GangRankAcknowledgement,
    ) -> crate::transport::BoxFuture<'_, Result<(), JobClientError>> {
        Box::pin(async move {
            let member_id = format!("gang-rank:{}", acknowledgement.rank);
            if let Err(source) = self
                .run_admission
                .submitted(
                    &member_id,
                    acknowledgement.job_id.as_str(),
                    &acknowledgement.host,
                )
                .await
            {
                return Err(JobClientError::AcknowledgedRunProgress {
                    run_id: self.run_id.clone(),
                    member_id,
                    job_id: acknowledgement.job_id.to_string(),
                    host: acknowledgement.host,
                    source: Box::new(source),
                });
            }

            if acknowledgement.origin == SubmitOrigin::Created {
                let slots = self
                    .admission
                    .assignments
                    .iter()
                    .find(|assignment| assignment.rank == acknowledgement.rank)
                    .map_or(0, |assignment| assignment.slots);
                self.observer.placed(&JobOutcome {
                    index: acknowledgement.rank as usize,
                    id: acknowledgement.job_id.clone(),
                    host: acknowledgement.host.clone(),
                    tag: None,
                    status: JobStatus::Launching,
                    slots,
                    placed_at_unix_ms: crate::ring::now_unix_ms(),
                });
            }

            if let Err(error) = self.submission.mark_member_launched(&member_id) {
                return Err(JobClientError::AcknowledgedRunProgress {
                    run_id: self.run_id.clone(),
                    member_id,
                    job_id: acknowledgement.job_id.to_string(),
                    host: acknowledgement.host,
                    source: Box::new(JobClientError::SubmissionRecordProtocol {
                        host: self.authority.locator.clone(),
                        message: error.to_string(),
                    }),
                });
            }
            if let Err(error) = store_run_submission_progress(
                self.client,
                self.authority,
                self.inventory,
                self.identity,
                self.owner,
                &self.expected_submission,
                self.submission,
            )
            .await
            {
                let source = match error {
                    SubmitError::Client(source) => source,
                    other => JobClientError::SubmissionRecordProtocol {
                        host: self.authority.locator.clone(),
                        message: other.to_string(),
                    },
                };
                return Err(JobClientError::AcknowledgedRunProgress {
                    run_id: self.run_id.clone(),
                    member_id,
                    job_id: acknowledgement.job_id.to_string(),
                    host: acknowledgement.host,
                    source: Box::new(source),
                });
            }
            self.expected_submission.clone_from(self.submission);
            Ok(())
        })
    }
}

fn run_reservation_matches_candidate(
    result: &crate::run::RunReserveResult,
    candidate: &str,
) -> bool {
    match result {
        crate::run::RunReserveResult::Acquired { permit }
        | crate::run::RunReserveResult::ExistingIdentical { permit } => {
            permit.host == candidate && permit.state != crate::run::RunPermitState::Released
        }
        crate::run::RunReserveResult::Full { .. } | crate::run::RunReserveResult::Conflict => false,
    }
}

impl RunMatrixAdmission<'_, '_, '_> {
    async fn persist_submission_admission(
        &mut self,
        member_id: &str,
        host: &str,
    ) -> Result<(), JobClientError> {
        let (Some(submission), Some(identity), Some(owner)) = (
            self.submission.as_deref_mut(),
            self.submission_identity,
            self.submission_owner,
        ) else {
            return Ok(());
        };
        let candidate_hosts = self
            .record
            .candidates
            .iter()
            .map(|candidate| candidate.name.clone())
            .collect::<Vec<_>>();
        for _ in 0..5 {
            let expected = submission.clone();
            let mut next = expected.clone();
            next.mark_member_admitted(member_id, host, &candidate_hosts)
                .map_err(|error| JobClientError::SubmissionRecordProtocol {
                    host: self.authority.locator.clone(),
                    message: error.to_string(),
                })?;
            if next == expected {
                return Ok(());
            }
            match self
                .client
                .store_submission_record_cas_with_identity(
                    self.authority,
                    self.inventory,
                    identity,
                    owner,
                    &expected,
                    &next,
                )
                .await
            {
                Ok(()) => {
                    *submission = next;
                    return Ok(());
                }
                Err(JobClientError::SubmissionRecordConflict { .. }) => {
                    let fresh = self
                        .client
                        .read_submission_record_with_identity(
                            self.authority,
                            self.inventory,
                            identity,
                            owner,
                        )
                        .await?
                        .ok_or_else(|| JobClientError::SubmissionRecordProtocol {
                            host: self.authority.locator.clone(),
                            message: "submission record disappeared during admission CAS"
                                .to_owned(),
                        })?;
                    validate_submission_record(&SubmissionRecordValidation {
                        record: &fresh,
                        submission_id: &self.record.run_id.to_string(),
                        manifest_id: &self.record.manifest_id,
                        kind: self.record.kind,
                        fingerprint: &self.record.fingerprint,
                        options: &self.record.options,
                        members: &self.record.members,
                        owner,
                    })
                    .map_err(|error| {
                        JobClientError::SubmissionRecordProtocol {
                            host: self.authority.locator.clone(),
                            message: error.to_string(),
                        }
                    })?;
                    *submission = fresh;
                }
                Err(error) => return Err(error),
            }
        }
        Err(JobClientError::SubmissionRecordUnavailable {
            host: self.authority.locator.clone(),
            message: "submission admission CAS kept conflicting after five rereads".to_owned(),
        })
    }

    async fn persist_submission_launch(&mut self, member_id: &str) -> Result<(), JobClientError> {
        let (Some(submission), Some(identity), Some(owner)) = (
            self.submission.as_deref_mut(),
            self.submission_identity,
            self.submission_owner,
        ) else {
            return Ok(());
        };
        for _ in 0..5 {
            let expected = submission.clone();
            let mut next = expected.clone();
            next.mark_member_launched(member_id).map_err(|error| {
                JobClientError::SubmissionRecordProtocol {
                    host: self.authority.locator.clone(),
                    message: error.to_string(),
                }
            })?;
            if next == expected {
                return Ok(());
            }
            match self
                .client
                .store_submission_record_cas_with_identity(
                    self.authority,
                    self.inventory,
                    identity,
                    owner,
                    &expected,
                    &next,
                )
                .await
            {
                Ok(()) => {
                    *submission = next;
                    return Ok(());
                }
                Err(JobClientError::SubmissionRecordConflict { .. }) => {
                    let fresh = self
                        .client
                        .read_submission_record_with_identity(
                            self.authority,
                            self.inventory,
                            identity,
                            owner,
                        )
                        .await?
                        .ok_or_else(|| JobClientError::SubmissionRecordProtocol {
                            host: self.authority.locator.clone(),
                            message: "submission record disappeared during launch CAS".to_owned(),
                        })?;
                    validate_submission_record(&SubmissionRecordValidation {
                        record: &fresh,
                        submission_id: &self.record.run_id.to_string(),
                        manifest_id: &self.record.manifest_id,
                        kind: self.record.kind,
                        fingerprint: &self.record.fingerprint,
                        options: &self.record.options,
                        members: &self.record.members,
                        owner,
                    })
                    .map_err(|error| {
                        JobClientError::SubmissionRecordProtocol {
                            host: self.authority.locator.clone(),
                            message: error.to_string(),
                        }
                    })?;
                    *submission = fresh;
                }
                Err(error) => return Err(error),
            }
        }
        Err(JobClientError::SubmissionRecordUnavailable {
            host: self.authority.locator.clone(),
            message: "submission launch CAS kept conflicting after five rereads".to_owned(),
        })
    }

    async fn reserve_gang(
        &mut self,
        reservations: &[(String, String, String)],
    ) -> Result<bool, JobClientError> {
        for _ in 0..5 {
            let expected = self.record.clone();
            let mut next = expected.clone();
            for (member_id, job_id, host) in reservations {
                let result = next
                    .reserve_member(member_id, job_id, host, self.caller_cap)
                    .map_err(|error| JobClientError::RunSidecarProtocol {
                        host: self.authority.locator.clone(),
                        message: error.to_string(),
                    })?;
                if !run_reservation_matches_candidate(&result, host) {
                    return Ok(false);
                }
            }
            if next == expected {
                return Ok(true);
            }
            // The complete gang reservation is one sidecar transaction, so
            // its revision advances once even though the local model applies
            // each checked member transition in sequence.
            next.revision = expected.revision.checked_add(1).ok_or_else(|| {
                JobClientError::RunSidecarProtocol {
                    host: self.authority.locator.clone(),
                    message: "run revision exhausted while reserving gang members".to_owned(),
                }
            })?;
            match self
                .client
                .compare_exchange_run_with_authority(
                    Some(self.authority),
                    self.inventory,
                    &expected.manifest_id,
                    &expected.run_id,
                    &expected,
                    &next,
                )
                .await
            {
                Ok(()) => {
                    *self.record = next;
                    return Ok(true);
                }
                Err(JobClientError::RunRecordConflict { .. }) => {
                    let fresh = self
                        .client
                        .read_run_with_authority(
                            Some(self.authority),
                            self.inventory,
                            &expected.manifest_id,
                            &expected.run_id,
                        )
                        .await?;
                    *self.record = fresh.record;
                }
                Err(error) => return Err(error),
            }
        }
        Err(JobClientError::RunSidecarUnavailable {
            host: self.authority.locator.clone(),
            message: "gang run permit CAS kept conflicting after five rereads".to_owned(),
        })
    }
}

impl MatrixAdmission for RunMatrixAdmission<'_, '_, '_> {
    fn holds_permit(&self, job_id: &str) -> bool {
        self.record.permits.iter().any(|permit| {
            permit.job_id == job_id && permit.state != crate::run::RunPermitState::Released
        })
    }

    fn pinned_host(&self, member_id: &str) -> Option<String> {
        self.record
            .permits
            .iter()
            .find(|permit| permit.member_id == member_id)
            .map(|permit| permit.host.clone())
    }

    fn admit<'a>(
        &'a mut self,
        member_id: &str,
        job_id: &str,
        host: &str,
    ) -> Pin<Box<dyn Future<Output = Result<bool, JobClientError>> + Send + 'a>> {
        let member_id = member_id.to_owned();
        let job_id = job_id.to_owned();
        let host = host.to_owned();
        Box::pin(async move {
            let mut refreshed_after_full = false;
            for _ in 0..5 {
                let expected = self.record.clone();
                let mut next = expected.clone();
                let reservation = next
                    .reserve_member(&member_id, &job_id, &host, self.caller_cap)
                    .map_err(|error| JobClientError::RunSidecarProtocol {
                        host: self.authority.locator.clone(),
                        message: error.to_string(),
                    })?;
                match reservation {
                    crate::run::RunReserveResult::Full { .. } => {
                        // `Full` is computed from this client's snapshot, and
                        // only a CAS conflict used to refresh it. A refusal
                        // never writes, so a snapshot taken while a concurrent
                        // client held the cap stayed full for the rest of the
                        // drain: the loser never saw the winner release its
                        // permits or reserve this very member, and only the
                        // barren give-up ended it, reporting the member as
                        // never having had room. Reread the authoritative
                        // record once per admission so independent clients
                        // converge on the winning reservation. An unreadable
                        // sidecar keeps the safe answer, full, and the next
                        // round asks again.
                        if refreshed_after_full {
                            return Ok(false);
                        }
                        refreshed_after_full = true;
                        match self
                            .client
                            .read_run_with_authority(
                                Some(self.authority),
                                self.inventory,
                                &expected.manifest_id,
                                &expected.run_id,
                            )
                            .await
                        {
                            Ok(fresh) => {
                                *self.record = fresh.record;
                                continue;
                            }
                            Err(_) => return Ok(false),
                        }
                    }
                    crate::run::RunReserveResult::Conflict => {
                        return Err(JobClientError::RunSidecarProtocol {
                            host: self.authority.locator.clone(),
                            message: format!("member {member_id:?} has a conflicting run permit"),
                        });
                    }
                    crate::run::RunReserveResult::ExistingIdentical { permit } => {
                        // Another writer may have won a different host while
                        // this round was probing. Defer so the next round
                        // observes the winning pin and rebuilds the request
                        // there; never submit the stale proposal.
                        if !run_reservation_matches_candidate(
                            &crate::run::RunReserveResult::ExistingIdentical { permit },
                            &host,
                        ) {
                            return Ok(false);
                        }
                        self.persist_submission_admission(&member_id, &host).await?;
                        return Ok(true);
                    }
                    crate::run::RunReserveResult::Acquired { .. } => {}
                }
                match self
                    .client
                    .compare_exchange_run_with_authority(
                        Some(self.authority),
                        self.inventory,
                        &expected.manifest_id,
                        &expected.run_id,
                        &expected,
                        &next,
                    )
                    .await
                {
                    Ok(()) => {
                        *self.record = next;
                        self.persist_submission_admission(&member_id, &host).await?;
                        return Ok(true);
                    }
                    Err(JobClientError::RunRecordConflict { .. }) => {
                        let fresh = self
                            .client
                            .read_run_with_authority(
                                Some(self.authority),
                                self.inventory,
                                &expected.manifest_id,
                                &expected.run_id,
                            )
                            .await?;
                        *self.record = fresh.record;
                    }
                    Err(error) => return Err(error),
                }
            }
            Err(JobClientError::RunSidecarUnavailable {
                host: self.authority.locator.clone(),
                message: "run permit CAS kept conflicting after five rereads".to_owned(),
            })
        })
    }

    fn submitted<'a>(
        &'a mut self,
        member_id: &str,
        job_id: &str,
        host: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), JobClientError>> + Send + 'a>> {
        let member_id = member_id.to_owned();
        let job_id = job_id.to_owned();
        let host = host.to_owned();
        Box::pin(async move {
            for _ in 0..5 {
                let expected = self.record.clone();
                if let Some(permit) = expected
                    .permits
                    .iter()
                    .find(|permit| permit.member_id == member_id && permit.job_id == job_id)
                {
                    if permit.host != host {
                        return Err(JobClientError::RunSidecarProtocol {
                            host: self.authority.locator.clone(),
                            message: "run permit host differs from the acknowledged target"
                                .to_owned(),
                        });
                    }
                    if permit.state == crate::run::RunPermitState::Released {
                        self.persist_submission_admission(&member_id, &host).await?;
                        self.persist_submission_launch(&member_id).await?;
                        return Ok(());
                    }
                }
                let mut next = expected.clone();
                next.mark_submitted(&member_id, &job_id).map_err(|error| {
                    JobClientError::RunSidecarProtocol {
                        host: self.authority.locator.clone(),
                        message: error.to_string(),
                    }
                })?;
                if next == expected {
                    self.persist_submission_admission(&member_id, &host).await?;
                    self.persist_submission_launch(&member_id).await?;
                    return Ok(());
                }
                match self
                    .client
                    .compare_exchange_run_with_authority(
                        Some(self.authority),
                        self.inventory,
                        &expected.manifest_id,
                        &expected.run_id,
                        &expected,
                        &next,
                    )
                    .await
                {
                    Ok(()) => {
                        *self.record = next;
                        self.persist_submission_admission(&member_id, &host).await?;
                        self.persist_submission_launch(&member_id).await?;
                        return Ok(());
                    }
                    Err(JobClientError::RunRecordConflict { .. }) => {
                        let fresh = self
                            .client
                            .read_run_with_authority(
                                Some(self.authority),
                                self.inventory,
                                &expected.manifest_id,
                                &expected.run_id,
                            )
                            .await?;
                        *self.record = fresh.record;
                    }
                    Err(error) => return Err(error),
                }
            }
            Err(JobClientError::RunSidecarUnavailable {
                host: self.authority.locator.clone(),
                message: "run submission CAS kept conflicting after five rereads".to_owned(),
            })
        })
    }

    fn observed<'a>(
        &'a mut self,
        host: &'a str,
        boot_id: &'a str,
        observation: &'a crate::job::JobObservation,
    ) -> Pin<Box<dyn Future<Output = Result<(), JobClientError>> + Send + 'a>> {
        let host = host.to_owned();
        let boot_id = boot_id.to_owned();
        let observation = observation.clone();
        Box::pin(async move {
            let Some(permit) = self
                .record
                .permits
                .iter()
                .find(|permit| permit.job_id == observation.id.as_str())
            else {
                return Ok(());
            };
            if permit.state == crate::run::RunPermitState::Released {
                return Ok(());
            }
            let member_id = permit.member_id.clone();
            for _ in 0..5 {
                let expected = self.record.clone();
                let mut next = expected.clone();
                // A CAS conflict may have advanced the permit from Reserved
                // to Submitted. Bind the same target observation against the
                // newly read record before releasing it.
                let Ok(evidence) = crate::run::RunReleaseEvidence::from_observation(
                    &expected,
                    &member_id,
                    &host,
                    &boot_id,
                    &observation,
                ) else {
                    return Ok(());
                };
                next.release_member(evidence.clone()).map_err(|error| {
                    JobClientError::RunSidecarProtocol {
                        host: self.authority.locator.clone(),
                        message: error.to_string(),
                    }
                })?;
                if next == expected {
                    return Ok(());
                }
                match self
                    .client
                    .compare_exchange_run_with_authority(
                        Some(self.authority),
                        self.inventory,
                        &expected.manifest_id,
                        &expected.run_id,
                        &expected,
                        &next,
                    )
                    .await
                {
                    Ok(()) => {
                        *self.record = next;
                        return Ok(());
                    }
                    Err(JobClientError::RunRecordConflict { .. }) => {
                        let fresh = self
                            .client
                            .read_run_with_authority(
                                Some(self.authority),
                                self.inventory,
                                &expected.manifest_id,
                                &expected.run_id,
                            )
                            .await?;
                        *self.record = fresh.record;
                    }
                    Err(error) => return Err(error),
                }
            }
            Err(JobClientError::RunSidecarUnavailable {
                host: self.authority.locator.clone(),
                message: "run release CAS kept conflicting after five rereads".to_owned(),
            })
        })
    }
}

async fn reconcile_submission_progress_from_run(
    client: &JobClient<'_>,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
    run: &mut crate::run::RunRecord,
    submission: &mut crate::token::SubmissionRecord,
    identity: &crate::token::TokenIdentity,
    owner: &crate::token::TokenOwner,
) -> Result<(), JobClientError> {
    if run.kind != crate::manifest::ManifestKind::Matrix {
        return Ok(());
    }
    let launched = run
        .permits
        .iter()
        .filter(|permit| {
            matches!(
                permit.state,
                crate::run::RunPermitState::Submitted | crate::run::RunPermitState::Released
            )
        })
        .map(|permit| (permit.member_id.clone(), permit.host.clone()))
        .collect::<Vec<_>>();
    if launched.is_empty() {
        return Ok(());
    }
    let caller_cap = run.options.max_parallel;
    let mut admission = RunMatrixAdmission {
        client,
        authority,
        inventory,
        record: run,
        submission: Some(submission),
        submission_identity: Some(identity),
        submission_owner: Some(owner),
        caller_cap,
    };
    for (member_id, host) in launched {
        admission
            .persist_submission_admission(&member_id, &host)
            .await?;
        admission.persist_submission_launch(&member_id).await?;
    }
    Ok(())
}

async fn reconcile_reserved_submission_progress(
    admission: &mut RunMatrixAdmission<'_, '_, '_>,
    existing: &[(String, crate::job::JobMeta, JobStatus)],
) -> Result<(), JobClientError> {
    let reserved = admission
        .record
        .permits
        .iter()
        .filter(|permit| permit.state == crate::run::RunPermitState::Reserved)
        .map(|permit| {
            (
                permit.member_id.clone(),
                permit.job_id.clone(),
                permit.host.clone(),
            )
        })
        .collect::<Vec<_>>();
    for (member_id, job_id, host) in reserved {
        let target_record_exists = existing.iter().any(|(observed_host, meta, _)| {
            observed_host == &host
                && meta.host == host
                && meta.job_id.as_str() == job_id
                && meta.manifest_id.as_deref() == Some(admission.record.manifest_id.as_str())
                && meta.run_id.as_ref() == Some(&admission.record.run_id)
                && meta.is_supported_version()
        });
        if target_record_exists {
            admission.submitted(&member_id, &job_id, &host).await?;
        }
    }
    Ok(())
}

/// Runs a manifest's queue until it is empty.
///
/// The loop is deliberately simple and re-derived every round: read occupancy
/// from every candidate host, place what fits, poll what is running, repeat.
/// Nothing is cached between rounds except the identity of the jobs already
/// launched, because everything else is a fact about machines that other
/// clients are also using.
///
/// # Errors
///
/// Only for failures that stop the drain entirely — a transport failure on one
/// host makes that host unavailable for the round rather than ending the run.
pub async fn drain(
    client: &JobClient<'_>,
    hosts: &[Host],
    manifest: &Manifest,
    planned: &[PlannedJob],
    options: &DrainOptions,
    observer: &dyn DrainObserver,
) -> Result<DrainReport, JobClientError> {
    drain_with_clock(
        client,
        hosts,
        manifest,
        planned,
        options,
        observer,
        &std::time::Instant::now,
    )
    .await
}

/// [`drain`] with an injected monotonic clock.
///
/// Capacity refresh is time based because a round count silently changes when
/// transport latency or the poll interval changes. Keeping the clock at this
/// seam makes the external-release guarantee testable without sleeping for the
/// production interval.
///
/// # Errors
///
/// Returns [`JobClientError`] only when the drain cannot continue after its
/// bounded placement and observation rounds.
pub async fn drain_with_clock(
    client: &JobClient<'_>,
    hosts: &[Host],
    manifest: &Manifest,
    planned: &[PlannedJob],
    options: &DrainOptions,
    observer: &dyn DrainObserver,
    clock: &(dyn Fn() -> std::time::Instant + Send + Sync),
) -> Result<DrainReport, JobClientError> {
    let effective_environment = crate::env::CapturedEnvironment::capture(&options.env_passthrough);
    drain_with_clock_and_submission_id(
        client,
        hosts,
        manifest,
        planned,
        options,
        observer,
        None,
        None,
        &effective_environment,
        None,
        Vec::new(),
        hosts,
        false,
        clock,
    )
    .await
}

/// Internal drain entry point carrying the stable submission identity used by
/// matrix point retries. The public clock seam remains unchanged for callers
/// and tests that do not need token reconciliation.
#[allow(
    clippy::too_many_arguments,
    reason = "the internal seam keeps injected clock and retry identity explicit"
)]
#[allow(
    clippy::too_many_lines,
    reason = "the drain loop keeps admission, observation bounds, reporting, and termination decisions in one auditable sequence"
)]
async fn drain_with_clock_and_submission_id(
    client: &JobClient<'_>,
    hosts: &[Host],
    manifest: &Manifest,
    planned: &[PlannedJob],
    options: &DrainOptions,
    observer: &dyn DrainObserver,
    submission_id: Option<&str>,
    created_at_ms: Option<u64>,
    effective_environment: &crate::env::CapturedEnvironment,
    mut admission: Option<&mut dyn MatrixAdmission>,
    earlier: Vec<EarlierJob>,
    observation_hosts: &[Host],
    report_earlier: bool,
    clock: &(dyn Fn() -> std::time::Instant + Send + Sync),
) -> Result<DrainReport, JobClientError> {
    let earlier = earlier
        .into_iter()
        .map(|job| ((job.outcome.host.clone(), job.outcome.id.clone()), job))
        .collect();
    let mut state = DrainState {
        queue: planned.iter().collect(),
        in_flight: BTreeMap::new(),
        earlier,
        terminal_holds: BTreeMap::new(),
        quiescing: BTreeMap::new(),
        observation_hosts: observation_hosts.to_vec(),
        coordinated_admission: admission.is_some(),
        report_earlier,
        unavailable_observation_rounds: 0,
        cursor: 0,
        placements: 0,
        report: DrainReport::default(),
    };
    // A non-waiting coordinated drain still needs one attributable poll of
    // earlier held permits, including when the queue is empty. Otherwise the
    // non-waiting exit skips the normal poll that would release a terminal
    // member's permit and preserve its tombstone across target pruning.
    if !options.wait_for_completion && admission.is_some() && state.has_earlier_observation_work() {
        let _ = observe_round(client, options, observer, &mut state, &mut admission).await;
    }
    // Two different kinds of stuck, counted separately because they need
    // different answers.
    //
    // `silent` is a fleet that answered nothing at all — every capacity read
    // and every poll failed. Nothing will improve by asking again forever, and
    // the jobs already launched are fine: they are detached, and a client is
    // not required for them to run. The drain returns and reports them.
    //
    // `barren` is a *reachable* fleet where nothing was placed and nothing
    // finished. That is normal while a long job runs, so it only means
    // something when nothing is in flight either.
    let mut silent_rounds = 0u32;
    let mut barren_rounds = 0u32;

    // The first round always asks: nothing has happened yet, so nothing can
    // have made the question pointless. The deadline independently forces a
    // refresh while this drain has queued work and somebody else's lease may
    // have changed.
    let mut worth_asking = true;
    let mut next_capacity_refresh = clock();
    let mut held = false;
    while !state.queue.is_empty()
        || !state.in_flight.is_empty()
        || state.has_earlier_observation_work()
    {
        let window_reason = if manifest.manifest.window.is_some() {
            let now = options
                .wall_clock
                .map_or_else(jiff::Timestamp::now, |clock| clock());
            manifest
                .manifest
                .window
                .as_ref()
                .and_then(|window| match window.contains(now) {
                    Ok(true) => None,
                    Ok(false) => Some(
                        window
                            .verdict(now)
                            .unwrap_or_else(|error| error.to_string()),
                    ),
                    Err(error) => Some(format!("invalid window: {error}")),
                })
        } else {
            None
        };
        let closed = window_reason.is_some();
        if closed
            && !held
            && let Some(reason) = &window_reason
        {
            observer.held(reason);
        }
        held = closed;
        let refresh_due = clock() >= next_capacity_refresh;
        let (placed, placement_contacts, capacity_read, admission_error) = if closed {
            (0, None, false, None)
        } else {
            place_round(
                client,
                hosts,
                manifest,
                options,
                observer,
                &mut state,
                worth_asking || refresh_due,
                submission_id,
                created_at_ms,
                effective_environment,
                &mut admission,
            )
            .await
        };
        if let Some(error) = admission_error {
            return Err(error);
        }
        if capacity_read {
            next_capacity_refresh = clock()
                .checked_add(options.capacity_refresh_interval)
                .unwrap_or_else(clock);
        }

        if state.in_flight.is_empty()
            && state.queue.is_empty()
            && !state.has_earlier_observation_work()
        {
            break;
        }
        if !options.wait_for_completion {
            if let Some(reason) = &window_reason {
                for job in &state.queue {
                    state.report.unplaced.push((job.index, reason.clone()));
                }
            }
            break;
        }

        let (finished, poll_contacts, observation_unavailable) =
            observe_round(client, options, observer, &mut state, &mut admission).await;

        // Ask again next round if something changed: a placement means the
        // fleet had room and may have more, and a finish is the event that
        // frees a slot. The deadline above adds the external-client case.
        worth_asking = capacity_worth_reading(
            placed,
            finished,
            state.in_flight.is_empty() && !state.has_earlier_observation_work(),
        );

        if !state.in_flight.is_empty() || state.has_earlier_observation_work() {
            if observation_unavailable {
                state.unavailable_observation_rounds += 1;
            } else {
                state.unavailable_observation_rounds = 0;
            }
            if state.unavailable_observation_rounds >= PRIOR_OBSERVATION_ROUNDS_BEFORE_GIVING_UP {
                for job in &state.queue {
                    state.report.unplaced.push((
                        job.index,
                        "capacity-holding jobs could not be observed; their manifest parallelism budget remains reserved"
                            .to_owned(),
                    ));
                }
                break;
            }
        } else {
            state.unavailable_observation_rounds = 0;
        }

        if placed == 0
            && !state.queue.is_empty()
            && state.in_flight.is_empty()
            && state.capacity_used() >= options.max_parallel
            && !state.has_earlier_observation_work()
            && state.has_static_capacity_hold()
        {
            for job in &state.queue {
                state.report.unplaced.push((
                    job.index,
                    "a terminal job still holds the manifest max_parallel budget".to_owned(),
                ));
            }
            break;
        }

        // Only a round that actually reached out can testify to reachability.
        // An earlier draft had the skipped branches report `hosts.len()`, which
        // made a round that contacted nobody look like a healthy one — so the
        // guard below never fired and the drain hung anyway.
        let attempted = placement_contacts.is_some() || poll_contacts.is_some();
        let answered = placement_contacts.unwrap_or(0) + poll_contacts.unwrap_or(0);

        if attempted && answered == 0 {
            silent_rounds += 1;
            // Ten consecutive rounds in which no host answered anything. The
            // launched jobs are detached and unaffected; what is over is this
            // client's ability to watch them, and saying so beats spinning.
            // Requiring `in_flight` to be empty here — as an earlier draft did
            // — meant a drain that lost its fleet mid-run never returned at
            // all, because unobservable jobs never leave `in_flight`.
            if silent_rounds >= SILENT_ROUNDS_BEFORE_GIVING_UP {
                for job in &state.queue {
                    state.report.unplaced.push((
                        job.index,
                        "the fleet stopped answering before this could be placed".to_owned(),
                    ));
                }
                break;
            }
        } else {
            silent_rounds = 0;
        }

        if !closed
            && placed == 0
            && finished == 0
            && answered > 0
            && state.in_flight.is_empty()
            && !state.has_earlier_observation_work()
        {
            barren_rounds += 1;
            // A reachable fleet with nothing running and nothing placeable will
            // not improve on its own: no job is going to finish and free a slot.
            if barren_rounds >= BARREN_ROUNDS_BEFORE_GIVING_UP {
                for job in &state.queue {
                    state
                        .report
                        .unplaced
                        .push((job.index, "no host ever had room for it".to_owned()));
                }
                break;
            }
        } else {
            barren_rounds = 0;
        }

        if options
            .max_placements
            .is_some_and(|cap| state.placements >= cap)
            && state.in_flight.is_empty()
        {
            break;
        }
        if closed
            && finished == 0
            && !state.queue.is_empty()
            && state.in_flight.is_empty()
            && !state.has_earlier_observation_work()
        {
            tokio::time::sleep(IDLE_POLL_INTERVAL).await;
        }
    }

    let mut report = state.report;
    report.running = state.in_flight.into_values().collect();
    if state.report_earlier {
        append_earlier_report(&mut report, state.earlier.into_values());
    }
    Ok(report)
}

/// Places as many queued jobs as the fleet and the parallelism cap allow.
///
/// Returns the number placed, how many hosts answered — or `None` when no host
/// was contacted at all — and whether a capacity snapshot was taken. That
/// distinction is what lets the caller tell "the fleet is full" from "the
/// fleet is gone" and maintain the external refresh deadline.
// One line over the limit for the drain's one loop, which reads top to bottom.
#[allow(clippy::too_many_lines)]
#[allow(
    clippy::too_many_arguments,
    reason = "the round seam keeps injected clock, observer, and retry identity explicit"
)]
async fn place_round(
    client: &JobClient<'_>,
    hosts: &[Host],
    manifest: &Manifest,
    options: &DrainOptions,
    observer: &dyn DrainObserver,
    state: &mut DrainState<'_>,
    worth_asking: bool,
    submission_id: Option<&str>,
    created_at_ms: Option<u64>,
    effective_environment: &crate::env::CapturedEnvironment,
    admission: &mut Option<&mut dyn MatrixAdmission>,
) -> (usize, Option<usize>, bool, Option<JobClientError>) {
    if state.queue.is_empty() || state.capacity_used() >= options.max_parallel {
        // No attempt was made, so this round has nothing to say about whether
        // the fleet is there. `None` is that answer; a number would be a claim.
        return (0, None, false, None);
    }
    if !worth_asking {
        // The previous round placed nothing and nothing finished, so no slot
        // can have been freed by anything this drain did. Asking every host how
        // much room it has would get the same answer it got a second ago — and
        // a twelve-job manifest against a busy fleet asks for hours. A job
        // finishing is what makes the question worth asking again, and the
        // caller passes that in.
        //
        // Deliberately not a claim about reachability either way: this round
        // contacted nobody, so it reports `None` exactly as the branch above
        // does. Another operator freeing a slot is picked up on the next round
        // that has something to say, and `observe_round` still runs, so a drain
        // never stops watching what it launched.
        return (0, None, false, None);
    }
    let policy = manifest.manifest.policy();
    let sampler = options
        .sampler
        .as_ref()
        .filter(|_| manifest.manifest.prefer.is_some() || policy.is_active());
    if let Some(sampler) = sampler {
        sampler.invalidate();
    }
    let mut room = read_placement(client, hosts, sampler.map(std::convert::AsRef::as_ref)).await;
    let seen = Some(room.len());
    let mut placed = 0usize;
    let mut exclusions = Vec::new();
    if policy.is_active() {
        if options.sampler.is_none() {
            exclusions = hosts
                .iter()
                .map(|host| Exclusion {
                    host: host.name.clone(),
                    reason: "no sampler attached".to_owned(),
                })
                .collect();
            room.clear();
        } else {
            for host in hosts {
                if !room.iter().any(|c| c.host.name == host.name) {
                    exclusions.push(Exclusion {
                        host: host.name.clone(),
                        reason: "no telemetry sample".to_owned(),
                    });
                }
            }
            // Host carries no separate user; probe_user is the resolved login
            // account, including SSH configuration and deployment defaults.
            let (admitted, rejected) = admit(&room, &policy, |_| None);
            room = admitted;
            exclusions.extend(rejected);
        }
    }

    // `in_flight` already grows on each placement, so adding `placed` counts
    // every new job twice and halves the effective cap: `max_parallel = 8`
    // placed four. Found by a five-job manifest on a two-slot host placing one.
    while !state.queue.is_empty() && state.capacity_used() < options.max_parallel {
        if options
            .max_placements
            .is_some_and(|cap| state.placements >= cap)
        {
            break;
        }
        let job = state.queue[0];
        // A job's own `on` narrows the candidates before anything else looks at
        // them. Absent an entry the job may go anywhere the manifest's set
        // reaches, which is what every job without an override wants.
        let member_id = format!("matrix:{}", job.index);
        let pinned_host = admission
            .as_ref()
            .and_then(|driver| driver.pinned_host(&member_id));
        let eligible: Vec<Candidate<'_>> = match options.host_sets.get(&job.on) {
            Some(names) => room
                .iter()
                .filter(|candidate| {
                    names.contains(&candidate.host.name)
                        && pinned_host
                            .as_deref()
                            .is_none_or(|pinned| pinned == candidate.host.name)
                })
                .cloned()
                .collect(),
            None => room
                .iter()
                .filter(|candidate| {
                    pinned_host
                        .as_deref()
                        .is_none_or(|pinned| pinned == candidate.host.name)
                })
                .cloned()
                .collect(),
        };
        if !exclusions.is_empty() {
            let reasons = exclusions
                .iter()
                .map(|e| format!("{}: {}", e.host, e.reason))
                .collect::<Vec<_>>()
                .join("\n");
            observer.waiting(job.index, &reasons);
        }
        let Some(host) = choose(job, &eligible, &mut state.cursor, manifest.manifest.prefer) else {
            observer.waiting(
                job.index,
                if eligible.is_empty() && !room.is_empty() {
                    "no host in this job's own `on` set is reachable"
                } else {
                    "no host with a free slot and the required tags"
                },
            );
            break;
        };
        let host_name = host.name.clone();

        // Minted here rather than inside `submit`, because `{job_id}` and the
        // `{tag}` that falls back to it are resolved *now*. Rendering against a
        // placeholder gave every job in a sweep the same string, so a manifest
        // using the documented idiom for collision-free artifact paths had all
        // of its jobs write to one path and overwrite each other.
        let id = match (submission_id, created_at_ms) {
            (Some(submission_id), Some(created_at_ms)) => crate::token::stable_job_id(
                submission_id,
                &format!("matrix:{}", job.index),
                created_at_ms,
            ),
            _ => crate::job::JobId::mint(),
        };
        let rendered = match job.render(manifest, id.as_str(), &host_name) {
            Ok(rendered) => rendered,
            Err(error) => {
                // A template failure is permanent for this job, so it leaves
                // the queue instead of being retried every round.
                state.queue.pop_front();
                state.report.unplaced.push((job.index, error.to_string()));
                continue;
            }
        };

        let mut env = rendered.env;
        // The manifest's own values win: a job that sets a variable explicitly
        // meant that value, and a passthrough silently overriding it would be
        // the configuration reaching past the thing it is configuring.
        effective_environment.apply_to(&mut env);
        let request = SubmitRequest {
            command: rendered.command,
            cwd: rendered.cwd,
            env,
            tag: rendered.tag.clone(),
            manifest_id: Some(manifest.manifest.name.clone()),
            // A matrix point is not a gang rank. The drain loop places the
            // cartesian expansion of a manifest; `launch_gang` is what sets
            // these.
            gang_id: None,
            rank: None,
            axes: job.axes.clone(),
            workflow: None,
            workflow_stage: None,
            workflow_external_work: false,
            run_id: options.run_id.clone(),
            slots: job.slots,
            log_cap_bytes: options.log_cap_bytes,
            allow_degraded: options.allow_degraded,
            max_tenants: options.max_tenants,
            id: Some(id.clone()),
        };
        if let Some(driver) = admission.as_deref_mut() {
            match driver.admit(&member_id, id.as_str(), &host_name).await {
                Ok(true) => {}
                Ok(false) => {
                    observer.waiting(job.index, "the coordinated run concurrency cap is full");
                    break;
                }
                Err(error) => return (placed, seen, true, Some(error)),
            }
        }
        match client.submit_with_origin(host, &request).await {
            Ok((id, origin)) => {
                if let Some(driver) = admission.as_deref_mut()
                    && let Err(error) = driver.submitted(&member_id, id.as_str(), &host_name).await
                {
                    // A target acknowledgement already exists. Keep its
                    // reservation held and stop; the next coordinated retry
                    // will reconcile the stable target identity.
                    let error = match options.run_id.as_ref() {
                        Some(run_id) => JobClientError::AcknowledgedRunProgress {
                            run_id: run_id.clone(),
                            member_id: member_id.clone(),
                            job_id: id.to_string(),
                            host: host_name.clone(),
                            source: Box::new(error),
                        },
                        None => error,
                    };
                    return (placed, seen, true, Some(error));
                }
                state.queue.pop_front();
                state.placements += 1;
                placed += 1;
                if let Some(slot) = room.iter_mut().find(|c| c.host.name == host_name) {
                    slot.free = slot.free.saturating_sub(job.slots);
                }
                let outcome = JobOutcome {
                    index: job.index,
                    id: id.clone(),
                    host: host_name.clone(),
                    tag: rendered.tag,
                    status: JobStatus::Launching,
                    slots: job.slots,
                    placed_at_unix_ms: crate::ring::now_unix_ms(),
                };
                if origin == crate::jobs::SubmitOrigin::Created {
                    observer.placed(&outcome);
                    state.in_flight.insert(id, outcome);
                } else {
                    state.earlier.insert(
                        (host_name, id),
                        EarlierJob {
                            outcome,
                            liveness_uncertain: false,
                            release: Release::Done,
                        },
                    );
                }
            }
            Err(JobClientError::NoCapacity { .. }) => {
                // Another client won the slot between the read and the claim.
                // Exactly what the lease exists for: drop this host for the
                // round and try the next one.
                if let Some(slot) = room.iter_mut().find(|c| c.host.name == host_name) {
                    slot.free = 0;
                }
            }
            Err(error) => {
                state.queue.pop_front();
                state.report.unplaced.push((job.index, error.to_string()));
            }
        }
    }
    (placed, seen, true, None)
}

/// Whether the next round should ask the fleet how much room it has.
///
/// The capacity read is one exec per host and it ran on every round where the
/// queue was non-empty — so a manifest larger than the fleet asked every host
/// how much room it had, once a second, for the length of the longest job, and
/// got the same answer every time. Only two things can change that answer from
/// inside this drain: a placement (the fleet had room, so it may have more) and
/// a finish (the event that frees a slot).
///
/// `in_flight_empty` is the safety rail rather than an optimisation. With
/// nothing running, no finish is coming — only another operator can free a slot
/// — and [`observe_round`] returns without sleeping when there is nothing to
/// observe, so a round that skipped both reads would spin at the speed of the
/// CPU rather than of the fleet.
fn capacity_worth_reading(placed: usize, finished: usize, in_flight_empty: bool) -> bool {
    placed > 0 || finished > 0 || in_flight_empty
}

/// Polls every host once and harvests whatever reached a terminal state.
#[allow(
    clippy::too_many_lines,
    reason = "one observation round batches hosts before applying owned and earlier-job evidence together"
)]
async fn observe_round(
    client: &JobClient<'_>,
    options: &DrainOptions,
    observer: &dyn DrainObserver,
    state: &mut DrainState<'_>,
    admission: &mut Option<&mut dyn MatrixAdmission>,
) -> (usize, Option<usize>, bool) {
    let watch_earlier = state.has_earlier_observation_work();
    if state.in_flight.is_empty() && !watch_earlier {
        // Nothing to watch, so this round says nothing about reachability.
        return (0, None, false);
    }
    tokio::time::sleep(options.poll_interval).await;
    let mut ids_by_host = BTreeMap::<String, std::collections::BTreeSet<JobId>>::new();
    for outcome in state.in_flight.values() {
        ids_by_host
            .entry(outcome.host.clone())
            .or_default()
            .insert(outcome.id.clone());
    }
    if watch_earlier {
        let permits = state.awaits_release();
        for ((host, id), earlier) in &state.earlier {
            if earlier.needs_observation() || (permits && earlier.release.is_watching()) {
                ids_by_host
                    .entry(host.clone())
                    .or_default()
                    .insert(id.clone());
            }
        }
        if permits {
            for (host, id) in state.quiescing.keys() {
                ids_by_host
                    .entry(host.clone())
                    .or_default()
                    .insert(id.clone());
            }
        }
    }

    let mut unavailable = false;
    let mut host_ids = Vec::new();
    for (name, ids) in ids_by_host {
        if let Some(host) = state
            .observation_hosts
            .iter()
            .find(|host| host.name == name)
        {
            host_ids.push((host, ids.into_iter().collect::<Vec<_>>()));
        } else {
            unavailable = true;
        }
    }
    let mut polls = Vec::with_capacity(host_ids.len());
    for (host, ids) in &host_ids {
        polls.push(async { client.poll(host, ids).await });
    }
    let results = crate::fanout::buffered(polls, crate::fanout::DEFAULT_PROBE_CONCURRENCY).await;
    let mut finished = 0usize;
    let mut polled = 0usize;
    for ((host, ids), result) in host_ids.iter().zip(results) {
        let Ok(poll) = result else {
            unavailable = true;
            continue;
        };
        polled += 1;
        let mut seen = std::collections::BTreeSet::new();
        for observation in &poll.jobs {
            if !ids.contains(&observation.id) {
                continue;
            }
            let key = (host.name.clone(), observation.id.clone());
            let own = state.in_flight.contains_key(&observation.id)
                && state
                    .in_flight
                    .get(&observation.id)
                    .is_some_and(|outcome| outcome.host == host.name);
            let prior = state.earlier.contains_key(&key);
            let held = state.quiescing.contains_key(&key);
            if !own && !prior && !held {
                continue;
            }
            seen.insert(observation.id.clone());
            let mut release_failed = false;
            if let Some(driver) = admission.as_deref_mut()
                && let Err(error) = driver
                    .observed(&host.name, &poll.boot_id, observation)
                    .await
            {
                unavailable = true;
                release_failed = true;
                let _ = error;
            }
            // Read after `observed`, which releases the permit on quiescence.
            // The group is not consulted: after `killed` the supervisor
            // releases the slot lease even if a member outlives the kill.
            let release_evidence = (
                observation.liveness_error.is_some()
                    || observation.supervisor_alive
                    || release_failed,
                admission
                    .as_deref()
                    .is_some_and(|driver| driver.holds_permit(observation.id.as_str())),
            );
            if held && let Some(polls) = state.quiescing.get(&key).copied() {
                let (watching, permit) = release_evidence;
                match Release::Watching(polls).next(watching, permit) {
                    Release::Watching(polls) => {
                        state.quiescing.insert(key.clone(), polls);
                    }
                    Release::Held => {
                        state.quiescing.remove(&key);
                        if let Some(done) = state
                            .report
                            .finished
                            .iter()
                            .find(|outcome| outcome.id == observation.id)
                        {
                            state
                                .terminal_holds
                                .insert(observation.id.clone(), done.clone());
                        }
                    }
                    Release::Done => {
                        state.quiescing.remove(&key);
                        finished += 1;
                    }
                }
            }
            if observation.liveness_error.is_some() {
                unavailable = true;
                if prior && let Some(earlier) = state.earlier.get_mut(&key) {
                    let status = observation.reconcile(&poll.boot_id);
                    let update = earlier.update_observation(Some((status, true)), release_evidence);
                    unavailable |= update.unavailable;
                }
                // A diagnostic cannot replace the last attributable status or
                // authorize a finish hook, capacity release, cancellation, or
                // lost-job reclaim, even if reconcile returns terminal raw data.
                continue;
            }
            let status = observation.reconcile(&poll.boot_id);
            if prior && let Some(earlier) = state.earlier.get_mut(&key) {
                let update =
                    earlier.update_observation(Some((status.clone(), false)), release_evidence);
                // A failed reclaim is reported, never fatal and never dropped:
                // the host keeps those slots until a later reclaim succeeds.
                if status == JobStatus::Lost
                    && let Err(error) = client.reclaim_lost(host, &observation.id).await
                {
                    observer.reclaim_failed(&earlier.outcome, &error);
                }
                if update.released {
                    finished += 1;
                }
            }
            if own {
                let done = state.in_flight.get_mut(&observation.id).map(|outcome| {
                    outcome.status = status.clone();
                    outcome.clone()
                });
                if status.is_terminal()
                    && let Some(done) = done
                {
                    state.in_flight.remove(&observation.id);
                    if status == JobStatus::Lost
                        && let Err(error) = client.reclaim_lost(host, &observation.id).await
                    {
                        observer.reclaim_failed(&done, &error);
                    }
                    if status.holds_slots() {
                        state
                            .terminal_holds
                            .insert(observation.id.clone(), done.clone());
                    } else {
                        let (watching, permit) = release_evidence;
                        match Release::Done.next(watching, permit) {
                            Release::Watching(polls) => {
                                state.quiescing.insert(key.clone(), polls);
                            }
                            Release::Held => {
                                state
                                    .terminal_holds
                                    .insert(observation.id.clone(), done.clone());
                            }
                            Release::Done => {}
                        }
                    }
                    observer.finished(&done);
                    state.report.finished.push(done);
                    finished += 1;
                }
            }
        }
        for id in ids {
            if !seen.contains(id) {
                unavailable = true;
            }
        }
    }
    (finished, Some(polled), unavailable)
}

/// Reads free capacity from every host, skipping the ones that do not answer.
///
/// Context warm-up aside, this costs one exec per host.
pub async fn read_capacity<'a>(client: &JobClient<'_>, hosts: &'a [Host]) -> Vec<Candidate<'a>> {
    read_placement(client, hosts, None).await
}

/// Reads capacity and optional telemetry in one framed exchange per host.
///
/// Occupancy remains authoritative. An unreachable host or a strict
/// host with free slots and inconclusive GPU evidence sits out.
/// A fresh cached sample omits its target section; recovery stays fresh.
pub async fn read_placement<'a>(
    client: &JobClient<'_>,
    hosts: &'a [Host],
    sampler: Option<&crate::telemetry::Sampler>,
) -> Vec<Candidate<'a>> {
    let reads: Vec<_> = hosts
        .iter()
        .map(|host| client.placement_read(host, sampler))
        .collect();
    let reads = crate::fanout::buffered(reads, crate::fanout::DEFAULT_PROBE_CONCURRENCY).await;
    let mut observations = Vec::new();
    let mut room = Vec::with_capacity(hosts.len());
    for (host, read) in hosts.iter().zip(reads) {
        if let Some(crate::placement_read::Read { free, sample }) = read {
            if let Some(sample) = &sample {
                observations.push(sample.clone());
            }
            if let Some(free) = free {
                let mut candidate = Candidate::new(host, free);
                candidate.sample = sample;
                room.push(candidate);
            }
        }
    }
    if let Some(sampler) = sampler {
        sampler.record_summary(&observations).await;
    }
    room
}

/// A candidate pool, and which hosts each job-level `on` expression names.
pub type PlacementScope = (
    Vec<Host>,
    BTreeMap<String, std::collections::BTreeSet<String>>,
);

/// Resolves every job-level `on` in a planned set, and widens the pool to
/// match.
///
/// A job may name its own host set, narrower or wider than the manifest's.
/// [`drain`] filters candidates by [`DrainOptions::host_sets`], so a face that
/// leaves that map empty places such a job anywhere the manifest's set reaches
/// — which is the 4.1 class of bug, from the other side. In the core rather
/// than in one face so that the CLI and the MCP server cannot disagree about
/// where a job is allowed to land.
///
/// `manifest_hosts` is what `manifest_expression` already resolved to; jobs
/// inheriting that expression get exactly that set, unresolved again, so an
/// operator's `--on` narrowing holds. Every other expression goes through
/// `hosts_for`, and its hosts join the pool.
///
/// # Errors
///
/// Whatever `hosts_for` returns for an expression it cannot resolve.
pub fn resolve_job_host_sets(
    planned: &[PlannedJob],
    manifest_hosts: &[Host],
    manifest_expression: &str,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, String>,
) -> Result<PlacementScope, String> {
    use std::collections::BTreeSet;

    let mut sets: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut hosts = manifest_hosts.to_vec();

    for expression in planned
        .iter()
        .map(|job| job.on.clone())
        .collect::<BTreeSet<_>>()
    {
        if expression == manifest_expression {
            // The ordinary case, and the one worth not paying for: every job
            // inherits the manifest's set, which is already resolved.
            sets.insert(
                expression,
                manifest_hosts.iter().map(|h| h.name.clone()).collect(),
            );
            continue;
        }
        let resolved = hosts_for(&expression)?;
        sets.insert(
            expression,
            resolved.iter().map(|h| h.name.clone()).collect(),
        );
        for host in resolved {
            if !hosts.iter().any(|h| h.name == host.name) {
                hosts.push(host);
            }
        }
    }
    Ok((hosts, sets))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn coordinated_retry_accepts_only_a_resolved_member_host() {
        let proposed = crate::token::SubmissionMember::new("matrix:0", 0);
        let pinned = crate::token::SubmissionMember::on_host("matrix:0", 0, "alpha");
        assert!(coordinated_members_match(
            std::slice::from_ref(&pinned),
            std::slice::from_ref(&proposed)
        ));

        let another_host = crate::token::SubmissionMember::on_host("matrix:0", 0, "beta");
        assert!(!coordinated_members_match(
            std::slice::from_ref(&another_host),
            std::slice::from_ref(&pinned)
        ));
        let changed_ordinal = crate::token::SubmissionMember::new("matrix:0", 1);
        assert!(!coordinated_members_match(
            std::slice::from_ref(&pinned),
            std::slice::from_ref(&changed_ordinal)
        ));
    }

    #[test]
    fn run_admission_never_replays_a_stale_host_after_another_writer_wins() {
        let permit = crate::run::RunPermit {
            member_id: "member-1".to_owned(),
            job_id: "0123456789abcdef0123456789abcdef".to_owned(),
            host: "alpha".to_owned(),
            state: crate::run::RunPermitState::Reserved,
        };
        let winning = crate::run::RunReserveResult::ExistingIdentical {
            permit: permit.clone(),
        };

        assert!(run_reservation_matches_candidate(&winning, "alpha"));
        assert!(!run_reservation_matches_candidate(&winning, "beta"));
        assert!(!run_reservation_matches_candidate(
            &crate::run::RunReserveResult::ExistingIdentical {
                permit: crate::run::RunPermit {
                    state: crate::run::RunPermitState::Released,
                    ..permit
                },
            },
            "alpha"
        ));
    }

    fn earlier_job(status: JobStatus, liveness_uncertain: bool) -> EarlierJob {
        EarlierJob {
            outcome: JobOutcome {
                index: 0,
                id: JobId::mint(),
                host: "prior".to_owned(),
                tag: None,
                status,
                slots: 1,
                placed_at_unix_ms: 1,
            },
            liveness_uncertain,
            release: Release::Done,
        }
    }

    #[test]
    fn earlier_capacity_counts_slot_holders_and_terminal_liveness_uncertainty() {
        let running = earlier_job(JobStatus::Running, false);
        assert!(running.holds_capacity());
        assert!(running.needs_observation());

        let uncertain_terminal = earlier_job(JobStatus::Exited(0), true);
        assert!(uncertain_terminal.holds_capacity());
        assert!(uncertain_terminal.needs_observation());

        let unkillable = earlier_job(JobStatus::Unkillable, false);
        assert!(unkillable.outcome.status.is_terminal());
        assert!(unkillable.holds_capacity());
        assert!(!unkillable.needs_observation());

        let safely_finished = earlier_job(JobStatus::Exited(0), false);
        assert!(!safely_finished.holds_capacity());
        assert!(!safely_finished.needs_observation());
    }

    #[test]
    fn a_terminal_job_holds_capacity_until_it_releases_what_it_held() {
        // Exit code seen while the supervisor and the run permit remain.
        let mut quiescing = earlier_job(JobStatus::Running, false);
        let exited =
            quiescing.update_observation(Some((JobStatus::Exited(0), false)), (true, true));
        assert!(!exited.released, "an exit code is not quiescence");
        assert!(!exited.unavailable);
        assert!(quiescing.holds_capacity());
        assert!(!quiescing.needs_observation());
        assert_eq!(quiescing.release, Release::Watching(1));

        let queued = job(1, &[]);
        let mut state = DrainState {
            queue: std::collections::VecDeque::from([&queued]),
            in_flight: BTreeMap::new(),
            earlier: BTreeMap::from([(
                ("prior".to_owned(), quiescing.outcome.id.clone()),
                quiescing.clone(),
            )]),
            terminal_holds: BTreeMap::new(),
            quiescing: BTreeMap::new(),
            observation_hosts: Vec::new(),
            coordinated_admission: true,
            report_earlier: false,
            unavailable_observation_rounds: 0,
            cursor: 0,
            placements: 0,
            report: DrainReport::default(),
        };
        assert_eq!(state.capacity_used(), 1);
        assert!(state.has_earlier_observation_work());
        assert!(!state.has_static_capacity_hold());
        // Nothing queued waits on the release, so the drain does not stay.
        state.queue.clear();
        assert!(!state.has_earlier_observation_work());

        let released =
            quiescing.update_observation(Some((JobStatus::Exited(0), false)), (false, false));
        assert!(released.released);
        assert!(!quiescing.holds_capacity());

        // A permit outliving the supervisor (a killed member's group that
        // survived the kill) is a static hold: counted, not waited on.
        let mut lingering = earlier_job(JobStatus::Running, false);
        lingering.update_observation(Some((JobStatus::Killed, false)), (false, true));
        assert_eq!(lingering.release, Release::Held);
        assert!(lingering.holds_capacity());
        state.earlier = BTreeMap::from([(
            ("prior".to_owned(), lingering.outcome.id.clone()),
            lingering,
        )]);
        state.queue.push_back(&queued);
        assert!(!state.has_earlier_observation_work());
        assert!(state.has_static_capacity_hold());

        // A supervisor probe that never settles is watched for a bounded time.
        let mut watching = Release::Done;
        for _ in 0..RELEASE_POLLS_BEFORE_HOLDING {
            watching = watching.next(true, false);
            assert!(watching.is_watching());
        }
        assert_eq!(watching.next(true, false), Release::Held);
        assert_eq!(Release::Held.next(true, false), Release::Held);
        assert_eq!(Release::Held.next(false, false), Release::Done);

        // `unkillable` stays the static hold that ends a drain with a reason.
        let mut unkillable = earlier_job(JobStatus::Running, false);
        unkillable.update_observation(Some((JobStatus::Unkillable, false)), (true, true));
        assert_eq!(unkillable.release, Release::Done);
        assert!(unkillable.holds_capacity());
        assert!(!unkillable.needs_observation());
    }

    #[test]
    fn unavailable_prior_observation_retains_capacity_and_diagnostic_terminal_does_not_release() {
        let mut running = earlier_job(JobStatus::Running, false);
        let missing = running.update_observation(None, (false, false));
        assert!(missing.unavailable);
        assert!(!missing.released);
        assert!(running.holds_capacity());
        assert!(running.needs_observation());

        let mut terminal = earlier_job(JobStatus::Running, false);
        let diagnostic_terminal =
            terminal.update_observation(Some((JobStatus::Exited(0), true)), (false, false));
        assert!(diagnostic_terminal.unavailable);
        assert!(!diagnostic_terminal.released);
        assert!(terminal.holds_capacity());
        assert!(terminal.needs_observation());
        assert_eq!(terminal.outcome.status, JobStatus::Running);
        let mut diagnostic_report = DrainReport::default();
        append_earlier_report(&mut diagnostic_report, [terminal.clone()]);
        assert!(diagnostic_report.finished.is_empty());
        assert_eq!(diagnostic_report.running[0].status, JobStatus::Running);

        let safe_terminal =
            terminal.update_observation(Some((JobStatus::Exited(0), false)), (false, false));
        assert!(!safe_terminal.unavailable);
        assert!(safe_terminal.released);
        assert!(!terminal.holds_capacity());
        assert!(!terminal.needs_observation());

        let mut unkillable = earlier_job(JobStatus::Running, false);
        let unkillable_terminal =
            unkillable.update_observation(Some((JobStatus::Unkillable, false)), (false, false));
        assert!(!unkillable_terminal.unavailable);
        assert!(!unkillable_terminal.released);
        assert!(unkillable.holds_capacity());
        assert!(!unkillable.needs_observation());
    }

    #[tokio::test]
    async fn zero_queue_reports_initial_terminal_uncertainty_without_replaying_work() {
        struct CountCalls(std::sync::atomic::AtomicUsize);

        impl crate::transport::Transport for CountCalls {
            fn exec<'a>(
                &'a self,
                host: &'a Host,
                _command: &'a str,
                _stdin: Option<&'a [u8]>,
            ) -> crate::transport::BoxFuture<
                'a,
                Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
            > {
                Box::pin(async move {
                    self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    Err(crate::transport::TransportError::Unreachable {
                        host: host.name.clone(),
                        message: "zero-queue drain must not call transport".to_owned(),
                    })
                })
            }
        }

        struct Hooks(std::sync::atomic::AtomicUsize);
        impl DrainObserver for Hooks {
            fn placed(&self, _outcome: &JobOutcome) {
                self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }

            fn finished(&self, _outcome: &JobOutcome) {
                self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }

        let transport = CountCalls(std::sync::atomic::AtomicUsize::new(0));
        let client = JobClient::new(&transport);
        let target = host("initial-terminal", &[], 1);
        let earlier = EarlierJob {
            outcome: JobOutcome {
                index: 0,
                id: JobId::mint(),
                host: target.name.clone(),
                tag: None,
                status: JobStatus::Exited(0),
                slots: 1,
                placed_at_unix_ms: 0,
            },
            liveness_uncertain: true,
            release: Release::Done,
        };
        let manifest = Manifest::from_toml(
            "[manifest]\nname = \"initial-terminal\"\non = \"@all\"\n\
             [job]\ncommand = [\"true\"]\n",
        )
        .unwrap();
        let hooks = Hooks(std::sync::atomic::AtomicUsize::new(0));
        let report = drain_with_clock_and_submission_id(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &[],
            &DrainOptions::default(),
            &hooks,
            None,
            None,
            &crate::env::CapturedEnvironment::default(),
            None,
            vec![earlier],
            std::slice::from_ref(&target),
            true,
            &std::time::Instant::now,
        )
        .await
        .unwrap();

        assert_eq!(report.finished.len(), 1, "{report:?}");
        assert_eq!(report.finished[0].status, JobStatus::Exited(0));
        assert!(report.running.is_empty(), "{report:?}");
        assert_eq!(transport.0.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert_eq!(hooks.0.load(std::sync::atomic::Ordering::Relaxed), 0);
    }

    #[test]
    fn drain_capacity_includes_earlier_and_terminal_owned_holds() {
        let earlier = earlier_job(JobStatus::Running, false);
        let earlier_key = (earlier.outcome.host.clone(), earlier.outcome.id.clone());
        let own_terminal = earlier_job(JobStatus::Unkillable, false).outcome;
        let mut in_flight = BTreeMap::new();
        in_flight.insert(
            JobId::mint(),
            earlier_job(JobStatus::Running, false).outcome,
        );
        let state = DrainState {
            queue: std::collections::VecDeque::new(),
            in_flight,
            earlier: BTreeMap::from([(earlier_key, earlier)]),
            terminal_holds: BTreeMap::from([(own_terminal.id.clone(), own_terminal)]),
            quiescing: BTreeMap::new(),
            observation_hosts: Vec::new(),
            coordinated_admission: false,
            report_earlier: false,
            unavailable_observation_rounds: 0,
            cursor: 0,
            placements: 0,
            report: DrainReport::default(),
        };
        assert_eq!(state.capacity_used(), 3);
        assert!(
            !state.has_earlier_observation_work(),
            "a standalone drain does not poll earlier jobs after its queue empties"
        );
        let coordinated = DrainState {
            coordinated_admission: true,
            ..state
        };
        assert!(
            coordinated.has_earlier_observation_work(),
            "a coordinated empty-queue drain observes held earlier permits"
        );
    }

    fn submission_options() -> crate::token::SubmissionOptions {
        crate::token::SubmissionOptions {
            allow_degraded: false,
            drain_to_completion: true,
            max_parallel: 1,
            max_tenants: None,
            retention_days: 0,
            log_cap_bytes: 4096,
            env_passthrough: Vec::new(),
        }
    }

    #[test]
    fn manifest_store_outcomes_are_typed_before_placement() {
        let target = host("authority", &[], 1);
        let definite = manifest_store_error(
            &target,
            "sweep",
            JobClientError::RemoteFailed {
                operation: "manifest store".to_owned(),
                host: target.name.clone(),
                exit: 1,
                stderr: "disk full".to_owned(),
            },
        );
        assert!(matches!(definite, SubmitError::ManifestStore { .. }));
        assert!(definite.to_string().contains("no jobs were launched"));

        let timed_out = manifest_store_error(
            &target,
            "sweep",
            JobClientError::Transport(crate::transport::TransportError::TimedOut {
                host: target.name.clone(),
                timeout_ms: 30_000,
            }),
        );
        assert!(matches!(
            timed_out,
            SubmitError::ManifestStoreIndeterminate { .. }
        ));
        assert!(timed_out.to_string().contains("remains in place"));

        let lost_status = manifest_store_error(
            &target,
            "sweep",
            JobClientError::RemoteFailed {
                operation: "manifest store".to_owned(),
                host: target.name.clone(),
                exit: -1,
                stderr: "the remote command ended without an exit status".to_owned(),
            },
        );
        assert!(matches!(
            lost_status,
            SubmitError::ManifestStoreIndeterminate { .. }
        ));

        let missing_ack = manifest_store_error(
            &target,
            "sweep",
            JobClientError::RemoteFailed {
                operation: "manifest store".to_owned(),
                host: target.name.clone(),
                exit: 1,
                stderr: "the target could not decode the manifest".to_owned(),
            },
        );
        assert!(matches!(
            missing_ack,
            SubmitError::ManifestStoreIndeterminate { .. }
        ));
    }

    fn sampled(host: &Host, free: u32, load: f64, temp: Option<u32>) -> Candidate<'_> {
        let mut sample = crate::telemetry::HostSample {
            host: host.name.clone(),
            reachable: true,
            load: Some([load, load, load]),
            slots: host.slots,
            ..crate::telemetry::HostSample::default()
        };
        if let Some(temp) = temp {
            sample.gpus.push(crate::telemetry::GpuSample {
                index: 0,
                name: "GB10".to_owned(),
                memory_total_mb: None,
                memory_used_mb: None,
                memory: None,
                utilization_pct: 0,
                utilization_unknown: false,
                temperature_c: temp,
                temperature_unknown: false,
                uuid: None,
            });
        }
        Candidate {
            host,
            free,
            sample: Some(sample),
        }
    }

    #[test]
    fn policy_admission_fails_closed_and_exempts_login_users() {
        use crate::telemetry::{HostSample, SessionIdle, SessionSample};
        fn check<'a>(
            candidate: &Candidate<'a>,
            policy: &PlacementPolicy,
        ) -> (Vec<Candidate<'a>>, Vec<Exclusion>) {
            admit(std::slice::from_ref(candidate), policy, |_| {
                Some("configured")
            })
        }
        let host = host("policy", &[], 1);
        let mut candidate = Candidate::new(&host, 1);
        let mut policy = PlacementPolicy {
            min_disk_kib: Some(500),
            unattended: Some(crate::manifest::Unattended { idle_hours: 24 }),
        };
        assert_eq!(
            check(&candidate, &policy).1[0].reason,
            "no telemetry sample"
        );
        assert_eq!(
            check(&candidate, &PlacementPolicy::default()).0,
            vec![candidate.clone()]
        );
        candidate.sample = Some(HostSample {
            reachable: false,
            ..HostSample::default()
        });
        assert_eq!(
            check(&candidate, &policy).1[0].reason,
            "no telemetry sample"
        );
        candidate.sample = Some(HostSample {
            reachable: true,
            probe_user: Some("probe".to_owned()),
            ..HostSample::default()
        });
        assert_eq!(check(&candidate, &policy).1[0].reason, "free disk unknown");
        candidate.sample.as_mut().unwrap().disk_available_kb = Some(499);
        assert_eq!(
            check(&candidate, &policy).1[0].reason,
            "free disk 499 KiB below 500 KiB"
        );
        candidate.sample.as_mut().unwrap().disk_available_kb = Some(500);
        assert!(check(&candidate, &policy).1.is_empty());
        candidate
            .sample
            .as_mut()
            .unwrap()
            .sessions
            .push(SessionSample {
                user: "foreign".to_owned(),
                line: "pts/1".to_owned(),
                idle: SessionIdle::Active,
            });
        assert_eq!(
            check(&candidate, &policy).1[0].reason,
            "session foreign on pts/1 idle ."
        );
        assert_eq!(candidate.sample.as_ref().unwrap().gpu_processes, 0);
        candidate.sample.as_mut().unwrap().sessions[0].idle = SessionIdle::Old;
        assert!(check(&candidate, &policy).1.is_empty());
        policy.unattended.as_mut().unwrap().idle_hours = 0;
        assert!(!check(&candidate, &policy).1.is_empty());
        for user in ["probe", "configured"] {
            candidate.sample.as_mut().unwrap().sessions[0].user = user.to_owned();
            candidate.sample.as_mut().unwrap().sessions[0].idle = SessionIdle::Active;
            assert!(check(&candidate, &policy).1.is_empty());
        }
        candidate.sample.as_mut().unwrap().sessions_error = Some("who unavailable".to_owned());
        assert_eq!(check(&candidate, &policy).1[0].reason, "who unavailable");
        candidate.sample.as_mut().unwrap().sessions_error = None;
        candidate.sample.as_mut().unwrap().probe_user = None;
        assert_eq!(
            check(&candidate, &policy).1[0].reason,
            "session telemetry unknown"
        );
    }

    #[test]
    fn most_disk_prefers_largest_known_figure_but_fill_first_wins() {
        let a = host("a", &[], 2);
        let b = host("b", &[], 2);
        let c = host("c", &[], 2);
        let mut room = vec![
            sampled(&a, 2, 0.0, None),
            sampled(&b, 2, 0.0, None),
            Candidate::new(&c, 2),
        ];
        room[0].sample.as_mut().unwrap().disk_available_kb = Some(100);
        room[1].sample.as_mut().unwrap().disk_available_kb = Some(200);
        assert_eq!(
            choose(&job(1, &[]), &room, &mut 0, Some(Prefer::MostDisk))
                .unwrap()
                .name,
            "b"
        );
        room[0].sample.as_mut().unwrap().disk_available_kb = None;
        assert_eq!(
            choose(&job(1, &[]), &room, &mut 0, Some(Prefer::MostDisk))
                .unwrap()
                .name,
            "b"
        );
        room[2].free = 1;
        assert_eq!(
            choose(&job(1, &[]), &room, &mut 0, Some(Prefer::MostDisk))
                .unwrap()
                .name,
            "c"
        );
    }

    #[test]
    fn recorded_fleet_reproduces_2026_10_18_snapshot() {
        use crate::telemetry::{SessionIdle, SessionSample};

        // Keep the snapshot's queue1..queue10 input order. Its disk figures are
        // rounded, so equal representative values expose the name-sort and
        // cursor tie rule: queue10, queue4, queue2. STATUS reports that same
        // order; PLAN lists the same tied group as queue2, queue4, queue10.
        let fleet = [
            ("queue1", 2_500, 26),
            ("queue2", 3_300, 26),
            ("queue3", 3_200, 28),
            ("queue4", 3_300, 28),
            ("queue5", 198, 26),
            ("queue6", 3_000, 27),
            ("queue7", 564, 27),
            ("queue8", 645, 23),
            ("queue9", 3_200, 28),
            ("queue10", 3_300, 30),
        ];
        let hosts: Vec<_> = fleet
            .iter()
            .map(|(name, _, _)| host(name, &[], 1))
            .collect();
        let old = |user: &str, line: u32| SessionSample {
            user: user.to_owned(),
            line: format!("pts/{line}"),
            idle: SessionIdle::Old,
        };
        let candidates: Vec<_> = hosts
            .iter()
            .enumerate()
            .map(|(index, host)| {
                let (_, disk_gib, temperature_c) = fleet[index];
                let mut candidate = sampled(host, 1, 0.0, Some(temperature_c));
                let sample = candidate.sample.as_mut().unwrap();
                sample.disk_available_kb = Some(disk_gib * 1024 * 1024);
                sample.probe_user = Some("probe".to_owned());
                match index {
                    0 => sample.sessions.push(old("ardan", 4)),
                    4 => {
                        // §7.5 omits queue5's terminal names; these fixture
                        // labels represent its seven aatiyaa and one goodwin sessions.
                        sample
                            .sessions
                            .extend((1..=7).map(|line| old("aatiyaa", line)));
                        sample.sessions.push(old("goodwin", 8));
                    }
                    7 => sample.sessions.push(old("ardan", 2)),
                    _ => {}
                }
                candidate
            })
            .collect();
        let policy = PlacementPolicy {
            min_disk_kib: Some(200 * 1024 * 1024),
            unattended: Some(crate::manifest::Unattended { idle_hours: 8 }),
        };
        let (mut admitted, exclusions) = admit(&candidates, &policy, |_| None);
        assert_eq!(exclusions.len(), 1);
        assert_eq!(exclusions[0].host, "queue5");

        let mut cursor = 0;
        let mut ranking = Vec::new();
        while !admitted.is_empty() {
            let selected = choose(&job(1, &[]), &admitted, &mut cursor, Some(Prefer::MostDisk))
                .unwrap()
                .name
                .clone();
            ranking.push(selected.clone());
            let index = admitted
                .iter()
                .position(|candidate| candidate.host.name == selected)
                .unwrap();
            admitted.remove(index);
        }
        assert_eq!(
            ranking,
            [
                "queue10", "queue4", "queue2", "queue9", "queue3", "queue6", "queue1", "queue8",
                "queue7",
            ]
        );

        let zero_idle_policy = PlacementPolicy {
            unattended: Some(crate::manifest::Unattended { idle_hours: 0 }),
            ..policy
        };
        let (_, zero_idle_exclusions) = admit(&candidates, &zero_idle_policy, |_| None);
        assert_eq!(
            zero_idle_exclusions
                .iter()
                .map(|item| item.host.as_str())
                .collect::<Vec<_>>(),
            vec!["queue1", "queue5", "queue8"]
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn policy_round_requires_sampler_and_reports_each_exclusion() {
        #[derive(Default)]
        struct Waiting(std::sync::Mutex<Vec<String>>);
        impl DrainObserver for Waiting {
            fn waiting(&self, _index: usize, reason: &str) {
                self.0.lock().unwrap().push(reason.to_owned());
            }
        }
        let root = std::env::temp_dir().join(format!("spacedeck-policy-round-{}", JobId::mint()));
        std::fs::create_dir(&root).unwrap();
        let mut target = host("policy", &[], 1);
        target.state_root = Some(root.to_string_lossy().into_owned());
        let transport = crate::transport::LocalTransport::new();
        let client = JobClient::new(&transport);
        let manifest = Manifest::from_toml("[manifest]\nname = 'policy'\non = 'policy'\nmin_disk_avail = '18446744073709551615'\n[job]\ncommand = ['true']").unwrap();
        let planned = manifest.expand(256).unwrap();
        let mut options = DrainOptions {
            wait_for_completion: false,
            ..DrainOptions::default()
        };
        let events = Waiting::default();
        let report = drain(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &options,
            &events,
        )
        .await
        .unwrap();
        assert!(report.running.is_empty());
        assert!(
            events
                .0
                .lock()
                .unwrap()
                .iter()
                .any(|reason| reason == "policy: no sampler attached")
        );
        events.0.lock().unwrap().clear();
        options.sampler = Some(std::sync::Arc::new(crate::telemetry::Sampler::new(
            std::time::Duration::ZERO,
        )));
        let report = drain(
            &client,
            std::slice::from_ref(&target),
            &manifest,
            &planned,
            &options,
            &events,
        )
        .await
        .unwrap();
        assert!(report.running.is_empty());
        assert!(
            events
                .0
                .lock()
                .unwrap()
                .iter()
                .any(|reason| reason.starts_with("policy: free disk ") && reason.contains("below")),
            "{:?}",
            events.0
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn window_holds_once_without_contact_and_open_window_places() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Held(AtomicUsize);
        impl DrainObserver for Held {
            fn held(&self, reason: &str) {
                assert!(reason.contains("Europe/Paris"));
                assert!(reason.contains("opens 22:00"));
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        fn outside() -> jiff::Timestamp {
            "2026-10-18T12:00Z".parse().unwrap()
        }
        fn inside() -> jiff::Timestamp {
            "2026-10-18T21:00Z".parse().unwrap()
        }
        let root = std::env::temp_dir().join(format!("spacedeck-window-{}", JobId::mint()));
        std::fs::create_dir(&root).unwrap();
        let mut target = host("window", &[], 1);
        target.state_root = Some(root.to_string_lossy().into_owned());
        let transport = crate::transport::LocalTransport::new();
        let client = JobClient::new(&transport);
        let manifest = Manifest::from_toml("[manifest]\nname = 'window'\non = 'window'\nwindow = { tz = 'Europe/Paris', open = '22:00', close = '06:00' }\n[job]\ncommand = ['true']").unwrap();
        let planned = manifest.expand(256).unwrap();
        let events = Held(AtomicUsize::new(0));
        let mut options = DrainOptions {
            wall_clock: Some(outside),
            poll_interval: std::time::Duration::from_millis(5),
            log_cap_bytes: 0,
            ..DrainOptions::default()
        };
        // Advance over three idle polls while no target work is running.
        tokio::time::pause();
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_secs(46),
                drain(
                    &client,
                    std::slice::from_ref(&target),
                    &manifest,
                    &planned,
                    &options,
                    &events
                )
            )
            .await
            .is_err()
        );
        assert_eq!(events.0.load(Ordering::Relaxed), 1);
        assert_eq!(
            std::fs::read_dir(&root).unwrap().count(),
            0,
            "closed window contacted target state"
        );
        tokio::time::resume();
        options.wall_clock = Some(inside);
        let report = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            drain(
                &client,
                std::slice::from_ref(&target),
                &manifest,
                &planned,
                &options,
                &events,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(report.finished.len(), 1, "{report:?}");
        assert!(report.unplaced.is_empty());
        assert_eq!(events.0.load(Ordering::Relaxed), 1);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn window_closing_keeps_observing_running_jobs_and_reopens_queue() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        static OPEN: AtomicBool = AtomicBool::new(true);
        struct Events {
            held: AtomicUsize,
            release: std::path::PathBuf,
        }
        impl DrainObserver for Events {
            fn placed(&self, outcome: &JobOutcome) {
                if outcome.index == 0 {
                    OPEN.store(false, Ordering::Relaxed);
                }
            }
            fn held(&self, _reason: &str) {
                self.held.fetch_add(1, Ordering::Relaxed);
                std::fs::write(&self.release, "release").unwrap();
            }
            fn finished(&self, outcome: &JobOutcome) {
                if outcome.index == 0 {
                    OPEN.store(true, Ordering::Relaxed);
                }
            }
        }
        fn wall_clock() -> jiff::Timestamp {
            if OPEN.load(Ordering::Relaxed) {
                "2026-10-18T21:00Z"
            } else {
                "2026-10-19T12:00Z"
            }
            .parse()
            .unwrap()
        }
        let root = std::env::temp_dir().join(format!("spacedeck-window-observe-{}", JobId::mint()));
        std::fs::create_dir(&root).unwrap();
        let release = root.join("release");
        let mut target = host("window", &[], 1);
        target.state_root = Some(root.join("state").to_string_lossy().into_owned());
        let command = format!(
            "while [ ! -e {} ]; do sleep 0.01; done",
            crate::render::sh_quote(&release.to_string_lossy())
        );
        let manifest = Manifest::from_toml(&format!("[manifest]\nname = 'window-observe'\non = 'window'\nwindow = {{ tz = 'Europe/Paris', open = '22:00', close = '06:00' }}\n[matrix]\nseed = [1, 2]\n[job]\ncommand = ['sh', '-c', {}]", serde_json::to_string(&command).unwrap())).unwrap();
        let planned = manifest.expand(256).unwrap();
        let events = Events {
            held: AtomicUsize::new(0),
            release: release.clone(),
        };
        let options = DrainOptions {
            wall_clock: Some(wall_clock),
            max_parallel: 1,
            poll_interval: std::time::Duration::from_millis(5),
            log_cap_bytes: 0,
            ..DrainOptions::default()
        };
        let transport = crate::transport::LocalTransport::new();
        let client = JobClient::new(&transport);
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            drain(
                &client,
                std::slice::from_ref(&target),
                &manifest,
                &planned,
                &options,
                &events,
            ),
        )
        .await;
        std::fs::write(&release, "release").unwrap();
        let report = result.unwrap().unwrap();
        assert_eq!(report.finished.len(), 2, "{report:?}");
        assert_eq!(events.held.load(Ordering::Relaxed), 1);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn the_capacity_read_stops_asking_a_full_fleet_the_same_question() {
        // While jobs run and nothing moves, the answer cannot have changed by
        // anything this drain did.
        assert!(!capacity_worth_reading(0, 0, false));
        // A placement means there was room, so there may be more.
        assert!(capacity_worth_reading(1, 0, false));
        // A finish is the event that frees a slot.
        assert!(capacity_worth_reading(0, 1, false));
        // Nothing in flight: nothing will finish, only another operator can
        // change the answer — and skipping here would spin the loop, because
        // the round that sleeps is the one that has something to observe.
        assert!(capacity_worth_reading(0, 0, true));
    }

    #[test]
    fn a_preference_breaks_a_tie_and_nothing_else() {
        // Two hosts, equal free slots, one running hotter: `coolest` takes
        // the cooler one, and without it the first by name wins as before.
        let hot = host("a", &["gpu"], 2);
        let cool = host("b", &["gpu"], 2);
        let candidates = vec![
            sampled(&hot, 2, 0.5, Some(70)),
            sampled(&cool, 2, 0.5, Some(40)),
        ];
        let mut cursor = 0;
        assert_eq!(
            choose(
                &job(1, &[]),
                &candidates,
                &mut cursor,
                Some(Prefer::Coolest)
            )
            .unwrap()
            .name,
            "b"
        );
        let mut cursor = 0;
        assert_eq!(
            choose(&job(1, &[]), &candidates, &mut cursor, None)
                .unwrap()
                .name,
            "a"
        );
        // Not a constraint: a tighter host still wins on free slots, however
        // hot it is.
        let tighter = host("c", &["gpu"], 2);
        let with_tighter = vec![
            sampled(&hot, 2, 0.5, Some(70)),
            sampled(&cool, 2, 0.5, Some(40)),
            sampled(&tighter, 1, 0.5, Some(90)),
        ];
        let mut cursor = 0;
        assert_eq!(
            choose(
                &job(1, &[]),
                &with_tighter,
                &mut cursor,
                Some(Prefer::Coolest)
            )
            .unwrap()
            .name,
            "c"
        );
    }

    /// A card that reports `[N/A]` for its temperature used to read 0 C, so a
    /// host of such cards was always the coolest.
    #[test]
    fn a_card_without_a_temperature_is_never_the_coolest() {
        let parsed = crate::telemetry::HostSample::parse(
            &host("a", &["gpu"], 2),
            "gpu=0, NVIDIA A100, 81920, 1024, 3, [N/A], GPU-a\ngpu_procs=0\n",
        );
        assert!(parsed.gpus[0].temperature_unknown, "{parsed:?}");
        let unreported = host("a", &["gpu"], 2);
        let warm = host("b", &["gpu"], 2);
        let mut blind = sampled(&unreported, 2, 0.5, None);
        blind.sample = Some(parsed);
        let candidates = vec![blind, sampled(&warm, 2, 0.5, Some(60))];
        let mut cursor = 0;
        assert_eq!(
            choose(
                &job(1, &[]),
                &candidates,
                &mut cursor,
                Some(Prefer::Coolest)
            )
            .unwrap()
            .name,
            "b"
        );
        // The flag is additive: a sample serialised without it reads as known.
        let mut json =
            serde_json::to_value(&candidates[1].sample.as_ref().unwrap().gpus[0]).unwrap();
        assert!(json.get("temperature_unknown").is_none());
        json.as_object_mut().unwrap().remove("temperature_unknown");
        let decoded: crate::telemetry::GpuSample = serde_json::from_value(json).unwrap();
        assert!(!decoded.temperature_unknown);
        let point = crate::ring::Point::of(candidates[0].sample.as_ref().unwrap(), 1);
        assert!(point.gpus[0].temp_unknown);
    }

    #[test]
    fn coolest_on_a_gpu_less_pair_is_least_loaded() {
        let busy = host("a", &[], 2);
        let idle = host("b", &[], 2);
        let candidates = vec![sampled(&busy, 2, 3.0, None), sampled(&idle, 2, 0.1, None)];
        let mut cursor = 0;
        assert_eq!(
            choose(
                &job(1, &[]),
                &candidates,
                &mut cursor,
                Some(Prefer::Coolest)
            )
            .unwrap()
            .name,
            "b"
        );
        let mut cursor = 0;
        assert_eq!(
            choose(
                &job(1, &[]),
                &candidates,
                &mut cursor,
                Some(Prefer::LeastLoaded)
            )
            .unwrap()
            .name,
            "b"
        );
    }

    #[test]
    fn fewest_jobs_reads_the_leases_and_needs_no_sample() {
        // Equal free slots but different sizes: the four-slot host with two
        // free runs two jobs, the two-slot host with two free runs none.
        let big = host("a", &[], 4);
        let small = host("b", &[], 2);
        let candidates = vec![Candidate::new(&big, 2), Candidate::new(&small, 2)];
        let mut cursor = 0;
        assert_eq!(
            choose(
                &job(1, &[]),
                &candidates,
                &mut cursor,
                Some(Prefer::FewestJobs)
            )
            .unwrap()
            .name,
            "b"
        );
        // A host without a sample is still a candidate and sorts last.
        let mut cursor = 0;
        let mixed = vec![Candidate::new(&big, 2), sampled(&small, 2, 5.0, None)];
        assert_eq!(
            choose(&job(1, &[]), &mixed, &mut cursor, Some(Prefer::LeastLoaded))
                .unwrap()
                .name,
            "b"
        );
    }

    #[test]
    fn a_job_s_own_host_set_narrows_the_candidates() {
        // `[job] on` is a per-job override that `expand` resolves onto every
        // planned job, and that placement ignored — so a job saying
        // `on = "edge"` went wherever the *manifest's* set allowed. An existing
        // test asserted the override was carried; nothing acted on it.
        //
        // The filter is applied to the candidate list before `choose` sees it,
        // which is why this exercises the same shape `place_round` builds.
        let a = host("a", &[], 4);
        let b = host("b", &[], 4);
        let room = [Candidate::new(&a, 4), Candidate::new(&b, 4)];
        let job = PlannedJob {
            index: 0,
            axes: BTreeMap::new(),
            slots: 1,
            require: Vec::new(),
            on: "b".to_owned(),
        };

        let allowed: std::collections::BTreeSet<String> = ["b".to_owned()].into_iter().collect();
        let eligible: Vec<Candidate<'_>> = room
            .iter()
            .filter(|c| allowed.contains(&c.host.name))
            .cloned()
            .collect();
        let mut cursor = 0;
        assert_eq!(
            choose(&job, &eligible, &mut cursor, None).map(|h| h.name.as_str()),
            Some("b"),
            "the job went outside its own host set"
        );

        // And a set that matches nothing leaves nothing to choose, rather than
        // silently falling back to the wider list.
        let none: Vec<Candidate<'_>> = room
            .iter()
            .filter(|c| c.host.name == "nowhere")
            .cloned()
            .collect();
        assert!(choose(&job, &none, &mut cursor, None).is_none());
    }

    /// A transport where every exec takes the same, deliberately long time.
    ///
    /// It answers nothing useful — the point is the clock, not the content.
    struct Slow {
        delay: std::time::Duration,
    }

    impl crate::transport::Transport for Slow {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<
            'a,
            Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
        > {
            let delay = self.delay;
            Box::pin(async move {
                tokio::time::sleep(delay).await;
                Err(crate::transport::TransportError::Unreachable {
                    host: host.name.clone(),
                    message: "slow and then silent".to_owned(),
                })
            })
        }
    }

    /// A local job client whose later polls report an explicit per-job
    /// liveness diagnostic. The first poll remains genuine, giving the
    /// scheduler an attributable status to preserve.
    struct TerminalDiagnosticPolls {
        inner: crate::transport::LocalTransport,
        diagnostic_polls: std::sync::atomic::AtomicUsize,
        diagnostic_frames: std::sync::atomic::AtomicUsize,
        cancellations: std::sync::atomic::AtomicUsize,
        reclaims: std::sync::atomic::AtomicUsize,
        first_attributable_id: std::sync::Mutex<Option<JobId>>,
        last_attributable_status: std::sync::Mutex<Option<JobStatus>>,
    }

    impl crate::transport::Transport for TerminalDiagnosticPolls {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            command: &'a str,
            stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<
            'a,
            Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
        > {
            Box::pin(async move {
                use base64::Engine as _;

                let script = command
                    .split_whitespace()
                    .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
                    .and_then(|encoded| {
                        base64::engine::general_purpose::STANDARD
                            .decode(encoded)
                            .ok()
                    })
                    .and_then(|bytes| String::from_utf8(bytes).ok());
                if let Some(script) = &script {
                    if script.contains("op=cancel") {
                        self.cancellations
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    if script.contains("SD_TOMB=") {
                        self.reclaims
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                }
                let mut outcome = self.inner.exec(host, command, stdin).await?;
                if script.is_some_and(|script| script.contains("SD_ANY_UNKNOWN=no")) {
                    let mut captured_baseline = false;
                    if self.first_attributable_id.lock().unwrap().is_none()
                        && let Ok(report) = crate::job::PollReport::parse_complete(&outcome.stdout)
                        && let Some(job) = report.jobs.first()
                        && job.status == JobStatus::Running
                        && job.liveness_error.is_none()
                    {
                        *self.first_attributable_id.lock().unwrap() = Some(job.id.clone());
                        *self.last_attributable_status.lock().unwrap() = Some(job.status.clone());
                        captured_baseline = true;
                    }
                    let diagnostic_round = self
                        .diagnostic_polls
                        .fetch_update(
                            std::sync::atomic::Ordering::Relaxed,
                            std::sync::atomic::Ordering::Relaxed,
                            |round| {
                                (self.first_attributable_id.lock().unwrap().is_some()
                                    && !captured_baseline
                                    && round < 10)
                                    .then_some(round + 1)
                            },
                        )
                        .is_ok();
                    if diagnostic_round {
                        let mut changed = false;
                        let mut stdout = String::new();
                        for line in outcome.stdout.lines() {
                            if let Some(row) = line.strip_prefix("job\t") {
                                let mut fields: Vec<&str> = row.split('\t').collect();
                                if matches!(fields.len(), 10 | 11) {
                                    // A complete poll cannot encode terminal
                                    // status alongside unknown liveness. Keep
                                    // the target's running status and inject a
                                    // valid diagnostic so the scheduler must
                                    // preserve its last attributable status
                                    // while bounding observation attempts.
                                    fields[1] = "running";
                                    fields[9] = "liveness=unknown:missing_process_group_id";
                                    stdout.push_str("job\t");
                                    stdout.push_str(&fields.join("\t"));
                                    stdout.push('\n');
                                    changed = true;
                                    continue;
                                }
                            }
                            stdout.push_str(line);
                            stdout.push('\n');
                        }
                        if changed {
                            outcome.stdout = stdout;
                            outcome.exit = Some(75);
                            self.diagnostic_frames
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                    }
                }
                Ok(outcome)
            })
        }
    }

    #[cfg(target_os = "linux")]
    #[allow(
        clippy::too_many_lines,
        reason = "the diagnostic regression keeps launch, injected observations, safe cleanup, and assertions in order"
    )]
    #[tokio::test]
    async fn repeated_diagnostic_on_owned_job_is_bounded_and_keeps_last_status() {
        use std::sync::atomic::Ordering;

        struct Events {
            placed: std::sync::atomic::AtomicUsize,
            finished: std::sync::atomic::AtomicUsize,
            placed_id: std::sync::Mutex<Option<JobId>>,
        }
        impl DrainObserver for Events {
            fn placed(&self, outcome: &JobOutcome) {
                self.placed.fetch_add(1, Ordering::Relaxed);
                *self.placed_id.lock().unwrap() = Some(outcome.id.clone());
            }
            fn finished(&self, _outcome: &JobOutcome) {
                self.finished.fetch_add(1, Ordering::Relaxed);
            }
        }

        let root = std::env::temp_dir().join(format!(
            "spacedeck-own-terminal-diagnostic-{}-{}",
            std::process::id(),
            JobId::mint().as_str()
        ));
        std::fs::create_dir(&root).unwrap();
        let mut target = host("terminal-diagnostic", &[], 1);
        target.state_root = Some(root.to_string_lossy().into_owned());
        let transport = TerminalDiagnosticPolls {
            inner: crate::transport::LocalTransport::new(),
            diagnostic_polls: std::sync::atomic::AtomicUsize::new(0),
            diagnostic_frames: std::sync::atomic::AtomicUsize::new(0),
            cancellations: std::sync::atomic::AtomicUsize::new(0),
            reclaims: std::sync::atomic::AtomicUsize::new(0),
            first_attributable_id: std::sync::Mutex::new(None),
            last_attributable_status: std::sync::Mutex::new(None),
        };
        let client = JobClient::new(&transport);
        let release_file = root.join("release-payload");
        let command = format!(
            "while [ ! -e {} ]; do sleep 0.01; done",
            crate::render::sh_quote(&release_file.to_string_lossy())
        );
        let manifest_text = format!(
            r#"
[manifest]
name = "terminal-diagnostic"
on = "terminal-diagnostic"

[job]
command = ["sh", "-c", "{command}"]

[matrix]
seed = ["running", "queued"]
"#
        );
        let manifest = Manifest::from_toml(&manifest_text).unwrap();
        let planned = manifest.expand(256).unwrap();
        let options = DrainOptions {
            max_parallel: 1,
            poll_interval: std::time::Duration::from_millis(5),
            capacity_refresh_interval: std::time::Duration::from_millis(5),
            log_cap_bytes: 0,
            ..DrainOptions::default()
        };
        let observer = Events {
            placed: std::sync::atomic::AtomicUsize::new(0),
            finished: std::sync::atomic::AtomicUsize::new(0),
            placed_id: std::sync::Mutex::new(None),
        };
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            drain_with_clock(
                &client,
                std::slice::from_ref(&target),
                &manifest,
                &planned,
                &options,
                &observer,
                &std::time::Instant::now,
            ),
        )
        .await;
        std::fs::write(&release_file, "release\n").unwrap();
        let report = result.ok().and_then(Result::ok);
        let running_id = transport
            .first_attributable_id
            .lock()
            .unwrap()
            .clone()
            .or_else(|| observer.placed_id.lock().unwrap().clone());
        let Some(running_id) = running_id else {
            panic!("the drain did not place an owned job");
        };
        let real_client = JobClient::with_contexts(&transport.inner, client.contexts());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut last_observation = None;
        loop {
            let poll = real_client
                .poll_scoped(
                    &target,
                    std::slice::from_ref(&running_id),
                    crate::launch::PollScope::All,
                )
                .await;
            if let Ok(poll) = poll {
                if let Some(observation) = poll.jobs.iter().find(|job| job.id == running_id) {
                    last_observation = Some((
                        observation.status.to_string(),
                        observation.group_alive,
                        observation.supervisor_alive,
                        observation.liveness_error.clone(),
                    ));
                    if observation.status.is_terminal()
                        && observation.liveness_error.is_none()
                        && !observation.group_alive
                        && !observation.supervisor_alive
                    {
                        break;
                    }
                } else {
                    last_observation = Some(("missing row".to_owned(), false, false, None));
                }
            } else if let Err(error) = poll {
                last_observation = Some((error.to_string(), false, false, None));
            }
            assert!(
                std::time::Instant::now() < deadline,
                "owned payload did not settle cleanly after release: {last_observation:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        std::fs::remove_dir_all(&root).unwrap();
        assert_eq!(transport.diagnostic_polls.load(Ordering::Relaxed), 10);
        assert_eq!(transport.diagnostic_frames.load(Ordering::Relaxed), 10);
        let Some(report) = report else {
            panic!("diagnostic drain did not return within its observation bound");
        };
        assert_eq!(report.finished.len(), 0, "{report:?}");
        assert_eq!(report.running.len(), 1, "{report:?}");
        assert_eq!(report.running[0].status, JobStatus::Running);
        assert_eq!(
            Some(report.running[0].status.clone()),
            transport.last_attributable_status.lock().unwrap().clone()
        );
        assert_eq!(report.unplaced.len(), 1, "{report:?}");
        assert_eq!(observer.placed.load(Ordering::Relaxed), 1);
        assert_eq!(observer.finished.load(Ordering::Relaxed), 0);
        assert_eq!(transport.cancellations.load(Ordering::Relaxed), 0);
        assert_eq!(transport.reclaims.load(Ordering::Relaxed), 0);
    }

    /// A local job client whose polls report every job `lost` and whose lease
    /// reclaim never reaches the target: the shape of a host that answered the
    /// poll and then dropped the connection before the reclaim.
    #[cfg(target_os = "linux")]
    struct LostWithFailingReclaim {
        inner: crate::transport::LocalTransport,
        reclaims: std::sync::atomic::AtomicUsize,
    }

    #[cfg(target_os = "linux")]
    impl crate::transport::Transport for LostWithFailingReclaim {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            command: &'a str,
            stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<
            'a,
            Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
        > {
            Box::pin(async move {
                use base64::Engine as _;

                let script = command
                    .split_whitespace()
                    .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
                    .and_then(|encoded| {
                        base64::engine::general_purpose::STANDARD
                            .decode(encoded)
                            .ok()
                    })
                    .and_then(|bytes| String::from_utf8(bytes).ok())
                    .unwrap_or_default();
                if script.contains("SD_TOMB=") {
                    self.reclaims
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    return Err(crate::transport::TransportError::ExecFailed {
                        host: host.name.clone(),
                        message: "injected reclaim failure".to_owned(),
                    });
                }
                let mut outcome = self.inner.exec(host, command, stdin).await?;
                if script.contains("SD_ANY_UNKNOWN=no") {
                    let mut stdout = String::new();
                    for line in outcome.stdout.lines() {
                        if let Some(row) = line.strip_prefix("job\t") {
                            let mut fields: Vec<&str> = row.split('\t').collect();
                            if matches!(fields.len(), 10 | 11) {
                                // An attributable, terminal `lost`: dead group,
                                // dead supervisor, no liveness diagnostic.
                                fields[1] = "lost";
                                fields[3] = "no,no";
                                fields[9] = "liveness=ok";
                                stdout.push_str("job\t");
                                stdout.push_str(&fields.join("\t"));
                                stdout.push('\n');
                                continue;
                            }
                        }
                        stdout.push_str(line);
                        stdout.push('\n');
                    }
                    outcome.stdout = stdout;
                }
                Ok(outcome)
            })
        }
    }

    /// A reclaim that fails must reach the observer — and through the
    /// recorder, the face's warning sink — rather than vanish into `let _`,
    /// and must not abort the drain or change the job's reported outcome.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    #[allow(
        clippy::too_many_lines,
        reason = "the drain, real-payload settling, cleanup, and observer assertions stay in order"
    )]
    async fn a_failed_lost_job_reclaim_is_reported_and_the_drain_continues() {
        use std::sync::atomic::Ordering;

        #[derive(Default)]
        struct Events {
            finished: std::sync::Mutex<Vec<JobOutcome>>,
            reclaim_failures: std::sync::Mutex<Vec<(JobOutcome, String)>>,
        }
        impl DrainObserver for Events {
            fn finished(&self, outcome: &JobOutcome) {
                self.finished.lock().unwrap().push(outcome.clone());
            }
            fn reclaim_failed(&self, outcome: &JobOutcome, error: &JobClientError) {
                self.reclaim_failures
                    .lock()
                    .unwrap()
                    .push((outcome.clone(), error.to_string()));
            }
        }

        let root = std::env::temp_dir().join(format!(
            "spacedeck-failed-reclaim-{}-{}",
            std::process::id(),
            JobId::mint().as_str()
        ));
        std::fs::create_dir(&root).unwrap();
        let mut target = host("failed-reclaim", &[], 1);
        target.state_root = Some(root.to_string_lossy().into_owned());
        let transport = LostWithFailingReclaim {
            inner: crate::transport::LocalTransport::new(),
            reclaims: std::sync::atomic::AtomicUsize::new(0),
        };
        let client = JobClient::new(&transport);
        let manifest = Manifest::from_toml(
            r#"
[manifest]
name = "failed-reclaim"
on = "failed-reclaim"

[job]
command = ["true"]
"#,
        )
        .unwrap();
        let planned = manifest.expand(256).unwrap();
        let options = DrainOptions {
            max_parallel: 1,
            poll_interval: std::time::Duration::from_millis(5),
            capacity_refresh_interval: std::time::Duration::from_millis(5),
            log_cap_bytes: 0,
            ..DrainOptions::default()
        };
        let events = Events::default();
        let warnings = std::sync::Mutex::new(Vec::<String>::new());
        let warn = |message: &str| warnings.lock().unwrap().push(message.to_owned());
        let recorder = Recorder::for_manifest("failed-reclaim")
            .with_inner(&events)
            .reporting_to(&warn);
        let report = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            drain_with_clock(
                &client,
                std::slice::from_ref(&target),
                &manifest,
                &planned,
                &options,
                &recorder,
                &std::time::Instant::now,
            ),
        )
        .await
        .expect("a failed reclaim must not wedge the drain")
        .expect("a failed reclaim must not abort the drain");

        // The real payload is `true`; let its supervisor finish before the
        // state root goes, observed without the lying transport.
        let id = report.finished[0].id.clone();
        let real_client = JobClient::with_contexts(&transport.inner, client.contexts());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            let settled = real_client
                .poll_scoped(
                    &target,
                    std::slice::from_ref(&id),
                    crate::launch::PollScope::All,
                )
                .await
                .is_ok_and(|poll| {
                    poll.jobs.iter().any(|job| {
                        job.id == id
                            && job.status.is_terminal()
                            && !job.group_alive
                            && !job.supervisor_alive
                    })
                });
            if settled {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "payload did not settle"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        std::fs::remove_dir_all(&root).unwrap();

        assert_eq!(report.finished.len(), 1, "{report:?}");
        assert_eq!(report.finished[0].status, JobStatus::Lost);
        assert!(report.running.is_empty(), "{report:?}");
        assert!(report.unplaced.is_empty(), "{report:?}");
        assert_eq!(events.finished.lock().unwrap().len(), 1);
        assert!(transport.reclaims.load(Ordering::Relaxed) >= 1);
        let failures = events.reclaim_failures.lock().unwrap();
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert_eq!(failures[0].0.id, id);
        assert_eq!(failures[0].0.status, JobStatus::Lost);
        assert!(
            failures[0].1.contains("injected reclaim failure"),
            "{failures:?}"
        );
        let warnings = warnings.lock().unwrap();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(
            warnings[0].contains("could not reclaim")
                && warnings[0].contains(id.as_str())
                && warnings[0].contains("injected reclaim failure"),
            "{warnings:?}"
        );
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    #[tokio::test]
    #[allow(
        clippy::too_many_lines,
        reason = "this regression exercises the complete recovered-origin report and cleanup path"
    )]
    async fn existing_origin_respects_plain_drain_report_policy() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Events {
            placed: AtomicUsize,
            finished: AtomicUsize,
        }
        impl DrainObserver for Events {
            fn placed(&self, _outcome: &JobOutcome) {
                self.placed.fetch_add(1, Ordering::Relaxed);
            }
            fn finished(&self, _outcome: &JobOutcome) {
                self.finished.fetch_add(1, Ordering::Relaxed);
            }
        }

        let root = std::env::temp_dir().join(format!(
            "spacedeck-existing-origin-report-{}-{}",
            std::process::id(),
            JobId::mint().as_str()
        ));
        std::fs::create_dir(&root).unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let mut target = host("existing-origin", &[], 1);
        target.state_root = Some(root.to_string_lossy().into_owned());
        let prepared = prepare_submit(
            r#"
[manifest]
name = "existing-origin-report"
on = "existing-origin"

[job]
command = ["true"]

[matrix]
seed = ["only"]
"#,
            None,
            Some(1),
            &crate::inventory::Limits::default(),
            &|_| Ok(vec![target.clone()]),
        )
        .unwrap();
        let submission_id = "raced-existing-origin";
        let created_at_ms = crate::ring::now_unix_ms();
        let planned = &prepared.planned[0];
        let id = crate::token::stable_job_id(submission_id, "matrix:0", created_at_ms);
        let rendered = planned
            .render(&prepared.manifest, id.as_str(), &target.name)
            .unwrap();
        let transport = crate::transport::LocalTransport::new();
        let client = JobClient::new(&transport);
        client
            .submit(
                &target,
                &SubmitRequest {
                    command: rendered.command,
                    cwd: rendered.cwd,
                    env: rendered.env,
                    tag: rendered.tag,
                    manifest_id: Some(prepared.manifest.manifest.name.clone()),
                    axes: planned.axes.clone(),
                    slots: planned.slots,
                    log_cap_bytes: 0,
                    id: Some(id.clone()),
                    ..SubmitRequest::default()
                },
            )
            .await
            .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !client.status(&target, &id).await.unwrap().is_terminal() {
            assert!(
                std::time::Instant::now() < deadline,
                "concurrent existing job did not reach a terminal state"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        let observer = Events {
            placed: AtomicUsize::new(0),
            finished: AtomicUsize::new(0),
        };
        let options = DrainOptions {
            max_parallel: 1,
            poll_interval: std::time::Duration::from_millis(5),
            capacity_refresh_interval: std::time::Duration::from_millis(5),
            log_cap_bytes: 0,
            ..DrainOptions::default()
        };
        let environment = crate::env::CapturedEnvironment::capture(&[]);
        let report = drain_with_clock_and_submission_id(
            &client,
            &prepared.hosts,
            &prepared.manifest,
            &prepared.planned,
            &options,
            &observer,
            Some(submission_id),
            Some(created_at_ms),
            &environment,
            None,
            Vec::new(),
            &prepared.hosts,
            false,
            &std::time::Instant::now,
        )
        .await
        .unwrap();
        assert!(report.running.is_empty(), "{report:?}");
        assert!(report.finished.is_empty(), "{report:?}");
        assert!(report.unplaced.is_empty(), "{report:?}");
        assert_eq!(observer.placed.load(Ordering::Relaxed), 0);
        assert_eq!(observer.finished.load(Ordering::Relaxed), 0);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let poll = client
                .poll_scoped(
                    &target,
                    std::slice::from_ref(&id),
                    crate::launch::PollScope::All,
                )
                .await
                .unwrap();
            if poll.jobs.iter().any(|observation| {
                observation.id == id
                    && observation.status.is_terminal()
                    && !observation.group_alive
                    && !observation.supervisor_alive
                    && observation.liveness_error.is_none()
            }) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "existing-origin job did not become attributable and quiescent"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        std::fs::remove_dir_all(&root).unwrap();
        assert!(!root.exists(), "owned target root remained after cleanup");
    }

    #[tokio::test]
    async fn a_capacity_read_costs_one_slow_host_and_not_all_of_them() {
        // The drain's own reads used to be serial, so a round cost the sum of
        // every host's latency — and on a fleet with a machine down, that is a
        // full `connect_timeout` per host per round. Eight hosts at 200 ms is
        // 1.6 s serially and one 200 ms wait with a bound of eight.
        let transport = Slow {
            delay: std::time::Duration::from_millis(200),
        };
        let client = JobClient::new(&transport);
        let hosts: Vec<Host> = (0..8).map(|n| host(&format!("h{n}"), &[], 1)).collect();

        let started = std::time::Instant::now();
        let candidates = read_capacity(&client, &hosts).await;
        let elapsed = started.elapsed();

        // Nothing answered, so nothing is a candidate — an unreachable host is
        // not an error here, it is simply not somewhere to place work.
        assert!(candidates.is_empty());
        assert!(
            elapsed < std::time::Duration::from_millis(900),
            "the reads were serial: {elapsed:?} for eight hosts at 200 ms"
        );
    }

    /// A local target whose GPU probe answers as configured, without running
    /// the machine's real `nvidia-smi`.
    struct GpuProbe {
        inner: crate::transport::LocalTransport,
        fails: bool,
    }

    impl crate::transport::Transport for GpuProbe {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            command: &'a str,
            stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<
            'a,
            Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
        > {
            Box::pin(async move {
                use base64::Engine as _;

                let script = command
                    .split_whitespace()
                    .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
                    .and_then(|encoded| {
                        base64::engine::general_purpose::STANDARD
                            .decode(encoded)
                            .ok()
                    })
                    .map(|bytes| String::from_utf8_lossy(&bytes).into_owned());
                let probe = script
                    .as_ref()
                    .is_some_and(|script| script.contains("--query-compute-apps"));
                if !probe {
                    return self.inner.exec(host, command, stdin).await;
                }
                if let Some(rest) = script
                    .as_deref()
                    .and_then(|s| s.split("SD_PLACEMENT_").nth(1))
                {
                    let token: String = rest
                        .chars()
                        .take_while(char::is_ascii_alphanumeric)
                        .collect();
                    let marker = format!("SD_PLACEMENT_{token}");
                    return Ok(crate::transport::ExecOutcome {
                        exit: Some(0),
                        stdout: format!(
                            "{marker} occupancy 0 0 \n{marker} foreign {} 0 \n{marker} readiness 0 0 YWJzZW50Cg==\n{marker} sample_done\n{marker} done\n",
                            i32::from(self.fails)
                        ),
                        ..crate::transport::ExecOutcome::default()
                    });
                }
                Ok(crate::transport::ExecOutcome {
                    exit: Some(if self.fails { 3 } else { 0 }),
                    stderr: if self.fails {
                        "nvidia-smi could not list GPU compute processes".to_owned()
                    } else {
                        String::new()
                    },
                    ..crate::transport::ExecOutcome::default()
                })
            })
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_strict_gpu_host_whose_probe_fails_is_not_a_candidate() {
        // An inconclusive foreign-GPU probe used to leave the lease-based free
        // count in place, so the host that opted into protection received work
        // exactly when it could not be checked.
        let root = std::env::temp_dir().join(format!(
            "spacedeck-strict-gpu-probe-{}-{}",
            std::process::id(),
            JobId::mint().as_str()
        ));
        std::fs::create_dir(&root).unwrap();
        let mut target = host("strict", &[], 1);
        target.state_root = Some(root.to_string_lossy().into_owned());
        target.strict_gpu = true;
        let hosts = [target];

        for (fails, expected) in [(true, None), (false, Some(1))] {
            let transport = GpuProbe {
                inner: crate::transport::LocalTransport::new(),
                fails,
            };
            let client = JobClient::new(&transport);
            let candidates = read_capacity(&client, &hosts).await;
            assert_eq!(
                candidates.first().map(|candidate| candidate.free),
                expected,
                "fails={fails}"
            );
        }
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[allow(
        clippy::too_many_lines,
        reason = "the refresh regression coordinates foreign lease release and the held payload through ordered barriers"
    )]
    #[tokio::test]
    async fn an_external_lease_release_is_seen_while_our_long_job_runs() {
        use std::sync::{Arc, Mutex};

        struct Placed {
            indices: Mutex<Vec<usize>>,
            ids: Mutex<BTreeMap<usize, JobId>>,
            changed: tokio::sync::Notify,
        }

        impl DrainObserver for Placed {
            fn placed(&self, outcome: &JobOutcome) {
                self.indices.lock().unwrap().push(outcome.index);
                self.ids
                    .lock()
                    .unwrap()
                    .insert(outcome.index, outcome.id.clone());
                self.changed.notify_waiters();
            }
        }

        impl Placed {
            fn id(&self, index: usize) -> Option<JobId> {
                self.ids.lock().unwrap().get(&index).cloned()
            }

            async fn wait_for(&self, index: usize, timeout: std::time::Duration) -> bool {
                tokio::time::timeout(timeout, async {
                    loop {
                        let notified = self.changed.notified();
                        if self.indices.lock().unwrap().contains(&index) {
                            return;
                        }
                        notified.await;
                    }
                })
                .await
                .is_ok()
            }
        }

        async fn wait_for_settled(
            client: &JobClient<'_>,
            host: &Host,
            id: &JobId,
            timeout: std::time::Duration,
        ) -> Result<(), String> {
            let deadline = std::time::Instant::now() + timeout;
            loop {
                let poll = client
                    .poll_scoped(
                        host,
                        std::slice::from_ref(id),
                        crate::launch::PollScope::All,
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                if let Some(observation) = poll.jobs.iter().find(|job| &job.id == id)
                    && observation.status.is_terminal()
                    && observation.liveness_error.is_none()
                    && !observation.group_alive
                    && !observation.supervisor_alive
                {
                    return Ok(());
                }
                if std::time::Instant::now() >= deadline {
                    return Err(format!("job {id} did not settle cleanly"));
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }

        let root = std::env::temp_dir().join(format!(
            "spacedeck-capacity-refresh-{}-{}",
            std::process::id(),
            JobId::mint().as_str()
        ));
        std::fs::create_dir(&root).unwrap();
        let host = Host {
            name: "refresh".to_owned(),
            addr: "refresh".to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 2,
            slots_explicit: true,
            strict_gpu: false,
            path: None,
            state_root: Some(root.to_string_lossy().into_owned()),
            mac: None,
        };
        let transport = crate::transport::LocalTransport::new();
        let external = JobClient::new(&transport);
        let held = external
            .submit(
                &host,
                &crate::jobs::SubmitRequest {
                    command: crate::manifest::RenderedCommand::Argv(vec![
                        "sh".to_owned(),
                        "-c".to_owned(),
                        "sleep 30".to_owned(),
                    ]),
                    slots: 1,
                    log_cap_bytes: 0,
                    ..crate::jobs::SubmitRequest::default()
                },
            )
            .await
            .unwrap();

        let release_host = host.clone();
        let release_id = held.clone();
        let release_contexts = external.contexts();
        let own_started = root.join("own-started");
        let own_release = root.join("own-release");
        let observer = Arc::new(Placed {
            indices: Mutex::new(Vec::new()),
            ids: Mutex::new(BTreeMap::new()),
            changed: tokio::sync::Notify::new(),
        });
        let release_observer = Arc::clone(&observer);
        let own_started_by_release = own_started.clone();
        let own_release_by_task = own_release.clone();
        let release = tokio::spawn(async move {
            let transport = crate::transport::LocalTransport::new();
            let client = JobClient::with_contexts(&transport, release_contexts);
            let result: Result<(), String> = async {
                let start_deadline =
                    std::time::Instant::now() + std::time::Duration::from_secs(10);
                while !own_started_by_release.exists() {
                    if std::time::Instant::now() >= start_deadline {
                        return Err("owned payload did not publish its start marker".to_owned());
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }

                client
                    .cancel(&release_host, &release_id, 1)
                    .await
                    .map_err(|error| error.to_string())?;
                wait_for_settled(
                    &client,
                    &release_host,
                    &release_id,
                    std::time::Duration::from_secs(10),
                )
                .await?;

                let capacity_deadline =
                    std::time::Instant::now() + std::time::Duration::from_secs(10);
                loop {
                    let capacity =
                        read_capacity(&client, std::slice::from_ref(&release_host)).await;
                    if capacity.iter().any(|candidate| candidate.free >= 1) {
                        break;
                    }
                    if std::time::Instant::now() >= capacity_deadline {
                        return Err("external lease release did not free one slot".to_owned());
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }

                let own_id = release_observer
                    .id(0)
                    .ok_or_else(|| "owned placement was not observed".to_owned())?;
                let own_poll = client
                    .poll_scoped(
                        &release_host,
                        std::slice::from_ref(&own_id),
                        crate::launch::PollScope::All,
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                let own_observation = own_poll
                    .jobs
                    .iter()
                    .find(|job| job.id == own_id)
                    .ok_or_else(|| "owned job disappeared before its release marker".to_owned())?;
                if own_observation.status != JobStatus::Running
                    || own_observation.liveness_error.is_some()
                    || !own_observation.group_alive
                    || !own_observation.supervisor_alive
                {
                    return Err(format!(
                        "owned job was not still running after external release: {own_observation:?}"
                    ));
                }

                if !release_observer
                    .wait_for(1, std::time::Duration::from_secs(10))
                    .await
                {
                    return Err("queued point was not placed while owned job was held".to_owned());
                }
                if own_release_by_task.exists() {
                    return Err("owned payload was released before queued placement".to_owned());
                }
                Ok(())
            }
            .await;

            if result.is_err() {
                let cleanup = client.cancel(&release_host, &release_id, 1).await;
                if let Err(error) = cleanup {
                    let _ = std::fs::write(&own_release_by_task, "release\n");
                    return Err(format!("could not clean up external job: {error}"));
                }
                if let Err(error) = wait_for_settled(
                    &client,
                    &release_host,
                    &release_id,
                    std::time::Duration::from_secs(10),
                )
                .await
                {
                    let _ = std::fs::write(&own_release_by_task, "release\n");
                    return Err(format!("external job cleanup uncertain: {error}"));
                }
            }
            std::fs::write(&own_release_by_task, "release\n").map_err(|error| error.to_string())?;
            result
        });

        let manifest_text = r#"
[manifest]
name = "external-refresh"
on = "refresh"

[matrix]
seed = ["own", "queued"]

[job]
command = ["sh", "-c", "if [ \"{seed}\" = own ]; then : > __OWN_STARTED__; while [ ! -e __OWN_RELEASE__ ]; do sleep 0.01; done; else true; fi"]
"#
        .replace(
            "__OWN_STARTED__",
            &crate::render::sh_quote(&own_started.to_string_lossy()),
        )
        .replace(
            "__OWN_RELEASE__",
            &crate::render::sh_quote(&own_release.to_string_lossy()),
        );
        let manifest = Manifest::from_toml(&manifest_text).unwrap();
        let planned = manifest.expand(256).unwrap();
        let options = DrainOptions {
            max_parallel: 2,
            poll_interval: std::time::Duration::from_millis(20),
            capacity_refresh_interval: std::time::Duration::from_millis(50),
            log_cap_bytes: 0,
            ..DrainOptions::default()
        };
        let client = JobClient::new(&transport);
        let report = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            drain_with_clock(
                &client,
                std::slice::from_ref(&host),
                &manifest,
                &planned,
                &options,
                observer.as_ref(),
                &std::time::Instant::now,
            ),
        )
        .await
        .expect("capacity refresh drain timed out")
        .unwrap();
        release
            .await
            .expect("external release task panicked")
            .unwrap();

        assert!(report.unplaced.is_empty(), "{:?}", report.unplaced);
        assert_eq!(report.finished.len(), 2, "{report:?}");
        assert_eq!(*observer.indices.lock().unwrap(), vec![0, 1]);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn observation_batches_owned_and_earlier_jobs_once_per_host() {
        struct CountPolls(std::sync::atomic::AtomicUsize);

        impl crate::transport::Transport for CountPolls {
            fn exec<'a>(
                &'a self,
                host: &'a Host,
                _command: &'a str,
                _stdin: Option<&'a [u8]>,
            ) -> crate::transport::BoxFuture<
                'a,
                Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
            > {
                Box::pin(async move {
                    self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    Err(crate::transport::TransportError::Unreachable {
                        host: host.name.clone(),
                        message: "counting poll transport".to_owned(),
                    })
                })
            }
        }

        let transport = CountPolls(std::sync::atomic::AtomicUsize::new(0));
        let client = JobClient::new(&transport);
        let target = host("batch", &[], 2);
        let owned_id = JobId::mint();
        let earlier_id = JobId::mint();
        let owned = JobOutcome {
            index: 0,
            id: owned_id.clone(),
            host: target.name.clone(),
            tag: Some("owned".to_owned()),
            status: JobStatus::Running,
            slots: 1,
            placed_at_unix_ms: 0,
        };
        let earlier = EarlierJob {
            outcome: JobOutcome {
                index: usize::MAX,
                id: earlier_id.clone(),
                host: target.name.clone(),
                tag: Some("earlier".to_owned()),
                status: JobStatus::Running,
                slots: 1,
                placed_at_unix_ms: 0,
            },
            liveness_uncertain: false,
            release: Release::Done,
        };
        let queued = job(1, &[]);
        let mut state = DrainState {
            queue: std::collections::VecDeque::from([&queued]),
            in_flight: BTreeMap::from([(owned_id, owned)]),
            earlier: BTreeMap::from([((target.name.clone(), earlier_id), earlier)]),
            terminal_holds: BTreeMap::new(),
            quiescing: BTreeMap::new(),
            observation_hosts: vec![target],
            coordinated_admission: false,
            report_earlier: false,
            unavailable_observation_rounds: 0,
            cursor: 0,
            placements: 1,
            report: DrainReport::default(),
        };
        let options = DrainOptions {
            poll_interval: std::time::Duration::ZERO,
            ..DrainOptions::default()
        };

        let mut admission = None;
        let (_, polled, unavailable) = observe_round(
            &client,
            &options,
            &SilentObserver,
            &mut state,
            &mut admission,
        )
        .await;

        assert_eq!(transport.0.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(polled, Some(0));
        assert!(unavailable);
    }

    fn host(name: &str, tags: &[&str], slots: u32) -> Host {
        Host {
            name: name.to_owned(),
            addr: name.to_owned(),
            local: false,
            peer_addr: None,
            tags: tags.iter().map(|t| (*t).to_owned()).collect(),
            gpus: 0,
            slots,
            slots_explicit: true,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
        }
    }

    fn job(slots: u32, require: &[&str]) -> PlannedJob {
        PlannedJob {
            index: 0,
            axes: BTreeMap::new(),
            slots,
            require: require.iter().map(|t| (*t).to_owned()).collect(),
            on: "@all".to_owned(),
        }
    }

    #[test]
    fn placement_fills_the_tightest_host_that_still_fits() {
        let a = host("a", &[], 4);
        let b = host("b", &[], 4);
        let candidates = vec![Candidate::new(&a, 4), Candidate::new(&b, 1)];
        let mut cursor = 0;
        // Fill-first: `b` has one slot left and the job needs one, so it goes
        // there and `a` stays whole for a job that needs more.
        assert_eq!(
            choose(&job(1, &[]), &candidates, &mut cursor, None)
                .unwrap()
                .name,
            "b"
        );
    }

    #[test]
    fn a_job_that_does_not_fit_the_tightest_host_goes_to_the_next() {
        let a = host("a", &[], 4);
        let b = host("b", &[], 4);
        let candidates = vec![Candidate::new(&a, 4), Candidate::new(&b, 1)];
        let mut cursor = 0;
        assert_eq!(
            choose(&job(2, &[]), &candidates, &mut cursor, None)
                .unwrap()
                .name,
            "a"
        );
    }

    #[test]
    fn ties_rotate_so_an_empty_fleet_does_not_pile_onto_one_host() {
        let a = host("a", &[], 4);
        let b = host("b", &[], 4);
        let c = host("c", &[], 4);
        let candidates = vec![
            Candidate::new(&a, 4),
            Candidate::new(&b, 4),
            Candidate::new(&c, 4),
        ];
        let mut cursor = 0;
        let picks: Vec<String> = (0..4)
            .map(|_| {
                choose(&job(1, &[]), &candidates, &mut cursor, None)
                    .unwrap()
                    .name
                    .clone()
            })
            .collect();
        assert_eq!(picks, vec!["a", "b", "c", "a"]);
    }

    #[test]
    fn tag_constraints_exclude_hosts_that_lack_them() {
        let cpu = host("cpu", &[], 4);
        let gpu = host("gpu", &["gpu"], 4);
        let candidates = vec![Candidate::new(&cpu, 4), Candidate::new(&gpu, 4)];
        let mut cursor = 0;
        assert_eq!(
            choose(&job(1, &["gpu"]), &candidates, &mut cursor, None)
                .unwrap()
                .name,
            "gpu"
        );
        assert!(choose(&job(1, &["aarch64"]), &candidates, &mut cursor, None).is_none());
    }

    #[test]
    fn a_full_fleet_places_nothing_rather_than_overcommitting() {
        let a = host("a", &[], 1);
        let candidates = vec![Candidate::new(&a, 0)];
        let mut cursor = 0;
        assert!(choose(&job(1, &[]), &candidates, &mut cursor, None).is_none());
    }

    #[test]
    fn a_zero_slot_tenant_fits_a_full_host() {
        // A coordinator occupies no slot, so a full GPU host is still a
        // legitimate home for it (the CPU tenants).
        let a = host("a", &[], 1);
        let candidates = vec![Candidate::new(&a, 0)];
        let mut cursor = 0;
        assert_eq!(
            choose(&job(0, &[]), &candidates, &mut cursor, None)
                .unwrap()
                .name,
            "a"
        );
    }

    #[test]
    fn the_order_does_not_depend_on_inventory_iteration_order() {
        // `--plan` has to print the same placement twice, or it is not a plan.
        let a = host("a", &[], 4);
        let b = host("b", &[], 4);
        let forward = vec![Candidate::new(&a, 2), Candidate::new(&b, 2)];
        let backward = vec![Candidate::new(&b, 2), Candidate::new(&a, 2)];
        let mut one = 0;
        let mut two = 0;
        assert_eq!(
            choose(&job(1, &[]), &forward, &mut one, None).unwrap().name,
            choose(&job(1, &[]), &backward, &mut two, None)
                .unwrap()
                .name
        );
    }

    #[test]
    fn a_drain_report_counts_success_and_failure_separately() {
        let outcome = |status| JobOutcome {
            index: 0,
            id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            host: "a".to_owned(),
            tag: None,
            status,
            slots: 1,
            placed_at_unix_ms: 0,
        };
        let report = DrainReport {
            finished: vec![
                outcome(JobStatus::Exited(0)),
                outcome(JobStatus::Exited(1)),
                outcome(JobStatus::Killed),
                outcome(JobStatus::Lost),
            ],
            ..DrainReport::default()
        };
        assert_eq!(report.succeeded(), 1);
        assert_eq!(report.failed(), 3);
    }

    /// A three-point manifest over two hosts, as a submit reads it.
    const MANIFEST: &str = r#"
[manifest]
name = "sweep"
on = "edge"

[job]
command = ["true"]

[matrix]
seed = ["1", "2", "3"]
"#;

    fn two_hosts() -> Vec<Host> {
        vec![host("edge", &[], 4), host("relay01", &[], 4)]
    }

    /// The bug this pins sends work to the wrong machine: an `--on` override
    /// applied beside the manifest rather than to it widens the candidate list
    /// and is then filtered straight back out by the job's own copy of `on`,
    /// so the plan names one host and the job runs on another.
    #[test]
    fn an_override_reaches_the_manifest_before_expansion() {
        let prepared = prepare_submit(
            MANIFEST,
            Some("relay01"),
            None,
            &crate::inventory::Limits::default(),
            &|expression| {
                assert_eq!(expression, "relay01", "nothing should resolve the old set");
                Ok(vec![host("relay01", &[], 4)])
            },
        )
        .unwrap();
        assert_eq!(prepared.expression, "relay01");
        assert_eq!(prepared.manifest.manifest.on, "relay01");
        assert!(
            prepared.planned.iter().all(|job| job.on == "relay01"),
            "every planned job carries the override, so the scheduler agrees with the plan"
        );
        assert_eq!(prepared.planned.len(), 3);
        // And the stored copy carries it too. `resume` takes its host set from
        // the text a target holds, so a submit narrowed to one machine that
        // stored the manifest's original expression would be resumed across
        // every machine that expression matches.
        let stored = Manifest::from_toml(&prepared.text).unwrap();
        assert_eq!(stored.manifest.on, "relay01");

        // Nothing overridden, nothing rewritten: the bytes that were read are
        // the bytes that are stored, comments included.
        let untouched = prepare_submit(
            MANIFEST,
            None,
            None,
            &crate::inventory::Limits::default(),
            &|_| Ok(two_hosts()),
        )
        .unwrap();
        assert_eq!(untouched.text, MANIFEST);
    }

    /// A manifest may lower the configured cap and never raise it: a
    /// blast-radius limit a submitted file can widen is not a limit.
    #[test]
    fn a_manifest_cannot_raise_the_configured_parallelism_cap() {
        let limits = crate::inventory::Limits {
            max_running_per_manifest: 2,
            ..crate::inventory::Limits::default()
        };
        let text = MANIFEST.replace("[job]", "max_parallel = 64\n\n[job]");
        let prepared = prepare_submit(&text, None, None, &limits, &|_| Ok(two_hosts())).unwrap();
        assert_eq!(prepared.max_parallel, 2);

        // And the caller's own request is capped the same way.
        let prepared =
            prepare_submit(MANIFEST, None, Some(99), &limits, &|_| Ok(two_hosts())).unwrap();
        assert_eq!(prepared.max_parallel, 2);

        // Lowering works, which is the half that has to keep working.
        let text = MANIFEST.replace("[job]", "max_parallel = 1\n\n[job]");
        let prepared = prepare_submit(&text, None, None, &limits, &|_| Ok(two_hosts())).unwrap();
        assert_eq!(prepared.max_parallel, 1);
    }

    #[test]
    fn a_narrowed_submit_stores_the_manifest_that_ran_and_not_the_one_it_came_from() {
        let limits = crate::inventory::Limits::default();
        let axes = vec![(
            "seed".to_owned(),
            vec![crate::manifest::AxisValue::Str("2".to_owned())],
        )];
        let prepared =
            prepare_submit_with(MANIFEST, None, &axes, None, &limits, &|_| Ok(two_hosts()))
                .unwrap();
        assert_eq!(prepared.planned.len(), 1);

        // The stored copy is what `resume` reads from a target. If it
        // were the original, resuming a one-seed run would place the other two
        // seeds — work nobody asked for, from a manifest nobody submitted.
        let stored = Manifest::from_toml(&prepared.text).unwrap();
        assert_eq!(stored.matrix["seed"].len(), 1);

        // An axis this manifest does not have is refused rather than added.
        let bogus = vec![("seeds".to_owned(), vec![crate::manifest::AxisValue::Int(2)])];
        let error =
            prepare_submit_with(MANIFEST, None, &bogus, None, &limits, &|_| Ok(two_hosts()))
                .unwrap_err();
        assert!(format!("{error}").contains("no axis \"seeds\""), "{error}");
    }

    #[test]
    fn retry_candidates_preserve_the_original_order_and_current_intersection() {
        let record = crate::token::SubmissionRecord::new_with_candidates(
            "a".repeat(64),
            "sweep",
            crate::manifest::ManifestKind::Matrix,
            "b".repeat(64),
            1_725_000_000_123,
            submission_options(),
            vec!["b".to_owned(), "a".to_owned()],
            vec![crate::token::SubmissionMember::new("matrix:0", 0)],
        )
        .unwrap();
        let original = vec![host("b", &[], 1), host("a", &[], 1)];
        let current = vec![host("a", &[], 1), host("b", &[], 1)];
        let retry = retry_submission_hosts(&record, original, &current, true).unwrap();
        assert_eq!(
            retry
                .iter()
                .map(|host| host.name.as_str())
                .collect::<Vec<_>>(),
            ["b", "a"],
            "reordering the current inventory must not change the immutable candidate order"
        );

        let disjoint = vec![host("c", &[], 1)];
        let error = retry_submission_hosts(
            &record,
            vec![host("b", &[], 1), host("a", &[], 1)],
            &disjoint,
            true,
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("no host in common with the immutable submission candidates"),
            "{error}"
        );
    }

    #[test]
    fn submission_snapshot_backend_changes_refuse_before_retry_side_effects() {
        let ssh = crate::token::SubmissionCandidateHost::new(
            "edge",
            "edge.example.test",
            "machine-edge",
            "/home/user/.local/state/spacedeck/machine-edge",
        )
        .unwrap();
        let local = ssh
            .clone()
            .with_local_identity(crate::inventory::LocalIdentity {
                uid: 1000,
                hostname: "edge-kernel".to_owned(),
            })
            .unwrap();

        assert!(submission_candidate_identities_match(
            std::slice::from_ref(&ssh),
            std::slice::from_ref(&ssh)
        ));
        assert!(!submission_candidate_identities_match(
            std::slice::from_ref(&ssh),
            std::slice::from_ref(&local)
        ));
        assert!(!submission_candidate_identities_match(
            std::slice::from_ref(&local),
            std::slice::from_ref(&ssh)
        ));
        assert!(!submission_candidate_identities_match(
            &[],
            std::slice::from_ref(&local)
        ));

        let mut changed_endpoint = ssh.clone();
        changed_endpoint.addr = "replacement.example.test".to_owned();
        assert!(!submission_candidate_identities_match(
            std::slice::from_ref(&ssh),
            std::slice::from_ref(&changed_endpoint)
        ));
    }

    #[cfg(feature = "system")]
    #[test]
    fn local_snapshot_rejects_a_fixture_transport_without_approval_identity() {
        let mut host = host("local", &[], 1);
        host.local = true;
        let transport = crate::transport::LocalTransport::new();
        let client = JobClient::new(&transport);
        let error = submission_local_identity(&client, &host).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("no local transport approval identity"),
            "{error}"
        );
    }

    #[test]
    fn an_unlaunched_pinned_matrix_member_is_reported_when_narrowed_away() {
        let mut record = crate::token::SubmissionRecord::new_with_candidates(
            "a".repeat(64),
            "sweep",
            crate::manifest::ManifestKind::Matrix,
            "b".repeat(64),
            1_725_000_000_123,
            submission_options(),
            vec!["a".to_owned(), "b".to_owned()],
            vec![crate::token::SubmissionMember::new("matrix:0", 0)],
        )
        .unwrap();
        record.mark_hook_running().unwrap();
        record.mark_hook_completed().unwrap();
        record
            .mark_member_admitted("matrix:0", "a", &["a".to_owned(), "b".to_owned()])
            .unwrap();

        let manifest = crate::manifest::Manifest::from_toml(
            r#"
[manifest]
name = "sweep"
on = "@all"
[job]
command = ["true"]
"#,
        )
        .unwrap();
        let mut host_sets = BTreeMap::new();
        host_sets.insert("@all".to_owned(), ["b".to_owned()].into_iter().collect());
        let prepared = Prepared {
            manifest,
            planned: vec![PlannedJob {
                index: 0,
                axes: BTreeMap::new(),
                slots: 1,
                require: Vec::new(),
                on: "@all".to_owned(),
            }],
            hosts: vec![host("b", &[], 1)],
            host_sets,
            expression: "@all".to_owned(),
            max_parallel: 1,
            text: String::new(),
            limits: crate::inventory::Limits::default(),
        };
        let (remaining, unplaced) =
            narrow_matrix_retry(&record, &prepared, prepared.planned.clone()).unwrap();
        assert!(remaining.is_empty());
        assert_eq!(unplaced.len(), 1);
        assert_eq!(unplaced[0].0, 0);
        assert!(unplaced[0].1.contains("outside the current host selection"));

        // A recovered launch is already accounted for and must not become an
        // unplaced point merely because the current selection leaves its pin
        // out. Recovery removes it before this helper normally runs; this
        // direct input keeps the invariant explicit at the seam.
        let mut launched = record;
        launched.mark_member_launched("matrix:0").unwrap();
        let (remaining, unplaced) =
            narrow_matrix_retry(&launched, &prepared, prepared.planned.clone()).unwrap();
        assert!(remaining.is_empty());
        assert!(unplaced.is_empty());
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    #[tokio::test]
    async fn an_inventory_alias_remap_is_refused_during_retry_probe() {
        let root = std::env::temp_dir().join(format!(
            "spacedeck-alias-remap-{}-{}",
            std::process::id(),
            crate::ring::now_unix_ms()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let mut original = host("alias", &[], 1);
        original.addr = "alias.example.test".to_owned();
        original.state_root = Some(root.to_string_lossy().into_owned());
        let transport = crate::transport::LocalTransport::new();
        let client = crate::jobs::JobClient::new(&transport);
        let identities = capture_submission_host_identities(&client, &[original.clone()])
            .await
            .unwrap();
        let record = crate::token::SubmissionRecord::new_with_candidates_and_identities(
            "a".repeat(64),
            "sweep",
            crate::manifest::ManifestKind::Matrix,
            "b".repeat(64),
            1_725_000_000_123,
            submission_options(),
            vec!["alias".to_owned()],
            identities,
            vec![crate::token::SubmissionMember::new("matrix:0", 0)],
        )
        .unwrap();
        let mut replacement = original;
        replacement.addr = "replacement.example.test".to_owned();
        let error = submission_candidate_hosts(&client, &record, &[replacement])
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("different target identity"),
            "{error}"
        );
        let _ = std::fs::remove_dir_all(root);
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    async fn await_quiescent_job(
        client: &JobClient<'_>,
        target: &Host,
        id: &JobId,
    ) -> crate::job::JobObservation {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let poll = client
                .poll_scoped(
                    target,
                    std::slice::from_ref(id),
                    crate::launch::PollScope::All,
                )
                .await
                .unwrap();
            if let Some(observation) = poll.jobs.iter().find(|observation| {
                observation.id == *id
                    && observation.status.is_terminal()
                    && !observation.group_alive
                    && !observation.supervisor_alive
                    && observation.liveness_error.is_none()
                    && observation.run_id_error.is_none()
            }) {
                return observation.clone();
            }
            assert!(
                std::time::Instant::now() < deadline,
                "job {id} did not reach attributable terminal quiescence"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    fn backdate_ended(state_root: &std::path::Path, id: &JobId) {
        let ended = state_root.join("jobs").join(id.as_str()).join("ended");
        let file = std::fs::OpenOptions::new().write(true).open(ended).unwrap();
        let old = std::time::SystemTime::now()
            .checked_sub(std::time::Duration::from_secs(2 * 24 * 60 * 60))
            .unwrap();
        file.set_times(std::fs::FileTimes::new().set_modified(old))
            .unwrap();
    }

    /// The real local host transport, counting run-sidecar CAS commands.
    #[cfg(all(feature = "system", target_os = "linux"))]
    ///
    /// When armed, the next CAS first finds its sidecar one revision ahead of
    /// what the caller read, exactly as if another writer had won the flock.
    struct CountRunCas {
        inner: crate::local::HostTransport,
        cas: std::sync::atomic::AtomicUsize,
        conflict_once: std::sync::Mutex<Option<std::path::PathBuf>>,
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    impl crate::transport::Transport for CountRunCas {
        fn approval_identity(
            &self,
            host: &Host,
        ) -> Result<serde_json::Value, crate::transport::TransportError> {
            self.inner.approval_identity(host)
        }

        fn wire_command_for<'a>(
            &'a self,
            host: &'a Host,
            wire: &'a crate::render::WireCommand,
        ) -> crate::transport::BoxFuture<
            'a,
            Result<crate::render::WireCommand, crate::transport::TransportError>,
        > {
            self.inner.wire_command_for(host, wire)
        }

        fn exec<'a>(
            &'a self,
            host: &'a Host,
            command: &'a str,
            stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<
            'a,
            Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
        > {
            if FailProgressAfterTargetAck::is_run_cas(command) {
                self.cas.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if let Some(path) = self.conflict_once.lock().unwrap().take() {
                    let mut competing =
                        crate::run::RunRecord::decode(&std::fs::read(&path).unwrap()).unwrap();
                    competing.revision += 1;
                    std::fs::write(&path, competing.encode().unwrap()).unwrap();
                }
            }
            self.inner.exec(host, command, stdin)
        }
    }

    /// Coordinated prune releases every quiescent held permit of one run in a
    /// single sidecar CAS — one revision, one target round trip — rather than
    /// one CAS per member, and still prunes exactly those members.
    #[cfg(all(feature = "system", target_os = "linux"))]
    #[tokio::test]
    async fn coordinated_prune_releases_one_run_s_members_in_one_cas() {
        assert_prune_releases_run_members_together(false).await;
    }

    /// A competing writer between read and CAS costs one more CAS for the
    /// whole run, restaged from a reread record and one batched re-poll.
    #[cfg(all(feature = "system", target_os = "linux"))]
    #[tokio::test]
    async fn coordinated_prune_retries_a_conflicted_run_release_as_one_cas() {
        assert_prune_releases_run_members_together(true).await;
    }

    /// Every regular file under `root`, symlinks not followed.
    #[cfg(all(feature = "system", target_os = "linux"))]
    fn walk_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
        let mut files = Vec::new();
        let mut pending = vec![root.to_path_buf()];
        while let Some(directory) = pending.pop() {
            for entry in std::fs::read_dir(&directory).unwrap() {
                let entry = entry.unwrap();
                let kind = entry.file_type().unwrap();
                if kind.is_dir() {
                    pending.push(entry.path());
                } else if kind.is_file() {
                    files.push(entry.path());
                }
            }
        }
        files
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    #[allow(
        clippy::too_many_lines,
        reason = "submit, quiescence, aging, counted prune, and sidecar assertions stay in order"
    )]
    async fn assert_prune_releases_run_members_together(inject_conflict: bool) {
        use std::sync::atomic::Ordering;

        let root = std::env::temp_dir().join(format!(
            "spacedeck-prune-one-cas-{}-{}",
            std::process::id(),
            JobId::mint().as_str()
        ));
        std::fs::create_dir(&root).unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let mut target = host("authority", &[], 3);
        target.local = true;
        target.state_root = Some(root.to_string_lossy().into_owned());
        let inventory = vec![target.clone()];
        let machine_id = std::fs::read_to_string("/etc/machine-id")
            .unwrap()
            .trim()
            .to_owned();
        let authority =
            crate::token::TokenAuthority::new("authority", machine_id, "prune-one-cas").unwrap();
        let transport = CountRunCas {
            inner: crate::local::HostTransport::from_ssh(crate::ssh::SshTransport::new(
                crate::ssh::SshConfigFile::default(),
                "fixture-user".to_owned(),
            )),
            cas: std::sync::atomic::AtomicUsize::new(0),
            conflict_once: std::sync::Mutex::new(None),
        };
        let client = crate::jobs::JobClient::new(&transport);
        let manifest_text = r#"
[manifest]
name = "prune-one-cas"
on = "authority"

[job]
command = ["true"]

[matrix]
seed = ["zero", "one", "two"]
"#;
        let prepared = prepare_submit(
            manifest_text,
            None,
            Some(3),
            &crate::inventory::Limits::default(),
            &|_| Ok(inventory.clone()),
        )
        .unwrap();
        let options = SubmitOptions {
            token: Some("prune-one-cas-token".to_owned()),
            drain_to_completion: false,
            concurrency: 3,
            ..SubmitOptions::default()
        };
        let submitted = submit_prepared_with_run_authority(
            &client,
            &PreparedSubmission::Matrix(prepared),
            &options,
            &authority,
            &inventory,
            &SilentObserver,
        )
        .await
        .unwrap();
        let run_id = submitted.run_id;
        let before = select_coordinated_run(
            &client,
            &authority,
            &inventory,
            "prune-one-cas",
            Some(&run_id),
        )
        .await
        .unwrap()
        .record;
        assert_eq!(before.permits.len(), 3, "{before:?}");
        assert!(
            before
                .permits
                .iter()
                .all(|permit| permit.state == crate::run::RunPermitState::Submitted),
            "every member must still hold its permit before the prune: {before:?}"
        );
        let state_root =
            std::path::PathBuf::from(client.context(&target).await.unwrap().state_root.path());
        let ids: Vec<JobId> = before
            .permits
            .iter()
            .map(|permit| JobId::parse(&permit.job_id).unwrap())
            .collect();
        for id in &ids {
            await_quiescent_job(&client, &target, id).await;
            backdate_ended(&state_root, id);
        }

        transport.cas.store(0, Ordering::Relaxed);
        if inject_conflict {
            let sidecars: Vec<_> = walk_files(&root)
                .into_iter()
                .filter(|path| path.file_name().is_some_and(|name| name == "run.json"))
                .collect();
            assert_eq!(sidecars.len(), 1, "{sidecars:?}");
            *transport.conflict_once.lock().unwrap() = sidecars.into_iter().next();
        }
        let pruned = client
            .prune_with_run_authority(&target, 1, Some(&authority), &inventory)
            .await
            .unwrap();
        let cas = transport.cas.load(Ordering::Relaxed);
        let after = client
            .read_run_with_authority(Some(&authority), &inventory, "prune-one-cas", &run_id)
            .await
            .unwrap()
            .record;
        let remaining: Vec<_> = ids
            .iter()
            .filter(|id| state_root.join("jobs").join(id.as_str()).exists())
            .collect();
        std::fs::remove_dir_all(&root).unwrap();

        assert_eq!(pruned, 3);
        assert!(remaining.is_empty(), "{remaining:?}");
        let rounds = if inject_conflict { 2 } else { 1 };
        assert_eq!(cas, rounds, "one run's members must be released in one CAS");
        assert!(transport.conflict_once.lock().unwrap().is_none());
        assert_eq!(after.revision, before.revision + rounds as u64);
        assert_eq!(after.permits.len(), before.permits.len());
        for (prior, permit) in before.permits.iter().zip(&after.permits) {
            assert_eq!(permit.member_id, prior.member_id);
            assert_eq!(permit.job_id, prior.job_id);
            assert_eq!(permit.host, prior.host);
            assert_eq!(permit.state, crate::run::RunPermitState::Released);
        }
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    #[derive(Clone, Copy)]
    enum AckProgressFault {
        RunSidecarCas,
        SubmissionRecordCas,
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    struct FailProgressAfterTargetAck {
        inner: crate::local::HostTransport,
        target_name: String,
        fault: AckProgressFault,
        acknowledged: std::sync::atomic::AtomicBool,
        acknowledgements: std::sync::atomic::AtomicUsize,
        injected_failures: std::sync::atomic::AtomicUsize,
        /// Total injections allowed, so a later retry can observe the
        /// authority without another fault.
        injection_limit: usize,
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    impl FailProgressAfterTargetAck {
        fn decoded_script(command: &str) -> Option<String> {
            use base64::Engine as _;

            let encoded = command
                .split_whitespace()
                .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))?;
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .ok()?;
            String::from_utf8(bytes).ok()
        }

        fn is_run_cas(command: &str) -> bool {
            Self::decoded_script(command).is_some_and(|script| {
                script.contains("SPACDECK_RUN_RECORD_V1") && script.contains("'cas'")
            })
        }

        fn should_fail(&self, command: &str, stdin: Option<&[u8]>) -> bool {
            if !self.acknowledged.load(std::sync::atomic::Ordering::Acquire)
                || self
                    .injected_failures
                    .load(std::sync::atomic::Ordering::Acquire)
                    >= self.injection_limit
            {
                return false;
            }
            match self.fault {
                AckProgressFault::RunSidecarCas => Self::is_run_cas(command),
                AckProgressFault::SubmissionRecordCas => {
                    stdin.is_some_and(|bytes| bytes.starts_with(b"SPACDECK_SUBMISSION_V1 "))
                }
            }
        }
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    impl crate::transport::Transport for FailProgressAfterTargetAck {
        fn approval_identity(
            &self,
            host: &Host,
        ) -> Result<serde_json::Value, crate::transport::TransportError> {
            self.inner.approval_identity(host)
        }

        fn wire_command_for<'a>(
            &'a self,
            host: &'a Host,
            wire: &'a crate::render::WireCommand,
        ) -> crate::transport::BoxFuture<
            'a,
            Result<crate::render::WireCommand, crate::transport::TransportError>,
        > {
            self.inner.wire_command_for(host, wire)
        }

        fn exec<'a>(
            &'a self,
            host: &'a Host,
            command: &'a str,
            stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<
            'a,
            Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
        > {
            Box::pin(async move {
                if host.name == self.target_name && self.should_fail(command, stdin) {
                    self.acknowledged
                        .store(false, std::sync::atomic::Ordering::Release);
                    self.injected_failures
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    return Err(crate::transport::TransportError::ExecFailed {
                        host: host.name.clone(),
                        message: "injected authority progress failure after target ack".to_owned(),
                    });
                }
                let outcome = self.inner.exec(host, command, stdin).await?;
                if host.name == self.target_name
                    && outcome
                        .stdout
                        .lines()
                        .any(|line| line.starts_with("job_id="))
                {
                    self.acknowledgements
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    self.acknowledged
                        .store(true, std::sync::atomic::Ordering::Release);
                }
                Ok(outcome)
            })
        }
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    #[derive(Clone, Copy)]
    enum ExpectedAckProgressSource {
        RunSidecar,
        SubmissionRecord,
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    #[allow(
        clippy::too_many_lines,
        reason = "exercise target acknowledgement, authority failure, exact evidence, and safe cleanup together"
    )]
    async fn assert_post_ack_progress_failure(
        kind: crate::manifest::ManifestKind,
        fault: AckProgressFault,
        expected_source: ExpectedAckProgressSource,
        expected_member: &str,
        expected_observer_placements: usize,
        expected_permit_state: crate::run::RunPermitState,
    ) {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Events(AtomicUsize);
        impl DrainObserver for Events {
            fn placed(&self, _outcome: &JobOutcome) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let suffix = format!(
            "{}-{}-{}",
            std::process::id(),
            crate::ring::now_unix_ms(),
            JobId::mint().as_str()
        );
        let manifest_id = match kind {
            crate::manifest::ManifestKind::Matrix => format!("ack-matrix-{suffix}"),
            crate::manifest::ManifestKind::Gang => format!("ack-gang-{suffix}"),
        };
        let root = std::env::temp_dir().join(format!("spacedeck-{manifest_id}"));
        {
            use std::os::unix::fs::DirBuilderExt;
            let mut builder = std::fs::DirBuilder::new();
            builder.mode(0o700);
            builder.create(&root).unwrap();
        }
        let mut target = host(&manifest_id, &[], 1);
        target.local = true;
        target.peer_addr = Some("127.0.0.1".to_owned());
        target.state_root = Some(root.to_string_lossy().into_owned());
        let inventory = vec![target.clone()];
        let machine_id = std::fs::read_to_string("/etc/machine-id")
            .unwrap()
            .trim()
            .to_owned();
        let authority = crate::token::TokenAuthority::new(
            &target.name,
            machine_id,
            format!("ack-progress-{suffix}"),
        )
        .unwrap();
        let transport = FailProgressAfterTargetAck {
            inner: crate::local::HostTransport::from_ssh(crate::ssh::SshTransport::new(
                crate::ssh::SshConfigFile::default(),
                "fixture-user".to_owned(),
            )),
            target_name: target.name.clone(),
            fault,
            acknowledged: std::sync::atomic::AtomicBool::new(false),
            acknowledgements: AtomicUsize::new(0),
            injected_failures: AtomicUsize::new(0),
            injection_limit: 1,
        };
        let client = JobClient::new(&transport);
        let command = match kind {
            crate::manifest::ManifestKind::Matrix => format!(
                "[manifest]\nname = {manifest_id:?}\non = {:?}\n\n[job]\ncommand = [\"true\"]\n\n[matrix]\npoint = [\"only\"]\n",
                target.name
            ),
            crate::manifest::ManifestKind::Gang => format!(
                "[manifest]\nname = {manifest_id:?}\nkind = \"gang\"\non = {:?}\nworkers = 1\nmin_workers = 1\n\n[job]\ncommand = [\"true\"]\nslots_per_job = 1\n",
                target.name
            ),
        };
        let prepared = prepare_submission(
            &command,
            None,
            Some(1),
            &crate::inventory::Limits::default(),
            &|_| Ok(inventory.clone()),
        )
        .unwrap();
        let options = SubmitOptions {
            token: Some(format!("token-{suffix}")),
            drain_to_completion: false,
            concurrency: 1,
            ..SubmitOptions::default()
        };
        let expected_run_id = submission_run_id(&prepared, &options).unwrap();
        let observer = Events(AtomicUsize::new(0));
        let error = submit_prepared_with_run_authority(
            &client, &prepared, &options, &authority, &inventory, &observer,
        )
        .await
        .expect_err("injected post-ack progress write must fail the submit");
        assert_eq!(
            transport.acknowledgements.load(Ordering::Relaxed),
            1,
            "exactly one target launch acknowledgement was observed"
        );
        assert_eq!(
            transport.injected_failures.load(Ordering::Relaxed),
            1,
            "the authority failure was injected after that acknowledgement"
        );
        assert_eq!(
            observer.0.load(Ordering::Relaxed),
            expected_observer_placements,
            "observer count records only callbacks already emitted before failure"
        );
        let selected = select_coordinated_run(
            &client,
            &authority,
            &inventory,
            &manifest_id,
            Some(&expected_run_id),
        )
        .await
        .unwrap();
        let permit = selected
            .record
            .permits
            .iter()
            .find(|permit| permit.member_id == expected_member)
            .expect("the exact run permit must remain retained");
        let job_id = JobId::parse(&permit.job_id).unwrap();
        assert_eq!(permit.host, target.name);
        assert_eq!(permit.state, expected_permit_state);
        let meta = client.meta(&target, &job_id).await.unwrap();
        assert_eq!(meta.manifest_id.as_deref(), Some(manifest_id.as_str()));
        assert_eq!(meta.run_id.as_ref(), Some(&expected_run_id));

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let poll = client
                .poll_scoped(&target, &[], crate::launch::PollScope::All)
                .await
                .unwrap();
            assert_eq!(poll.jobs.len(), 1, "fixture target must contain one job");
            let observation = &poll.jobs[0];
            assert_eq!(observation.id, job_id);
            assert_eq!(observation.run_id.as_ref(), Some(&expected_run_id));
            assert!(observation.run_id_error.is_none());
            if observation.status.is_terminal()
                && !observation.group_alive
                && !observation.supervisor_alive
                && observation.liveness_error.is_none()
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "acknowledged target job did not become quiescent before cleanup"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let SubmitError::Client(crate::jobs::JobClientError::AcknowledgedRunProgress {
            run_id,
            member_id,
            job_id: acknowledged_job_id,
            host: acknowledged_host,
            source,
        }) = error
        else {
            panic!("post-ack failure lost its target-work evidence: {error}");
        };
        assert_eq!(run_id, expected_run_id);
        assert_eq!(member_id, expected_member);
        assert_eq!(acknowledged_job_id, job_id.as_str());
        assert_eq!(acknowledged_host, target.name);
        match (expected_source, *source) {
            (
                ExpectedAckProgressSource::RunSidecar,
                crate::jobs::JobClientError::RunSidecarUnavailable { .. },
            )
            | (
                ExpectedAckProgressSource::SubmissionRecord,
                crate::jobs::JobClientError::SubmissionRecordUnavailable { .. },
            ) => {}
            (_, other) => panic!("unexpected durable progress source: {other}"),
        }
        std::fs::remove_dir_all(&root).unwrap();
        assert!(
            !root.exists(),
            "owned post-ack fixture root remained after cleanup"
        );
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    #[tokio::test]
    async fn matrix_acknowledged_progress_failure_keeps_exact_target_evidence() {
        assert_post_ack_progress_failure(
            crate::manifest::ManifestKind::Matrix,
            AckProgressFault::RunSidecarCas,
            ExpectedAckProgressSource::RunSidecar,
            "matrix:0",
            0,
            crate::run::RunPermitState::Reserved,
        )
        .await;
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    #[tokio::test]
    async fn gang_acknowledged_rank_progress_failure_keeps_exact_target_evidence() {
        assert_post_ack_progress_failure(
            crate::manifest::ManifestKind::Gang,
            AckProgressFault::RunSidecarCas,
            ExpectedAckProgressSource::RunSidecar,
            "gang-rank:0",
            0,
            crate::run::RunPermitState::Reserved,
        )
        .await;
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    #[tokio::test]
    async fn gang_acknowledged_tail_progress_failure_keeps_exact_target_evidence() {
        assert_post_ack_progress_failure(
            crate::manifest::ManifestKind::Gang,
            AckProgressFault::SubmissionRecordCas,
            ExpectedAckProgressSource::SubmissionRecord,
            "gang-rank:0",
            1,
            crate::run::RunPermitState::Submitted,
        )
        .await;
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum UnrecordedRankState {
        Terminal,
        Live,
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    async fn await_live_job(client: &JobClient<'_>, target: &Host, id: &JobId) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let poll = client
                .poll_scoped(
                    target,
                    std::slice::from_ref(id),
                    crate::launch::PollScope::All,
                )
                .await
                .unwrap();
            if poll.jobs.iter().any(|observation| {
                observation.id == *id
                    && observation.status == JobStatus::Running
                    && observation.group_alive
                    && observation.liveness_error.is_none()
            }) {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "job {id} did not become affirmatively live"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    /// A rank whose target launch succeeded but whose permit CAS failed keeps
    /// only a Reserved permit. A same-token retry must reconcile that rank's
    /// deterministic job like a recorded acknowledgement before launching any
    /// missing peer: a terminal rank refuses, a live one may continue. With
    /// `workers = 1` the unrecorded rank alone covers every assignment, so no
    /// peer remains to launch and the preflight must still reconcile it.
    #[cfg(all(feature = "system", target_os = "linux"))]
    #[allow(
        clippy::too_many_lines,
        reason = "exercise the lost acknowledgement, retry preflight, exact permits and cleanup together"
    )]
    async fn assert_unrecorded_gang_rank_retry(state: UnrecordedRankState, workers: usize) {
        struct Quiet;
        impl DrainObserver for Quiet {}

        let suffix = format!(
            "{}-{}-{}",
            std::process::id(),
            crate::ring::now_unix_ms(),
            JobId::mint().as_str()
        );
        let manifest_id = format!("unrecorded-gang-{suffix}");
        let root = std::env::temp_dir().join(format!("spacedeck-{manifest_id}"));
        {
            use std::os::unix::fs::DirBuilderExt;
            let mut builder = std::fs::DirBuilder::new();
            builder.mode(0o700);
            builder.create(&root).unwrap();
        }
        let mut target = host(&manifest_id, &[], u32::try_from(workers).unwrap());
        target.local = true;
        target.peer_addr = Some("127.0.0.1".to_owned());
        target.state_root = Some(root.to_string_lossy().into_owned());
        let inventory = vec![target.clone()];
        let machine_id = std::fs::read_to_string("/etc/machine-id")
            .unwrap()
            .trim()
            .to_owned();
        let authority = crate::token::TokenAuthority::new(
            &target.name,
            machine_id,
            format!("unrecorded-gang-{suffix}"),
        )
        .unwrap();
        let transport = FailProgressAfterTargetAck {
            inner: crate::local::HostTransport::from_ssh(crate::ssh::SshTransport::new(
                crate::ssh::SshConfigFile::default(),
                "fixture-user".to_owned(),
            )),
            target_name: target.name.clone(),
            fault: AckProgressFault::RunSidecarCas,
            acknowledged: std::sync::atomic::AtomicBool::new(false),
            acknowledgements: std::sync::atomic::AtomicUsize::new(0),
            injected_failures: std::sync::atomic::AtomicUsize::new(0),
            injection_limit: 1,
        };
        let client = JobClient::new(&transport);
        let command = match state {
            UnrecordedRankState::Terminal => "[\"true\"]",
            UnrecordedRankState::Live => "[\"sleep\", \"30\"]",
        };
        let text = format!(
            "[manifest]\nname = {manifest_id:?}\nkind = \"gang\"\non = {:?}\nworkers = {workers}\nmin_workers = {workers}\non_worker_exit = \"ignore\"\n\n[job]\ncommand = {command}\nslots_per_job = 1\n",
            target.name
        );
        let prepared = prepare_submission(
            &text,
            None,
            Some(workers),
            &crate::inventory::Limits::default(),
            &|_| Ok(inventory.clone()),
        )
        .unwrap();
        let options = SubmitOptions {
            token: Some(format!("token-{suffix}")),
            drain_to_completion: false,
            concurrency: 1,
            ..SubmitOptions::default()
        };
        let expected_run_id = submission_run_id(&prepared, &options).unwrap();
        let first = submit_prepared_with_run_authority(
            &client, &prepared, &options, &authority, &inventory, &Quiet,
        )
        .await
        .expect_err("the injected permit CAS failure must fail the first attempt");
        assert!(
            matches!(
                &first,
                SubmitError::Client(crate::jobs::JobClientError::AcknowledgedRunProgress {
                    member_id,
                    ..
                }) if member_id == "gang-rank:0"
            ),
            "rank zero's lost acknowledgement must keep its target evidence: {first}"
        );
        let before = select_coordinated_run(
            &client,
            &authority,
            &inventory,
            &manifest_id,
            Some(&expected_run_id),
        )
        .await
        .unwrap();
        let rank_zero = before
            .record
            .permits
            .iter()
            .find(|permit| permit.member_id == "gang-rank:0")
            .expect("rank zero permit must be retained");
        assert_eq!(rank_zero.state, crate::run::RunPermitState::Reserved);
        let rank_zero_job = JobId::parse(&rank_zero.job_id).unwrap();
        match state {
            UnrecordedRankState::Terminal => {
                await_quiescent_job(&client, &target, &rank_zero_job).await;
            }
            UnrecordedRankState::Live => await_live_job(&client, &target, &rank_zero_job).await,
        }

        let retry = submit_prepared_with_run_authority(
            &client, &prepared, &options, &authority, &inventory, &Quiet,
        )
        .await;
        let mut on_target = client
            .poll_scoped(&target, &[], crate::launch::PollScope::All)
            .await
            .unwrap()
            .jobs
            .into_iter()
            .map(|observation| observation.id)
            .collect::<Vec<_>>();
        on_target.sort_by(|left, right| left.as_str().cmp(right.as_str()));
        on_target.dedup();
        let after = select_coordinated_run(
            &client,
            &authority,
            &inventory,
            &manifest_id,
            Some(&expected_run_id),
        )
        .await
        .unwrap();
        // Quiesce every owned job before asserting so a failed expectation
        // still removes the private fixture root.
        for id in &on_target {
            let _ = client.cancel(&target, id, 1).await;
            await_quiescent_job(&client, &target, id).await;
        }
        std::fs::remove_dir_all(&root).unwrap();
        assert!(!root.exists(), "owned fixture root remained after cleanup");

        match state {
            UnrecordedRankState::Terminal => {
                assert!(
                    matches!(
                        &retry,
                        Err(SubmitError::RunProgressUnknown { run_id, .. })
                            if *run_id == expected_run_id
                    ),
                    "retry must refuse a terminal rank whose acknowledgement was never recorded, got {retry:?}"
                );
                assert_eq!(
                    on_target,
                    vec![rank_zero_job],
                    "a refused retry must not launch another rank"
                );
                assert_eq!(after.record.held_permits(), workers);
                assert!(
                    after
                        .record
                        .permits
                        .iter()
                        .all(|permit| permit.state == crate::run::RunPermitState::Reserved),
                    "a refused retry must retain every reservation unchanged"
                );
            }
            UnrecordedRankState::Live => {
                let SubmittedSubmission::Gang(report) = retry
                    .expect("a live unrecorded rank may continue the gang")
                    .outcome
                else {
                    panic!("live unrecorded retry must return the gang submission");
                };
                assert_eq!(report.launched.len(), workers);
                assert_eq!(report.launched[0].2, rank_zero_job);
                assert_eq!(on_target.len(), workers);
                assert!(
                    after
                        .record
                        .permits
                        .iter()
                        .all(|permit| permit.state == crate::run::RunPermitState::Submitted),
                    "a continued retry must record every rank Submitted"
                );
            }
        }
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    #[tokio::test]
    async fn gang_retry_refuses_terminal_rank_with_unrecorded_acknowledgement() {
        assert_unrecorded_gang_rank_retry(UnrecordedRankState::Terminal, 2).await;
    }

    /// A one-rank gang's unrecorded acknowledgement covers every assignment.
    #[cfg(all(feature = "system", target_os = "linux"))]
    #[tokio::test]
    async fn gang_retry_refuses_terminal_sole_rank_with_unrecorded_acknowledgement() {
        assert_unrecorded_gang_rank_retry(UnrecordedRankState::Terminal, 1).await;
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    #[tokio::test]
    async fn gang_retry_continues_live_rank_with_unrecorded_acknowledgement() {
        assert_unrecorded_gang_rank_retry(UnrecordedRankState::Live, 2).await;
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    #[tokio::test]
    async fn gang_retry_continues_live_sole_rank_with_unrecorded_acknowledgement() {
        assert_unrecorded_gang_rank_retry(UnrecordedRankState::Live, 1).await;
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    #[tokio::test]
    #[allow(
        clippy::too_many_lines,
        reason = "exercise retention, durable permit release, and pruning through strict submit"
    )]
    async fn strict_submit_prunes_only_after_recording_run_tombstone() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Events {
            placed: AtomicUsize,
            finished: AtomicUsize,
        }
        impl DrainObserver for Events {
            fn placed(&self, _outcome: &JobOutcome) {
                self.placed.fetch_add(1, Ordering::Relaxed);
            }
            fn finished(&self, _outcome: &JobOutcome) {
                self.finished.fetch_add(1, Ordering::Relaxed);
            }
        }

        let root = std::env::temp_dir().join(format!(
            "spacedeck-strict-retention-{}-{}",
            std::process::id(),
            crate::ring::now_unix_ms()
        ));
        std::fs::create_dir(&root).unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let mut target = host("authority", &[], 1);
        target.local = true;
        target.state_root = Some(root.to_string_lossy().into_owned());
        let inventory = vec![target.clone()];
        let machine_id = std::fs::read_to_string("/etc/machine-id")
            .unwrap()
            .trim()
            .to_owned();
        let authority =
            crate::token::TokenAuthority::new("authority", machine_id, "strict-retention").unwrap();
        let transport = crate::local::HostTransport::from_ssh(crate::ssh::SshTransport::new(
            crate::ssh::SshConfigFile::default(),
            "fixture-user".to_owned(),
        ));
        let client = JobClient::new(&transport);
        let state_root =
            std::path::PathBuf::from(client.context(&target).await.unwrap().state_root.path());

        let legacy_id = client
            .submit(
                &target,
                &SubmitRequest {
                    command: crate::manifest::RenderedCommand::Argv(vec!["true".to_owned()]),
                    ..SubmitRequest::default()
                },
            )
            .await
            .unwrap();
        let legacy_observation = await_quiescent_job(&client, &target, &legacy_id).await;
        assert!(legacy_observation.run_id.is_none());
        backdate_ended(&state_root, &legacy_id);
        let legacy_dir = state_root.join("jobs").join(legacy_id.as_str());

        let prepared = prepare_submit(
            r#"
[manifest]
name = "strict-retention"
on = "authority"

[job]
command = ["true"]

[matrix]
seed = ["only"]
"#,
            None,
            Some(1),
            &crate::inventory::Limits::default(),
            &|_| Ok(inventory.clone()),
        )
        .unwrap();
        let options = SubmitOptions {
            token: Some("strict-retention-token".to_owned()),
            drain_to_completion: false,
            retention_days: 1,
            concurrency: 1,
            ..SubmitOptions::default()
        };
        let events = Events {
            placed: AtomicUsize::new(0),
            finished: AtomicUsize::new(0),
        };
        let hook_calls = AtomicUsize::new(0);
        let initial = submit_prepared_with_run_authority_and_hook(
            &client,
            &PreparedSubmission::Matrix(prepared.clone()),
            &options,
            &authority,
            &inventory,
            &events,
            || async {
                hook_calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
        )
        .await
        .unwrap();
        let run_id = initial.run_id;
        let SubmittedSubmission::Matrix(initial_report) = initial.outcome else {
            panic!("initial strict submit did not return a matrix report");
        };
        assert!(initial_report.prune_failed.is_empty());
        assert!(
            !legacy_dir.exists(),
            "strict submit did not prune old legacy work"
        );
        let selected = select_coordinated_run(
            &client,
            &authority,
            &inventory,
            "strict-retention",
            Some(&run_id),
        )
        .await
        .unwrap();
        let job_id =
            crate::token::stable_job_id(run_id.as_str(), "matrix:0", selected.record.created_at_ms);
        let coordinated_observation = await_quiescent_job(&client, &target, &job_id).await;
        assert_eq!(coordinated_observation.run_id.as_ref(), Some(&run_id));
        let held = select_coordinated_run(
            &client,
            &authority,
            &inventory,
            "strict-retention",
            Some(&run_id),
        )
        .await
        .unwrap();
        assert_eq!(
            held.record
                .permits
                .iter()
                .find(|permit| permit.member_id == "matrix:0")
                .map(|permit| permit.state),
            Some(crate::run::RunPermitState::Submitted)
        );
        backdate_ended(&state_root, &job_id);
        let coordinated_dir = state_root.join("jobs").join(job_id.as_str());
        assert!(
            coordinated_dir.is_dir(),
            "the held permit must still have attributable target evidence before retry"
        );

        let retry = submit_prepared_with_run_authority_and_hook(
            &client,
            &PreparedSubmission::Matrix(prepared.clone()),
            &options,
            &authority,
            &inventory,
            &events,
            || async {
                hook_calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
        )
        .await
        .unwrap();
        assert_eq!(retry.run_id, run_id);
        let SubmittedSubmission::AlreadyDone { .. } = retry.outcome else {
            panic!("same-token retry did not return the durable completed state");
        };
        let tombstone = select_coordinated_run(
            &client,
            &authority,
            &inventory,
            "strict-retention",
            Some(&run_id),
        )
        .await
        .unwrap();
        assert_eq!(
            tombstone
                .record
                .permits
                .iter()
                .find(|permit| permit.member_id == "matrix:0")
                .map(|permit| permit.state),
            Some(crate::run::RunPermitState::Released)
        );
        assert!(!coordinated_dir.exists());
        assert_eq!(events.placed.load(Ordering::Relaxed), 1);
        assert_eq!(events.finished.load(Ordering::Relaxed), 0);
        assert_eq!(hook_calls.load(Ordering::Relaxed), 1);
        std::fs::remove_dir_all(&root).unwrap();
        assert!(
            !root.exists(),
            "owned strict-retention root remained after cleanup"
        );
    }

    #[cfg(all(feature = "system", target_os = "linux"))]
    #[tokio::test]
    #[allow(
        clippy::too_many_lines,
        reason = "the report regression exercises the complete durable retry path"
    )]
    async fn recovery_report_includes_existing_jobs_without_replaying_observer_events() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingObserver {
            placed: AtomicUsize,
            finished: AtomicUsize,
        }

        impl DrainObserver for CountingObserver {
            fn placed(&self, _outcome: &JobOutcome) {
                self.placed.fetch_add(1, Ordering::Relaxed);
            }

            fn finished(&self, _outcome: &JobOutcome) {
                self.finished.fetch_add(1, Ordering::Relaxed);
            }
        }

        let root = std::env::temp_dir().join(format!(
            "spacedeck-partial-recovery-{}-{}",
            std::process::id(),
            crate::ring::now_unix_ms()
        ));
        std::fs::create_dir(&root).unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let mut target = host("authority", &[], 2);
        target.local = true;
        target.state_root = Some(root.to_string_lossy().into_owned());
        let inventory = vec![target.clone()];
        let machine_id = std::fs::read_to_string("/etc/machine-id")
            .unwrap()
            .trim()
            .to_owned();
        let authority =
            crate::token::TokenAuthority::new("authority", machine_id, "partial-recovery").unwrap();
        let transport = crate::local::HostTransport::from_ssh(crate::ssh::SshTransport::new(
            crate::ssh::SshConfigFile::default(),
            "fixture-user".to_owned(),
        ));
        let client = crate::jobs::JobClient::new(&transport);
        let manifest_text = r#"
[manifest]
name = "partial-recovery"
on = "authority"

[job]
command = ["true"]

[matrix]
seed = ["zero", "one"]
"#;
        let prepared = prepare_submit(
            manifest_text,
            None,
            Some(1),
            &crate::inventory::Limits::default(),
            &|_| Ok(inventory.clone()),
        )
        .unwrap();
        let options = SubmitOptions {
            token: Some("partial-recovery-token".to_owned()),
            drain_to_completion: false,
            concurrency: 1,
            ..SubmitOptions::default()
        };
        let hook_calls = AtomicUsize::new(0);
        let submitted = submit_prepared_with_run_authority_and_hook(
            &client,
            &PreparedSubmission::Matrix(prepared.clone()),
            &options,
            &authority,
            &inventory,
            &SilentObserver,
            || async {
                hook_calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
        )
        .await
        .unwrap();
        let run_id = submitted.run_id;
        let selected = select_coordinated_run(
            &client,
            &authority,
            &inventory,
            "partial-recovery",
            Some(&run_id),
        )
        .await
        .unwrap();
        let first_id =
            crate::token::stable_job_id(run_id.as_str(), "matrix:0", selected.record.created_at_ms);
        let created_at_ms = selected.record.created_at_ms;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let poll = client
                .poll_scoped(
                    &target,
                    std::slice::from_ref(&first_id),
                    crate::launch::PollScope::All,
                )
                .await
                .unwrap();
            if poll.jobs.iter().any(|observation| {
                observation.id == first_id
                    && observation.status.is_terminal()
                    && !observation.group_alive
                    && !observation.supervisor_alive
                    && observation.liveness_error.is_none()
            }) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "existing recovery job did not become attributable and quiescent"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        assert_eq!(
            selected
                .record
                .permits
                .iter()
                .find(|permit| permit.member_id == "matrix:0")
                .map(|permit| permit.state),
            Some(crate::run::RunPermitState::Submitted),
            "the terminal member still holds its run-wide permit before retry"
        );
        let observer = CountingObserver {
            placed: AtomicUsize::new(0),
            finished: AtomicUsize::new(0),
        };
        let submitted = submit_prepared_with_run_authority_and_hook(
            &client,
            &PreparedSubmission::Matrix(prepared.clone()),
            &options,
            &authority,
            &inventory,
            &observer,
            || async {
                hook_calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
        )
        .await
        .unwrap();
        assert_eq!(
            submitted.run_id, run_id,
            "same-token retry changed run identity"
        );
        let SubmittedSubmission::Matrix(report) = submitted.outcome else {
            panic!("partial recovery did not return a matrix report");
        };
        assert_eq!(report.report.running.len(), 1, "{report:?}");
        assert_eq!(report.report.running[0].index, 1, "{report:?}");
        assert_eq!(report.report.finished.len(), 1, "{report:?}");
        assert_eq!(
            report
                .report
                .finished
                .iter()
                .map(|outcome| outcome.index)
                .collect::<std::collections::BTreeSet<_>>(),
            [0].into_iter().collect()
        );
        assert_eq!(
            observer.placed.load(Ordering::Relaxed),
            1,
            "the recovered member must not look newly placed"
        );
        assert_eq!(
            observer.finished.load(Ordering::Relaxed),
            0,
            "the recovered member must not replay completion hooks"
        );
        assert_eq!(
            hook_calls.load(Ordering::Relaxed),
            1,
            "the completed hook must not replay"
        );
        let after_retry = select_coordinated_run(
            &client,
            &authority,
            &inventory,
            "partial-recovery",
            Some(&run_id),
        )
        .await
        .unwrap();
        assert_eq!(
            after_retry
                .record
                .permits
                .iter()
                .find(|permit| permit.member_id == "matrix:0")
                .map(|permit| permit.state),
            Some(crate::run::RunPermitState::Released),
            "the observed terminal member's held permit must be released"
        );
        let second_id = crate::token::stable_job_id(run_id.as_str(), "matrix:1", created_at_ms);
        assert_eq!(report.report.running[0].id, second_id);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let second_quiescent = loop {
            let poll = client
                .poll_scoped(
                    &target,
                    std::slice::from_ref(&second_id),
                    crate::launch::PollScope::All,
                )
                .await
                .unwrap();
            if let Some(observation) = poll.jobs.iter().find(|observation| {
                observation.id == second_id
                    && observation.status.is_terminal()
                    && !observation.group_alive
                    && !observation.supervisor_alive
                    && observation.liveness_error.is_none()
            }) {
                break (poll.boot_id, observation.clone());
            }
            assert!(
                std::time::Instant::now() < deadline,
                "second recovery job did not become attributable and quiescent"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        };
        let ids = [first_id, second_id];

        let before_resume = select_coordinated_run(
            &client,
            &authority,
            &inventory,
            "partial-recovery",
            Some(&run_id),
        )
        .await
        .unwrap();
        assert!(
            validate_run_target_evidence(&before_resume.record, &[]).is_err(),
            "a missing target record must not release a submitted permit"
        );
        let mut diagnostic = second_quiescent.1.clone();
        diagnostic.liveness_error = Some("injected uncertainty".to_owned());
        assert!(
            crate::run::RunReleaseEvidence::from_observation(
                &before_resume.record,
                "matrix:1",
                &target.name,
                &second_quiescent.0,
                &diagnostic,
            )
            .is_err(),
            "a diagnostic observation must not release a submitted permit"
        );

        let hosts_for = |expression: &str| {
            if expression == "authority" {
                Ok(inventory.clone())
            } else {
                Err(format!("unexpected expression {expression:?}"))
            }
        };
        let mut coordinated = find_coordinated_resumption(
            &client,
            &authority,
            &inventory,
            "partial-recovery",
            None,
            Some(1),
            &crate::inventory::Limits::default(),
            &hosts_for,
            1,
            Some("authority"),
        )
        .await
        .unwrap();
        assert!(coordinated.inner.remaining.is_empty());
        let second_permit_state = coordinated
            .record
            .permits
            .iter()
            .find(|permit| permit.member_id == "matrix:1")
            .expect("the second member keeps its acknowledged permit")
            .state;
        if second_permit_state != crate::run::RunPermitState::Released {
            let expected = coordinated.record.clone();
            let mut next = expected.clone();
            let evidence = crate::run::RunReleaseEvidence::from_observation(
                &expected,
                "matrix:1",
                &target.name,
                &second_quiescent.0,
                &second_quiescent.1,
            )
            .unwrap();
            next.release_member(evidence).unwrap();
            client
                .compare_exchange_run_with_authority(
                    Some(&authority),
                    &inventory,
                    &expected.manifest_id,
                    &expected.run_id,
                    &expected,
                    &next,
                )
                .await
                .unwrap();
            coordinated.record = next;
        }
        let submission_identity = coordinated.record.token_identity.clone().unwrap();
        let submission_owner = crate::token::TokenOwner::new_at(
            run_id.as_str(),
            Some(&coordinated.record.fingerprint),
            Some(coordinated.record.created_at_ms),
        )
        .unwrap();
        let durable_submission = client
            .read_submission_record_with_identity(
                &authority,
                &inventory,
                &submission_identity,
                &submission_owner,
            )
            .await
            .unwrap()
            .unwrap();
        // Reproduce a crash-era v4 record whose run sidecar has durable
        // Submitted/Released evidence but whose token progress lost launches.
        let mut incomplete_submission = durable_submission.clone();
        incomplete_submission.admission = None;
        incomplete_submission.progress.launch = crate::token::SubmissionLaunchPhase::Pending;
        incomplete_submission.progress.launched_members.clear();
        client
            .store_submission_record_cas_with_identity(
                &authority,
                &inventory,
                &submission_identity,
                &submission_owner,
                &durable_submission,
                &incomplete_submission,
            )
            .await
            .unwrap();
        let mut stale_released_run = coordinated.record.clone();
        stale_released_run
            .permits
            .iter_mut()
            .find(|permit| permit.member_id == "matrix:0")
            .unwrap()
            .state = crate::run::RunPermitState::Reserved;
        let caller_cap = stale_released_run.options.max_parallel;
        let mut stale_released_admission = RunMatrixAdmission {
            client: &client,
            authority: &authority,
            inventory: &inventory,
            record: &mut stale_released_run,
            submission: Some(&mut incomplete_submission),
            submission_identity: Some(&submission_identity),
            submission_owner: Some(&submission_owner),
            caller_cap,
        };
        reconcile_reserved_submission_progress(
            &mut stale_released_admission,
            &coordinated.inner.existing,
        )
        .await
        .unwrap();
        assert!(
            !incomplete_submission.is_completed(),
            "Released recovery should repair only its exact member"
        );

        let mut stale_submitted_run = coordinated.record.clone();
        stale_submitted_run
            .permits
            .iter_mut()
            .find(|permit| permit.member_id == "matrix:1")
            .unwrap()
            .state = crate::run::RunPermitState::Reserved;
        let caller_cap = stale_submitted_run.options.max_parallel;
        let mut stale_submitted_admission = RunMatrixAdmission {
            client: &client,
            authority: &authority,
            inventory: &inventory,
            record: &mut stale_submitted_run,
            submission: Some(&mut incomplete_submission),
            submission_identity: Some(&submission_identity),
            submission_owner: Some(&submission_owner),
            caller_cap,
        };
        reconcile_reserved_submission_progress(
            &mut stale_submitted_admission,
            &coordinated.inner.existing,
        )
        .await
        .unwrap();
        assert!(
            incomplete_submission.is_completed(),
            "conflict rereads of Released and Submitted permits must repair token progress"
        );

        let resumed = resume_coordinated_manifest(
            &client,
            &coordinated,
            &options,
            &authority,
            &inventory,
            &observer,
        )
        .await
        .unwrap();
        assert!(resumed.report.running.is_empty());
        assert!(resumed.report.finished.is_empty());
        let after_empty_resume = select_coordinated_run(
            &client,
            &authority,
            &inventory,
            "partial-recovery",
            Some(&run_id),
        )
        .await
        .unwrap();
        assert!(
            after_empty_resume
                .record
                .permits
                .iter()
                .all(|permit| permit.state == crate::run::RunPermitState::Released),
            "an empty-queue resume must release all quiescent submitted permits"
        );

        let submitted = submit_prepared_with_run_authority_and_hook(
            &client,
            &PreparedSubmission::Matrix(prepared.clone()),
            &options,
            &authority,
            &inventory,
            &observer,
            || async {
                hook_calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            },
        )
        .await
        .unwrap();
        assert_eq!(submitted.run_id, run_id);
        let SubmittedSubmission::AlreadyDone { .. } = submitted.outcome else {
            panic!("final same-token retry did not return the durable completed state");
        };
        assert_eq!(observer.placed.load(Ordering::Relaxed), 1);
        assert_eq!(observer.finished.load(Ordering::Relaxed), 0);
        assert_eq!(hook_calls.load(Ordering::Relaxed), 1);

        let old_ended_time = std::time::SystemTime::now()
            .checked_sub(std::time::Duration::from_secs(2 * 24 * 60 * 60))
            .unwrap();
        let target_state_root =
            std::path::PathBuf::from(client.context(&target).await.unwrap().state_root.path());
        for id in &ids {
            let ended = target_state_root
                .join("jobs")
                .join(id.as_str())
                .join("ended");
            let file = std::fs::OpenOptions::new().write(true).open(ended).unwrap();
            file.set_times(std::fs::FileTimes::new().set_modified(old_ended_time))
                .unwrap();
        }
        assert_eq!(
            client
                .prune_with_run_authority(&target, 1, Some(&authority), &inventory)
                .await
                .unwrap(),
            ids.len()
        );
        let after_prune = find_coordinated_resumption(
            &client,
            &authority,
            &inventory,
            "partial-recovery",
            None,
            Some(1),
            &crate::inventory::Limits::default(),
            &hosts_for,
            1,
            Some("authority"),
        )
        .await
        .unwrap();
        assert!(after_prune.inner.existing.is_empty());
        assert!(after_prune.inner.remaining.is_empty());
        let pruned_resume = resume_coordinated_manifest(
            &client,
            &after_prune,
            &options,
            &authority,
            &inventory,
            &observer,
        )
        .await
        .unwrap();
        assert!(pruned_resume.report.running.is_empty());
        assert!(pruned_resume.report.finished.is_empty());
        assert_eq!(observer.placed.load(Ordering::Relaxed), 1);
        assert_eq!(hook_calls.load(Ordering::Relaxed), 1);
        std::fs::remove_dir_all(&root).unwrap();
        assert!(!root.exists(), "owned recovery root remained after cleanup");
    }

    /// Coordinated matrix rediscovery must reuse the limits the submission
    /// was prepared under. Both the submit's drain rediscovery and the
    /// resume's post-approval revalidation re-expand the immutable snapshot;
    /// with the compiled-in defaults instead of the configured `[limits]`, a
    /// manifest larger than the default `max_jobs_per_manifest` fails that
    /// expansion and a cap above the default `max_running_per_manifest` is
    /// silently clamped.
    #[cfg(all(feature = "system", target_os = "linux"))]
    #[tokio::test]
    #[allow(
        clippy::too_many_lines,
        reason = "the regression exercises submit rediscovery and resume revalidation end to end"
    )]
    async fn coordinated_rediscovery_keeps_configured_limits_above_defaults() {
        let defaults = crate::inventory::Limits::default();
        let limits = crate::inventory::Limits {
            max_jobs_per_manifest: defaults.max_jobs_per_manifest * 2,
            max_running_per_manifest: defaults.max_running_per_manifest * 2,
            ..defaults.clone()
        };
        let points = defaults.max_jobs_per_manifest + 1;
        let cap = defaults.max_running_per_manifest + 1;

        let root = std::env::temp_dir().join(format!(
            "spacedeck-wide-limits-{}-{}",
            std::process::id(),
            crate::ring::now_unix_ms()
        ));
        std::fs::create_dir(&root).unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        // One slot keeps the drain to a single launched member.
        let mut target = host("authority", &[], 1);
        target.local = true;
        target.state_root = Some(root.to_string_lossy().into_owned());
        let inventory = vec![target.clone()];
        let machine_id = std::fs::read_to_string("/etc/machine-id")
            .unwrap()
            .trim()
            .to_owned();
        let authority =
            crate::token::TokenAuthority::new("authority", machine_id, "wide-limits").unwrap();
        let transport = crate::local::HostTransport::from_ssh(crate::ssh::SshTransport::new(
            crate::ssh::SshConfigFile::default(),
            "fixture-user".to_owned(),
        ));
        let client = JobClient::new(&transport);

        let seeds = (0..points)
            .map(|seed| seed.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let manifest_text = format!(
            "[manifest]\nname = \"wide-limits\"\non = \"authority\"\n\n[job]\ncommand = [\"true\"]\n\n[matrix]\nseed = [{seeds}]\n"
        );
        let prepared = prepare_submit(&manifest_text, None, Some(cap), &limits, &|_| {
            Ok(inventory.clone())
        })
        .unwrap();
        assert_eq!(prepared.planned.len(), points);
        assert_eq!(prepared.max_parallel, cap);
        let options = SubmitOptions {
            token: Some("wide-limits-token".to_owned()),
            drain_to_completion: false,
            concurrency: 1,
            ..SubmitOptions::default()
        };
        let submitted = submit_prepared_with_run_authority_and_hook(
            &client,
            &PreparedSubmission::Matrix(prepared),
            &options,
            &authority,
            &inventory,
            &SilentObserver,
            || async { Ok(()) },
        )
        .await
        .expect("submit rediscovery must expand under the prepared limits");
        let run_id = submitted.run_id;
        let SubmittedSubmission::Matrix(report) = submitted.outcome else {
            panic!("wide-limits submit did not return a matrix report");
        };
        let launched = report
            .report
            .running
            .iter()
            .chain(&report.report.finished)
            .map(|outcome| outcome.id.clone())
            .collect::<Vec<_>>();
        assert!(!launched.is_empty(), "{report:?}");
        for id in &launched {
            await_quiescent_job(&client, &target, id).await;
        }

        let hosts_for = |expression: &str| {
            if expression == "authority" {
                Ok(inventory.clone())
            } else {
                Err(format!("unexpected expression {expression:?}"))
            }
        };
        let coordinated = find_coordinated_resumption(
            &client,
            &authority,
            &inventory,
            "wide-limits",
            Some(&run_id),
            None,
            &limits,
            &hosts_for,
            1,
            Some("authority"),
        )
        .await
        .unwrap();
        assert_eq!(coordinated.inner.planned.len(), points);
        assert_eq!(coordinated.inner.max_parallel, cap);

        let resume_options = SubmitOptions {
            run_id: Some(run_id.clone()),
            ..options.clone()
        };
        let fresh = revalidate_coordinated_selection(
            &client,
            &coordinated,
            &resume_options,
            &authority,
            &inventory,
        )
        .await
        .expect("resume revalidation must expand under the selected limits");
        assert_eq!(fresh.inner.planned.len(), points);
        assert_eq!(
            fresh.inner.max_parallel, cap,
            "resume revalidation clamped the run cap to the default limits"
        );

        std::fs::remove_dir_all(&root).unwrap();
        assert!(
            !root.exists(),
            "owned wide-limits root remained after cleanup"
        );
    }

    /// Each stage is its own variant, because the CLI names the file for two
    /// of them and would send the reader to the wrong place for the third.
    #[test]
    fn a_preparation_failure_says_which_stage_failed() {
        let error = prepare_submit(
            "not a manifest",
            None,
            None,
            &crate::inventory::Limits::default(),
            &|_| Ok(two_hosts()),
        )
        .unwrap_err();
        assert!(matches!(error, PrepareError::Parse(_)), "{error}");

        let error = prepare_submit(
            MANIFEST,
            None,
            None,
            &crate::inventory::Limits::default(),
            &|_| Err("the host set matched no hosts".to_owned()),
        )
        .unwrap_err();
        assert!(matches!(error, PrepareError::Hosts(_)), "{error}");

        let limits = crate::inventory::Limits {
            max_jobs_per_manifest: 2,
            ..crate::inventory::Limits::default()
        };
        let error =
            prepare_submit(MANIFEST, None, None, &limits, &|_| Ok(two_hosts())).unwrap_err();
        assert!(matches!(error, PrepareError::Expand(_)), "{error}");
    }

    /// The cockpit's submit wrote no ledger line at all before this: work
    /// placed from a keystroke reached the same fleet as work placed from a
    /// shell and was invisible to `spacedeck usage`.
    #[test]
    fn the_recorder_writes_the_ledger_line_and_still_calls_the_face() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct Counting(AtomicUsize);
        impl DrainObserver for Counting {
            fn finished(&self, _outcome: &JobOutcome) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let dir = std::env::temp_dir().join(format!(
            "spacedeck-recorder-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("ledger.jsonl");
        let face = Counting(AtomicUsize::new(0));
        let recorder = Recorder::for_manifest("sweep")
            .with_ledger(crate::ledger::Ledger::at(&path))
            .with_inner(&face);

        let outcome = JobOutcome {
            index: 0,
            id: JobId::mint(),
            host: "edge".to_owned(),
            tag: Some("seed=1".to_owned()),
            status: JobStatus::Exited(0),
            slots: 1,
            placed_at_unix_ms: 1,
        };
        recorder.finished(&outcome);

        let written = std::fs::read_to_string(&path).unwrap();
        assert!(written.contains("edge"), "{written}");
        assert!(written.contains("sweep"), "{written}");
        assert_eq!(
            face.0.load(Ordering::Relaxed),
            1,
            "the face's own observer still runs; the recorder wraps it rather than replacing it"
        );
        std::fs::remove_dir_all(&dir).ok();
    }
}
