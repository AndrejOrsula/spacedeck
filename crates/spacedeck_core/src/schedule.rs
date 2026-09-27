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
use crate::jobs::{JobClient, JobClientError, SubmitRequest};
use crate::manifest::{Manifest, PlannedJob, Prefer};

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

/// Consecutive rounds on a reachable but immovable fleet before giving up.
const BARREN_ROUNDS_BEFORE_GIVING_UP: u32 = 60;

/// One host's state during a placement round.
#[derive(Debug, Clone, PartialEq)]
pub struct Candidate<'a> {
    /// The host itself.
    pub host: &'a Host,
    /// Slots free right now, as the host reports them.
    pub free: u32,
    /// This round's telemetry, when the manifest asked for a preference.
    pub sample: Option<crate::telemetry::HostSample>,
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
    fn gpu_temp(&self) -> Option<u32> {
        self.sample
            .as_ref()
            .and_then(|s| s.gpus.iter().map(|g| g.temperature_c).max())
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
/// `fewest-jobs` the fewest leased slots. A host without the figure sorts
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
    /// The sampler a manifest's `prefer` reads one fresh sample per round
    /// from. Absent, a preference is named in the plan and breaks no tie.
    ///
    /// Passed in rather than built here so that the face's ring — the one
    /// `status` appends to — is the one these samples land in too.
    pub sampler: Option<std::sync::Arc<crate::telemetry::Sampler>>,
    /// Maximum interval between capacity snapshots while work remains queued.
    ///
    /// This bounds how long an external lease release can remain invisible.
    /// Tests may set a shorter interval and inject their own clock through
    /// [`drain_with_clock`].
    pub capacity_refresh_interval: std::time::Duration,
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
            capacity_refresh_interval: EXTERNAL_CAPACITY_REFRESH_INTERVAL,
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

/// Everything a submit does before the first job is placed.
///
/// Claim, store, prune, in that order, and none of them optional to skip by
/// accident: every face performed these steps in its own order and with its
/// own omissions — one never pruned, one stored the manifest on `hosts[0]`
/// when the token home could not be computed, and only one treated a failed
/// prune as something to report.
///
/// Separate from [`drain_prepared`] because the CLI runs the manifest's
/// `sync_before` hooks between the two, and it has to: the point of
/// `sync_before = ["push-code"]` is that the jobs run against what was just
/// pushed, so the push belongs after the token is won and before the first
/// placement.
///
/// # Errors
///
/// [`SubmitError::TokenPending`] for a contended idempotency token,
/// [`SubmitError::ManifestStore`] or
/// [`SubmitError::ManifestStoreIndeterminate`] when the recoverable manifest
/// cannot be confirmed, and [`SubmitError::Client`] for other client errors.
pub async fn claim_store_and_prune(
    client: &JobClient<'_>,
    prepared: &Prepared,
    options: &SubmitOptions,
) -> Result<Claimed, SubmitError> {
    let name = prepared.manifest.manifest.name.clone();
    // Capture before claiming or storing anything. A later environment change
    // must not alter this submission's jobs or retry fingerprint.
    let effective_environment = crate::env::CapturedEnvironment::capture(&options.env_passthrough);
    let submission_id = effective_submission_fingerprint(
        &prepared.manifest,
        options,
        crate::manifest::ManifestKind::Matrix,
        &effective_environment,
    )
    .ok()
    .map(|fingerprint| {
        submission_identity(
            &name,
            crate::manifest::ManifestKind::Matrix,
            options.token.as_deref().unwrap_or_default(),
            &fingerprint,
        )
    });
    // An empty token is no token, as a `submit` without `--token` is — not a
    // token every submission shares. Claiming `""` would make the second
    // submit of the evening answer "already used" whatever manifest it named.
    if options.token.as_ref().is_some_and(|t| !t.is_empty()) {
        // A tokened submission needs the pinned authority and goes
        // through [`claim_store_and_prune_with_authority`]. The fleet-wide
        // sweep this function used to run rehomes the token with the
        // inventory, which is exactly the at-most-once failure the authority
        // exists to close, so no library caller can reach it with a token.
        return Err(SubmitError::Client(JobClientError::TokenAuthorityRequired));
    }

    // The manifest is part of the submit's recoverable state. Do not place a
    // job when this write fails: a target that has no complete copy cannot
    // support `resume`. If a token was won above, deliberately leave it
    // claimed; an ambiguous response must never be retried as a fresh submit.
    let stored_on = match crate::token::home(&name, &prepared.hosts) {
        Some(home) => {
            client
                .store_manifest(home, &name, &prepared.text)
                .await
                .map_err(|source| manifest_store_error(home, &name, source))?;
            Some(home.name.clone())
        }
        None => None,
    };

    let prune_failed = prune_finished_jobs(
        client,
        &prepared.hosts,
        options.retention_days,
        options.concurrency,
    )
    .await;

    Ok(Claimed {
        already_done: None,
        prune_failed,
        stored_on,
        submission_created_at_ms: None,
        submission_id,
        effective_environment,
        submission_record: None,
        submission_owner: None,
    })
}

/// The authority-backed claim/store/prune half of a submission.
///
/// `inventory` is the complete declared inventory, even when `prepared.hosts`
/// is narrowed by `--on`. The authority is resolved from that complete set and
/// the manifest is stored there, so placement changes cannot move either the
/// claim or its resume record. This is the production path for tokenized
/// submissions; [`claim_store_and_prune`] remains for untokened and legacy
/// callers.
///
/// # Errors
///
/// Refuses a missing or replaced authority, a changed token fingerprint, and a
/// claim whose durable publication is not acknowledged. Returns
/// [`SubmitError`] for authority, token, storage, pruning, or drain failures.
pub async fn claim_store_and_prune_with_authority(
    client: &JobClient<'_>,
    prepared: &Prepared,
    options: &SubmitOptions,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
) -> Result<Claimed, SubmitError> {
    let name = prepared.manifest.manifest.name.clone();
    // Capture before the authority claim and before any admission work. The
    // same snapshot is carried through hooks, placement, and recovery.
    let effective_environment = crate::env::CapturedEnvironment::capture(&options.env_passthrough);
    let fingerprint = effective_submission_fingerprint(
        &prepared.manifest,
        options,
        crate::manifest::ManifestKind::Matrix,
        &effective_environment,
    )?;
    let submission_id = submission_identity(
        &name,
        crate::manifest::ManifestKind::Matrix,
        options.token.as_deref().unwrap_or_default(),
        &fingerprint,
    );
    let token = options.token.as_ref().filter(|token| !token.is_empty());
    let mut durable = None;
    if let Some(token) = token {
        let submission_options =
            submission_record_options(prepared.max_parallel, &prepared.manifest, options);
        let members = matrix_submission_members(&prepared.planned)?;
        let candidate_host_identities =
            capture_submission_host_identities(client, &prepared.hosts).await?;
        durable = Some(
            claim_submission_record(
                client,
                SubmissionClaimRequest {
                    authority,
                    inventory,
                    token,
                    manifest_id: &name,
                    kind: crate::manifest::ManifestKind::Matrix,
                    fingerprint: &fingerprint,
                    options: submission_options,
                    candidate_hosts: prepared
                        .hosts
                        .iter()
                        .map(|host| host.name.clone())
                        .collect(),
                    candidate_host_identities,
                    members,
                    submission_id: &submission_id,
                },
            )
            .await?,
        );
        if durable
            .as_ref()
            .is_some_and(|submission| submission.record.is_completed())
        {
            let owner = durable
                .as_ref()
                .and_then(|submission| owner_display(&submission.owner).ok())
                .unwrap_or_default();
            return Ok(Claimed {
                already_done: Some(owner),
                submission_created_at_ms: durable
                    .as_ref()
                    .map(|submission| submission.record.created_at_ms),
                submission_id: Some(submission_id),
                submission_record: durable.map(|submission| submission.record),
                submission_owner: None,
                effective_environment,
                ..Claimed::default()
            });
        }
    }

    let submission_created_at_ms = durable
        .as_ref()
        .map(|submission| submission.record.created_at_ms);
    let submission_owner = durable.as_ref().map(|submission| submission.owner.clone());
    let submission_record = durable.as_ref().map(|submission| submission.record.clone());

    let authority_host = authority
        .host(inventory)
        .map_err(|error| SubmitError::Client(JobClientError::Authority(error)))?;
    // The authority copy is the resume source for every placement choice. A
    // failed or unacknowledged publication must stop before any job launch;
    // the claim, if won above, remains owned for reconciliation.
    client
        .store_manifest(authority_host, &name, &prepared.text)
        .await
        .map_err(|source| manifest_store_error(authority_host, &name, source))?;
    let stored_on = Some(authority_host.name.clone());
    let prune_failed = prune_finished_jobs(
        client,
        &prepared.hosts,
        options.retention_days,
        options.concurrency,
    )
    .await;
    Ok(Claimed {
        already_done: None,
        prune_failed,
        stored_on,
        submission_created_at_ms,
        submission_id: Some(submission_id),
        effective_environment,
        submission_record,
        submission_owner,
    })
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
    submit_manifest_with_authority_and_hook(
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

/// Authority-backed matrix submit with an explicit pre-launch hook.
///
/// The record marks a hook running before the callback starts. A lost callback
/// result remains Running, so a retry reports indeterminate ownership rather
/// than applying the side effect twice.
///
/// # Errors
///
/// Returns [`SubmitError`] when authority state, the hook, durable progress, or
/// matrix draining cannot be completed.
#[allow(
    clippy::too_many_lines,
    reason = "authority progress and matrix drain are one crash-recovery protocol"
)]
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
    Fut: std::future::Future<Output = Result<(), SubmitError>>,
{
    let claimed =
        claim_store_and_prune_with_authority(client, prepared, options, authority, inventory)
            .await?;
    if let Some(owner) = claimed.already_done {
        return Ok(Submitted::AlreadyDone { owner });
    }
    let token = options.token.as_deref().filter(|token| !token.is_empty());
    let mut record = claimed.submission_record.clone();

    let submission_id = claimed.submission_id.as_deref().ok_or_else(|| {
        SubmitError::Fingerprint("submission identity was not captured".to_owned())
    })?;
    let mut recovered_matrix_members = Vec::new();
    let mut excluded_unplaced = Vec::new();
    let (planned, submission_hosts) = if let Some(current) = &record {
        // Recovery must establish the immutable candidate boundary and target
        // evidence before the current selection is applied. A retry may use a
        // different live resolution of the same expression, but it must never
        // discard a launched member or authorize a replacement host merely
        // because that host is outside today's selection.
        let recovery = recoverable_matrix_planned(client, prepared, inventory, current).await?;
        recovered_matrix_members = recovery.observed_members;
        let original_hosts = recovery.original_hosts;
        let submission_hosts = retry_submission_hosts(
            current,
            original_hosts,
            &prepared.hosts,
            !recovery.planned.is_empty(),
        )?;
        let (planned, unplaced) = narrow_matrix_retry(current, prepared, recovery.planned)?;
        excluded_unplaced = unplaced;
        (planned, submission_hosts)
    } else {
        (prepared.planned.clone(), prepared.hosts.clone())
    };

    // Read immutable target evidence before invoking a pending hook. If a
    // retry's every remaining durable pin is outside today's selection, no
    // launch can follow and the hook must stay pending for a later, compatible
    // retry. A pending hook with included work still follows the normal CAS
    // lifecycle; a running hook remains indeterminate and refuses as before.
    if let (Some(token), Some(owner), Some(current)) =
        (token, claimed.submission_owner.as_ref(), record.as_mut())
    {
        match current.progress.hook {
            crate::token::SubmissionHookPhase::Pending
                if planned.is_empty() && recovered_matrix_members.is_empty() => {}
            crate::token::SubmissionHookPhase::Pending => {
                let expected = current.clone();
                current.mark_hook_running().map_err(|error| {
                    SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                        host: authority.locator.clone(),
                        message: error.to_string(),
                    })
                })?;
                store_submission_progress(
                    client, authority, inventory, token, owner, &expected, current,
                )
                .await?;
                before_launch().await?;
                let expected = current.clone();
                current.mark_hook_completed().map_err(|error| {
                    SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                        host: authority.locator.clone(),
                        message: error.to_string(),
                    })
                })?;
                store_submission_progress(
                    client, authority, inventory, token, owner, &expected, current,
                )
                .await?;
            }
            crate::token::SubmissionHookPhase::Running => {
                return Err(SubmitError::TokenExecutionUnknown {
                    token: token.to_owned(),
                    owner: owner_display(owner)?,
                    detail: "the durable record says the pre-launch hook started but its completion is unknown"
                        .to_owned(),
                });
            }
            crate::token::SubmissionHookPhase::Completed => {}
        }
    } else {
        before_launch().await?;
    }

    if !recovered_matrix_members.is_empty() {
        if let (Some(token), Some(owner), Some(current)) =
            (token, claimed.submission_owner.as_ref(), record.as_mut())
        {
            let expected = current.clone();
            let admission_hosts = current.admission.as_ref().map_or_else(
                || current.candidate_hosts.clone(),
                |admission| admission.hosts.clone(),
            );
            for observed in &recovered_matrix_members {
                let member_id = format!("matrix:{}", observed.index);
                let host = observed.host.as_str();
                current
                    .mark_member_admitted(&member_id, host, &admission_hosts)
                    .map_err(|error| {
                        SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                            host: authority.locator.clone(),
                            message: error.to_string(),
                        })
                    })?;
                current.mark_member_launched(&member_id).map_err(|error| {
                    SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                        host: authority.locator.clone(),
                        message: error.to_string(),
                    })
                })?;
            }
            if *current != expected {
                store_submission_progress(
                    client, authority, inventory, token, owner, &expected, current,
                )
                .await?;
            }
            if current.is_completed() {
                return Ok(Submitted::AlreadyDone {
                    owner: owner_display(owner)?,
                });
            }
        }
    }
    // A token retry uses the intersection of the immutable candidate snapshot
    // and the current selection. The durable member admission driver then
    // pins each newly selected member before the target submit call.
    let prepared_for_drain = Prepared {
        planned,
        hosts: submission_hosts,
        ..prepared.clone()
    };
    let admission_driver = match (token, claimed.submission_owner.as_ref(), record.as_mut()) {
        (Some(token), Some(owner), Some(record)) => Some(DurableMatrixAdmission {
            client,
            authority,
            inventory,
            token,
            owner,
            record,
        }),
        _ => None,
    };
    let mut report = if let Some(mut admission_driver) = admission_driver {
        drain_prepared_with_submission_id_and_environment_and_admission(
            client,
            &prepared_for_drain,
            options,
            observer,
            submission_id,
            claimed.submission_created_at_ms,
            &claimed.effective_environment,
            &mut admission_driver,
        )
        .await?
    } else {
        drain_prepared_with_submission_id_and_environment(
            client,
            &prepared_for_drain,
            options,
            observer,
            submission_id,
            claimed.submission_created_at_ms,
            &claimed.effective_environment,
        )
        .await?
    };
    // A durable pin outside the current explicit selection is a proved
    // unlaunched point, not a reason to widen placement. It was removed from
    // the drain queue above, so this report is immediate even when another
    // point is already in flight. No target submit, admission CAS, repin, or
    // lease release is performed for it.
    if !excluded_unplaced.is_empty() {
        excluded_unplaced.append(&mut report.unplaced);
        report.unplaced = excluded_unplaced;
    }
    // Jobs found during recovery were already launched by an earlier client.
    // Include their target-side observations in this caller's final report,
    // but do not replay `DrainObserver` hooks: this client did not place or
    // finish them. The fresh drain excludes the same stable ids, so appending
    // these observations cannot duplicate a newly observed job.
    for observed in recovered_matrix_members {
        if observed.status.is_terminal() {
            report.finished.push(observed);
        } else {
            report.running.push(observed);
        }
    }
    if let (Some(token), Some(owner), Some(mut current)) =
        (token, claimed.submission_owner.as_ref(), record)
    {
        let expected = current.clone();
        let admission_hosts = current.candidate_hosts.clone();
        for outcome in report.finished.iter().chain(&report.running) {
            let member_id = format!("matrix:{}", outcome.index);
            current
                .mark_member_admitted(&member_id, &outcome.host, &admission_hosts)
                .map_err(|error| {
                    SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                        host: authority.locator.clone(),
                        message: error.to_string(),
                    })
                })?;
            current.mark_member_launched(&member_id).map_err(|error| {
                SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                    host: authority.locator.clone(),
                    message: error.to_string(),
                })
            })?;
        }
        if current != expected {
            store_submission_progress(
                client, authority, inventory, token, owner, &expected, &current,
            )
            .await?;
        }
    }
    Ok(Submitted::Placed(Box::new(SubmitReport {
        report,
        prune_failed: claimed.prune_failed,
        stored_on: claimed.stored_on,
    })))
}

/// Submits either a matrix or a gang through one core execution seam.
///
/// Callers that may carry a token should use
/// [`submit_prepared_with_authority`], passing the configured authority and
/// complete inventory. This convenience form retains the legacy matrix path
/// for existing untokened callers and refuses a tokenized gang rather than
/// silently falling back to placement-derived token state.
///
/// # Errors
///
/// Returns [`SubmitError`] when claiming, storing, pruning, admission, or
/// launching fails.
pub async fn submit_prepared(
    client: &JobClient<'_>,
    prepared: &PreparedSubmission,
    options: &SubmitOptions,
    observer: &dyn DrainObserver,
) -> Result<SubmittedSubmission, SubmitError> {
    match prepared {
        PreparedSubmission::Matrix(prepared) => {
            submit_manifest(client, prepared, options, observer)
                .await
                .map(|submitted| match submitted {
                    Submitted::AlreadyDone { owner } => SubmittedSubmission::AlreadyDone { owner },
                    Submitted::Placed(report) => SubmittedSubmission::Matrix(report),
                })
        }
        PreparedSubmission::Gang(prepared) => {
            if options
                .token
                .as_ref()
                .is_some_and(|token| !token.is_empty())
            {
                return Err(SubmitError::Client(JobClientError::TokenAuthorityRequired));
            }
            submit_gang_with_hook(client, prepared, options, None, &[], observer, || async {
                Ok(())
            })
            .await
        }
    }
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
    match prepared {
        PreparedSubmission::Matrix(prepared) => submit_manifest_with_authority(
            client, prepared, options, authority, inventory, observer,
        )
        .await
        .map(|submitted| match submitted {
            Submitted::AlreadyDone { owner } => SubmittedSubmission::AlreadyDone { owner },
            Submitted::Placed(report) => SubmittedSubmission::Matrix(report),
        }),
        PreparedSubmission::Gang(prepared) => {
            submit_gang_with_hook(
                client,
                prepared,
                options,
                Some(authority),
                inventory,
                observer,
                || async { Ok(()) },
            )
            .await
        }
    }
}

/// Drains a prepared manifest under a deployment's policy.
///
/// # Errors
///
/// [`JobClientError`] for a drain that could not start.
pub async fn drain_prepared(
    client: &JobClient<'_>,
    prepared: &Prepared,
    options: &SubmitOptions,
    observer: &dyn DrainObserver,
) -> Result<DrainReport, JobClientError> {
    let effective_environment = crate::env::CapturedEnvironment::capture(&options.env_passthrough);
    drain_prepared_with_environment(client, prepared, options, observer, &effective_environment)
        .await
}

/// Drains a prepared manifest using a passthrough snapshot captured by the
/// surrounding claim and hook phase.
///
/// Callers that separate claim from launch must use this seam so a changed
/// client environment cannot alter a retry after the claim was won.
///
/// # Errors
///
/// Returns [`JobClientError`] when the drain cannot place or observe work.
pub async fn drain_prepared_with_environment(
    client: &JobClient<'_>,
    prepared: &Prepared,
    options: &SubmitOptions,
    observer: &dyn DrainObserver,
    effective_environment: &crate::env::CapturedEnvironment,
) -> Result<DrainReport, JobClientError> {
    let fingerprint = effective_submission_fingerprint(
        &prepared.manifest,
        options,
        crate::manifest::ManifestKind::Matrix,
        effective_environment,
    )
    .unwrap_or_else(|_| {
        prepared
            .manifest
            .effective_fingerprint()
            .unwrap_or_else(|_| prepared.manifest.manifest.name.clone())
    });
    let submission_id = submission_identity(
        &prepared.manifest.manifest.name,
        crate::manifest::ManifestKind::Matrix,
        options.token.as_deref().unwrap_or_default(),
        &fingerprint,
    );
    drain_with_submission_id_and_environment(
        client,
        &prepared.hosts,
        &prepared.manifest,
        &prepared.planned,
        &drain_options(prepared, options),
        observer,
        DrainSubmission {
            id: &submission_id,
            created_at_ms: None,
        },
        effective_environment,
    )
    .await
}

/// Drains a prepared matrix with the identity and passthrough snapshot chosen
/// by the claim/store layer.
///
/// The identity and creation timestamp must come from the durable claim. They
/// determine deterministic point job ids, while the captured environment keeps
/// retries byte-for-byte aligned with the original launch.
///
/// # Errors
///
/// [`JobClientError`] for a drain that could not start.
pub async fn drain_prepared_with_submission_id_and_environment(
    client: &JobClient<'_>,
    prepared: &Prepared,
    options: &SubmitOptions,
    observer: &dyn DrainObserver,
    submission_id: &str,
    created_at_ms: Option<u64>,
    effective_environment: &crate::env::CapturedEnvironment,
) -> Result<DrainReport, JobClientError> {
    drain_with_submission_id_and_environment(
        client,
        &prepared.hosts,
        &prepared.manifest,
        &prepared.planned,
        &drain_options(prepared, options),
        observer,
        DrainSubmission {
            id: submission_id,
            created_at_ms,
        },
        effective_environment,
    )
    .await
}

/// Runs a drain with a stable submission identity and the production clock.
#[derive(Debug, Clone, Copy)]
struct DrainSubmission<'a> {
    id: &'a str,
    created_at_ms: Option<u64>,
}

#[allow(
    clippy::too_many_arguments,
    reason = "the internal seam keeps the stable identity and captured environment explicit"
)]
async fn drain_with_submission_id_and_environment(
    client: &JobClient<'_>,
    hosts: &[Host],
    manifest: &Manifest,
    planned: &[PlannedJob],
    options: &DrainOptions,
    observer: &dyn DrainObserver,
    submission: DrainSubmission<'_>,
    effective_environment: &crate::env::CapturedEnvironment,
) -> Result<DrainReport, JobClientError> {
    drain_with_clock_and_submission_id(
        client,
        hosts,
        manifest,
        planned,
        options,
        observer,
        Some(submission.id),
        submission.created_at_ms,
        effective_environment,
        None,
        &std::time::Instant::now,
    )
    .await
}

/// Runs a matrix drain with a durable member admission fence.
#[allow(
    clippy::too_many_arguments,
    reason = "the internal seam keeps the stable identity, captured environment, and admission fence explicit"
)]
async fn drain_with_submission_id_and_environment_and_admission(
    client: &JobClient<'_>,
    hosts: &[Host],
    manifest: &Manifest,
    planned: &[PlannedJob],
    options: &DrainOptions,
    observer: &dyn DrainObserver,
    submission: DrainSubmission<'_>,
    effective_environment: &crate::env::CapturedEnvironment,
    admission: &mut dyn MatrixAdmission,
) -> Result<DrainReport, JobClientError> {
    drain_with_clock_and_submission_id(
        client,
        hosts,
        manifest,
        planned,
        options,
        observer,
        Some(submission.id),
        submission.created_at_ms,
        effective_environment,
        Some(admission),
        &std::time::Instant::now,
    )
    .await
}

/// Prepared-matrix wrapper for a drain that fences each member admission.
#[allow(
    clippy::too_many_arguments,
    reason = "the prepared wrapper forwards the explicit stable identity and admission fence"
)]
async fn drain_prepared_with_submission_id_and_environment_and_admission(
    client: &JobClient<'_>,
    prepared: &Prepared,
    options: &SubmitOptions,
    observer: &dyn DrainObserver,
    submission_id: &str,
    created_at_ms: Option<u64>,
    effective_environment: &crate::env::CapturedEnvironment,
    admission: &mut dyn MatrixAdmission,
) -> Result<DrainReport, JobClientError> {
    drain_with_submission_id_and_environment_and_admission(
        client,
        &prepared.hosts,
        &prepared.manifest,
        &prepared.planned,
        &drain_options(prepared, options),
        observer,
        DrainSubmission {
            id: submission_id,
            created_at_ms,
        },
        effective_environment,
        admission,
    )
    .await
}

/// Claims, stores, prunes and drains — the whole of a submit past the plan.
///
/// [`claim_store_and_prune`] then [`drain_prepared`], for the faces with
/// nothing to do in between. I/O stays with the caller: the printing and the
/// audit entry are the face's, because those are the parts that differ for a
/// reason.
///
/// # Errors
///
/// As [`claim_store_and_prune`], plus a drain that could not start.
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
        host_sets: prepared.host_sets.clone(),
        capacity_refresh_interval: EXTERNAL_CAPACITY_REFRESH_INTERVAL,
    }
}

/// Drops finished job directories older than the retention window.
///
/// The architecture says they are "garbage-collected on next contact", and a submit is the
/// most natural contact there is: it is the moment this client is about to add
/// to what the host is holding. Doing it here also means the cost is paid by
/// the operation that creates the growth rather than by a poll that only
/// wanted to read.
///
/// Returns the hosts whose prune failed. Never fails: a host that cannot be
/// reached keeps its directories until it can be.
async fn prune_finished_jobs(
    client: &JobClient<'_>,
    hosts: &[Host],
    days: u32,
    concurrency: usize,
) -> Vec<PruneFailure> {
    if days == 0 {
        return Vec::new();
    }
    let mut probes = Vec::with_capacity(hosts.len());
    for host in hosts {
        probes.push(async move { client.prune(host, days).await });
    }
    let outcomes = crate::fanout::buffered(probes, concurrency.max(1)).await;
    hosts
        .iter()
        .zip(outcomes)
        .filter_map(|(host, outcome)| {
            outcome.err().map(|error| PruneFailure {
                host: host.name.clone(),
                error: error.to_string(),
            })
        })
        .collect()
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

/// A claimed token together with its complete durable submission record.
struct DurableSubmission {
    owner: crate::token::TokenOwner,
    record: crate::token::SubmissionRecord,
}

/// Inputs for one authority-backed submission claim. Keeping these fields in
/// one value prevents the claim helper's call order from becoming another
/// recovery invariant.
struct SubmissionClaimRequest<'a> {
    authority: &'a crate::token::TokenAuthority,
    inventory: &'a [Host],
    token: &'a str,
    manifest_id: &'a str,
    kind: crate::manifest::ManifestKind,
    fingerprint: &'a str,
    options: crate::token::SubmissionOptions,
    candidate_hosts: Vec<String>,
    candidate_host_identities: Vec<crate::token::SubmissionCandidateHost>,
    members: Vec<crate::token::SubmissionMember>,
    submission_id: &'a str,
}

/// Claims a token and ensures that its complete submission record is durable
/// before the caller is allowed to run a hook or launch a member.
async fn claim_submission_record(
    client: &JobClient<'_>,
    request: SubmissionClaimRequest<'_>,
) -> Result<DurableSubmission, SubmitError> {
    let claim = client
        .claim_token_with_authority(
            request.authority,
            request.inventory,
            request.token,
            request.submission_id,
            request.fingerprint,
        )
        .await?;
    match claim {
        crate::token::AuthorityClaim::Won(owner) => {
            let created_at_ms =
                owner
                    .created_at_ms
                    .ok_or_else(|| SubmitError::TokenExecutionUnknown {
                        token: request.token.to_owned(),
                        owner: request.submission_id.to_owned(),
                        detail: "the winning authority record has no creation time".to_owned(),
                    })?;
            let record = crate::token::SubmissionRecord::new_with_candidates_and_identities(
                request.submission_id,
                request.manifest_id,
                request.kind,
                request.fingerprint,
                created_at_ms,
                request.options,
                request.candidate_hosts,
                request.candidate_host_identities,
                request.members,
            )
            .map_err(|error| {
                SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                    host: request.authority.locator.clone(),
                    message: error.to_string(),
                })
            })?;
            client
                .store_submission_record(
                    request.authority,
                    request.inventory,
                    request.token,
                    &owner,
                    &record,
                )
                .await?;
            Ok(DurableSubmission { owner, record })
        }
        crate::token::AuthorityClaim::Existing(owner) => {
            let owner_display = owner_display(&owner)?;
            let Some(record) = client
                .read_submission_record(request.authority, request.inventory, request.token, &owner)
                .await?
            else {
                return Err(SubmitError::TokenExecutionUnknown {
                    token: request.token.to_owned(),
                    owner: owner_display,
                    detail: "the token owner exists but its durable submission record is absent"
                        .to_owned(),
                });
            };
            validate_submission_record(&SubmissionRecordValidation {
                record: &record,
                submission_id: request.submission_id,
                manifest_id: request.manifest_id,
                kind: request.kind,
                fingerprint: request.fingerprint,
                options: &request.options,
                members: &request.members,
                owner: &owner,
            })?;
            // Resolve and freshly compare the immutable original candidates
            // before the caller can store a manifest, run a hook, or launch.
            // This keeps retries safe when the current selection was narrowed
            // or reordered, while still refusing a backend, endpoint,
            // machine, root, or local identity change.
            submission_candidate_hosts(client, &record, request.inventory).await?;
            Ok(DurableSubmission { owner, record })
        }
        crate::token::AuthorityClaim::Pending | crate::token::AuthorityClaim::Absent => {
            Err(SubmitError::TokenPending {
                token: request.token.to_owned(),
            })
        }
        crate::token::AuthorityClaim::Conflict { existing, .. } => {
            Err(SubmitError::TokenConflict {
                token: request.token.to_owned(),
                owner: owner_display(&existing)?,
            })
        }
    }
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
    validation
        .record
        .validate()
        .map_err(|error| SubmitError::TokenExecutionUnknown {
            token: validation.submission_id.to_owned(),
            owner: owner_display(validation.owner).unwrap_or_else(|_| "<invalid owner>".to_owned()),
            detail: error.to_string(),
        })?;
    let owner_text = owner_display(validation.owner)?;
    if owner_text != validation.submission_id
        || validation.record.submission_id != validation.submission_id
        || validation.record.manifest_id != validation.manifest_id
        || validation.record.kind != validation.kind
        || validation.record.fingerprint != validation.fingerprint
        || validation.record.options != *validation.options
        || validation.record.member_ids != validation.members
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

async fn store_submission_progress(
    client: &JobClient<'_>,
    authority: &crate::token::TokenAuthority,
    inventory: &[Host],
    token: &str,
    owner: &crate::token::TokenOwner,
    expected: &crate::token::SubmissionRecord,
    record: &crate::token::SubmissionRecord,
) -> Result<(), SubmitError> {
    client
        .store_submission_record_cas(authority, inventory, token, owner, expected, record)
        .await
        .map_err(SubmitError::Client)
}

/// Resolves the immutable candidate-host snapshot carried by a durable
/// submission record.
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

/// Restricts a retry to the current selection while retaining the immutable
/// submission boundary as its upper bound.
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

type MatrixRetryPlan = (Vec<PlannedJob>, Vec<(usize, String)>);

/// Applies the current selection to recovered matrix work.
///
/// A member that was already launched is absent from `planned` after target
/// recovery and remains accounted for in `observed_members`. A member that has
/// a durable pin but has not launched yet cannot be moved to satisfy a changed
/// selection: if that pin is excluded, report it as unplaced and leave the
/// durable record untouched. Unpinned members, and pins still inside the
/// selection, remain in the drain queue.
fn narrow_matrix_retry(
    record: &crate::token::SubmissionRecord,
    prepared: &Prepared,
    planned: Vec<PlannedJob>,
) -> Result<MatrixRetryPlan, SubmitError> {
    let Some(admission) = &record.admission else {
        return Ok((planned, Vec::new()));
    };

    // An unlaunched durable member must still be present in the effective
    // expansion. A missing member here is an identity mismatch, not proof
    // that its work disappeared; preserve the existing unknown-execution
    // refusal instead of making the retry look complete.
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

/// Removes matrix points whose stable target identity is already present.
///
/// The authority record is the durable source of member identity, while the
/// target job directories are the execution evidence. Querying every selected
/// host before a retry prevents a partial launch on one host from being
/// repeated on another after placement or inventory order changes. A missing
/// host answer is an error here: best-effort listing would turn a partition
/// into permission to launch a second copy elsewhere.
struct MatrixRecovery {
    planned: Vec<PlannedJob>,
    original_hosts: Vec<Host>,
    observed_members: Vec<JobOutcome>,
}

#[allow(
    clippy::too_many_lines,
    reason = "durable matrix recovery validates target evidence before planning retries"
)]
async fn recoverable_matrix_planned(
    client: &JobClient<'_>,
    prepared: &Prepared,
    inventory: &[Host],
    record: &crate::token::SubmissionRecord,
) -> Result<MatrixRecovery, SubmitError> {
    if record.candidate_hosts.is_empty() || record.candidate_host_identities.is_empty() {
        return Err(SubmitError::TokenExecutionUnknown {
            token: record.submission_id.clone(),
            owner: record.submission_id.clone(),
            detail: "durable submission record has no immutable candidate-host identity snapshot"
                .to_owned(),
        });
    }
    let recovery_hosts = submission_candidate_hosts(client, record, inventory).await?;
    let jobs = client
        .jobs_of_manifest_strict(&recovery_hosts, &prepared.manifest.manifest.name)
        .await
        .map_err(SubmitError::Client)?;
    let observed: std::collections::BTreeSet<String> = jobs
        .iter()
        .map(|(_, meta, _)| meta.job_id.to_string())
        .collect();
    let stable_ids: std::collections::BTreeMap<&str, String> = record
        .member_ids
        .iter()
        .map(|member| {
            (
                member.id.as_str(),
                crate::token::stable_job_id(
                    &record.submission_id,
                    &member.id,
                    record.created_at_ms,
                )
                .to_string(),
            )
        })
        .collect();
    for member in &record.progress.launched_members {
        let Some(expected) = stable_ids.get(member.as_str()) else {
            return Err(SubmitError::TokenExecutionUnknown {
                token: record.submission_id.clone(),
                owner: record.submission_id.clone(),
                detail: format!("durable progress names unknown member {member:?}"),
            });
        };
        if !observed.contains(expected) {
            return Err(SubmitError::TokenExecutionUnknown {
                token: record.submission_id.clone(),
                owner: record.submission_id.clone(),
                detail: format!(
                    "durable progress says member {member:?} launched, but its target record was not found"
                ),
            });
        }
    }
    let observed_members = jobs
        .iter()
        .filter_map(|(host, meta, status)| {
            stable_ids.iter().find_map(|(member, stable_id)| {
                if stable_id != &meta.job_id.to_string() {
                    return None;
                }
                let index = member
                    .strip_prefix("matrix:")
                    .and_then(|index| index.parse::<usize>().ok())?;
                let slots = prepared
                    .planned
                    .iter()
                    .find(|job| job.index == index)
                    .map_or_else(
                        || u32::try_from(meta.slots.len()).unwrap_or(u32::MAX),
                        |job| job.slots,
                    );
                Some(JobOutcome {
                    index,
                    id: meta.job_id.clone(),
                    host: host.clone(),
                    tag: meta.tag.clone(),
                    status: status.clone(),
                    slots,
                    placed_at_unix_ms: meta
                        .job_id
                        .submitted_at_ms()
                        .unwrap_or(record.created_at_ms),
                })
            })
        })
        .collect::<Vec<_>>();
    let mut observed_members = observed_members;
    observed_members.sort_by_key(|outcome| outcome.index);
    let planned = prepared
        .planned
        .iter()
        .filter(|job| {
            let member = format!("matrix:{}", job.index);
            stable_ids
                .get(member.as_str())
                .is_none_or(|id| !observed.contains(id))
        })
        .cloned()
        .collect();
    Ok(MatrixRecovery {
        planned,
        original_hosts: recovery_hosts,
        observed_members,
    })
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

/// Claims and stores a gang, then runs `before_launch` before admission and
/// rank launch.
///
/// The callback is deliberately inside this seam. A caller that runs a
/// `sync_before` hook before calling the scheduler can perform the side effect
/// before the durable token/manifest phase, and a caller that runs it after the
/// scheduler can race the first rank. This ordering also means a replay that
/// has an execution proof returns before the callback, while a claim with no
/// proof remains an explicit reconciliation error rather than repeating the
/// side effect.
///
/// The callback's error is retained as a [`SubmitError::PreLaunchHook`]
/// boundary by the caller, so the claim is not released or silently retried.
///
/// # Errors
///
/// Returns [`SubmitError`] when claiming, storing, the hook, admission, or
/// launching fails.
#[allow(clippy::too_many_lines)]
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
    Fut: std::future::Future<Output = Result<(), SubmitError>>,
{
    let name = prepared.manifest.manifest.name.clone();
    let token = options.token.as_ref().filter(|token| !token.is_empty());
    // Capture before claim, hook, and admission. Every rank gets this exact
    // snapshot, including the distinction between unset and empty values.
    let effective_environment = crate::env::CapturedEnvironment::capture(&options.env_passthrough);
    let fingerprint = effective_submission_fingerprint(
        &prepared.manifest,
        options,
        crate::manifest::ManifestKind::Gang,
        &effective_environment,
    )?;
    let submission_id = submission_identity(
        &name,
        crate::manifest::ManifestKind::Gang,
        token.map(String::as_str).unwrap_or_default(),
        &fingerprint,
    );
    if token.is_some() && authority.is_none() {
        return Err(SubmitError::Client(JobClientError::TokenAuthorityRequired));
    }
    let mut submission_created_at_ms = None;
    let mut submission_owner = None;
    let mut submission_record = None;
    if let (Some(token), Some(authority)) = (token, authority) {
        let candidate_host_identities =
            capture_submission_host_identities(client, &prepared.hosts).await?;
        let durable = claim_submission_record(
            client,
            SubmissionClaimRequest {
                authority,
                inventory,
                token,
                manifest_id: &name,
                kind: crate::manifest::ManifestKind::Gang,
                fingerprint: &fingerprint,
                options: submission_record_options(
                    prepared.max_parallel,
                    &prepared.manifest,
                    options,
                ),
                candidate_hosts: prepared
                    .hosts
                    .iter()
                    .map(|host| host.name.clone())
                    .collect(),
                candidate_host_identities,
                members: gang_submission_members(&prepared.plan),
                submission_id: &submission_id,
            },
        )
        .await?;
        if durable.record.is_completed() {
            return Ok(SubmittedSubmission::AlreadyDone {
                owner: owner_display(&durable.owner)?,
            });
        }
        submission_created_at_ms = Some(durable.record.created_at_ms);
        submission_owner = Some(durable.owner);
        submission_record = Some(durable.record);
    }

    // A retry may arrive with a reordered, narrowed, or expanded candidate
    // set. Once a token record exists, its original candidates are the only
    // safe recovery boundary; using the current placement set could admit a
    // second gang on a host that was never queried by the first attempt.
    let submission_hosts = if let Some(record) = submission_record.as_ref() {
        submission_candidate_hosts(client, record, inventory).await?
    } else {
        prepared.hosts.clone()
    };
    if let Some(record) = submission_record.as_ref() {
        validate_gang_admission_selection(record, prepared)?;
    }
    let selected_names: std::collections::BTreeSet<&str> = prepared
        .hosts
        .iter()
        .map(|host| host.name.as_str())
        .collect();
    let submission_hosts: Vec<Host> = submission_hosts
        .into_iter()
        .filter(|host| selected_names.contains(host.name.as_str()))
        .collect();

    // The token authority, when configured, is also the only stable manifest
    // home. An untokened legacy call retains the old hash-derived home solely
    // for compatibility with existing resume records. Both are mandatory
    // before a gang rank is launched.
    let stored_on = if let Some(authority) = authority {
        let authority_host = authority
            .host(inventory)
            .map_err(|error| SubmitError::Client(JobClientError::Authority(error)))?;
        client
            .store_manifest(authority_host, &name, &prepared.text)
            .await
            .map_err(|source| manifest_store_error(authority_host, &name, source))?;
        Some(authority_host.name.clone())
    } else if let Some(home) = crate::token::home(&name, &prepared.hosts) {
        client
            .store_manifest(home, &name, &prepared.text)
            .await
            .map_err(|source| manifest_store_error(home, &name, source))?;
        Some(home.name.clone())
    } else {
        None
    };
    let prune_failed = prune_finished_jobs(
        client,
        &prepared.hosts,
        options.retention_days,
        options.concurrency,
    )
    .await;

    // Claim and manifest publication are durable before any caller-owned
    // side-effect runs. A failed hook leaves the claim in place and returns an
    // explicit reconciliation error; a retry therefore cannot repeat the hook
    // merely because no rank reached the target.
    if let (Some(token), Some(authority), Some(owner), Some(record)) = (
        token,
        authority,
        submission_owner.as_ref(),
        submission_record.as_mut(),
    ) {
        match record.progress.hook {
            crate::token::SubmissionHookPhase::Pending => {
                let expected = record.clone();
                record.mark_hook_running().map_err(|error| {
                    SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                        host: authority.locator.clone(),
                        message: error.to_string(),
                    })
                })?;
                store_submission_progress(
                    client, authority, inventory, token, owner, &expected, record,
                )
                .await?;
                before_launch().await?;
                let expected = record.clone();
                record.mark_hook_completed().map_err(|error| {
                    SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                        host: authority.locator.clone(),
                        message: error.to_string(),
                    })
                })?;
                store_submission_progress(
                    client, authority, inventory, token, owner, &expected, record,
                )
                .await?;
            }
            crate::token::SubmissionHookPhase::Running => {
                return Err(SubmitError::TokenExecutionUnknown {
                    token: token.to_owned(),
                    owner: owner_display(owner)?,
                    detail: "the durable record says the pre-launch hook started but its completion is unknown"
                        .to_owned(),
                });
            }
            crate::token::SubmissionHookPhase::Completed => {}
        }
    } else {
        before_launch().await?;
    }

    let admission = if let Some(record) = submission_record.as_ref() {
        if let Some(token_admission) = record.admission.as_ref() {
            gang_from_token_admission(token_admission).map_err(|detail| {
                SubmitError::TokenExecutionUnknown {
                    token: token.map_or("", String::as_str).to_owned(),
                    owner: submission_owner
                        .as_ref()
                        .map(|owner| owner_display(owner).unwrap_or_default())
                        .unwrap_or_default(),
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
                prepared
                    .host_sets
                    .get(expression)
                    .is_some_and(|names| names.contains(&host.name))
            };
            let mut limits = prepared.limits.clone();
            if let Some(max_tenants) = options.max_tenants {
                limits.max_tenants = limits.max_tenants.min(max_tenants);
            }
            prepared
                .plan
                .admit_with_limits(
                    &candidates,
                    &constrained,
                    &limits,
                    Some(prepared.max_parallel),
                )
                .map_err(|error| SubmitError::GangAdmission(error.to_string()))?
        }
    } else {
        let candidates: Vec<(Host, u32)> = read_capacity(client, &submission_hosts)
            .await
            .into_iter()
            .map(|candidate| (candidate.host.clone(), candidate.free))
            .collect();
        let constrained = |expression: &str, host: &Host| {
            prepared
                .host_sets
                .get(expression)
                .is_some_and(|names| names.contains(&host.name))
        };
        let mut limits = prepared.limits.clone();
        if let Some(max_tenants) = options.max_tenants {
            limits.max_tenants = limits.max_tenants.min(max_tenants);
        }
        prepared
            .plan
            .admit_with_limits(
                &candidates,
                &constrained,
                &limits,
                Some(prepared.max_parallel),
            )
            .map_err(|error| SubmitError::GangAdmission(error.to_string()))?
    };
    if let (Some(token), Some(authority), Some(owner), Some(record)) = (
        token,
        authority,
        submission_owner.as_ref(),
        submission_record.as_mut(),
    ) {
        if record.admission.is_none() {
            let token_admission = token_admission_from_gang(&admission)?;
            let expected = record.clone();
            record.mark_launch_ready(token_admission).map_err(|error| {
                SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                    host: authority.locator.clone(),
                    message: error.to_string(),
                })
            })?;
            store_submission_progress(
                client, authority, inventory, token, owner, &expected, record,
            )
            .await?;
        }
    }
    let launch_options = crate::jobs::GangLaunchOptions {
        log_cap_bytes: prepared
            .manifest
            .manifest
            .log_cap_bytes
            .unwrap_or(crate::launch::DEFAULT_LOG_CAP_BYTES),
        allow_degraded: options.allow_degraded,
        env_passthrough: options.env_passthrough.clone(),
        max_tenants: options.max_tenants,
    };
    let launched = if let Some(created_at_ms) = submission_created_at_ms {
        client
            .launch_gang_with_submission_id_at_and_environment(
                &submission_hosts,
                &prepared.plan,
                &admission,
                &name,
                &submission_id,
                created_at_ms,
                &launch_options,
                &effective_environment,
            )
            .await?
    } else {
        client
            .launch_gang_with_submission_id_and_environment(
                &submission_hosts,
                &prepared.plan,
                &admission,
                &name,
                &submission_id,
                &launch_options,
                &effective_environment,
            )
            .await?
    };
    for (rank, host, id) in &launched {
        let slots = admission
            .assignments
            .iter()
            .find(|assignment| assignment.rank == *rank)
            .map_or(0, |assignment| assignment.slots);
        observer.placed(&JobOutcome {
            index: *rank as usize,
            id: id.clone(),
            host: host.clone(),
            tag: None,
            status: JobStatus::Launching,
            slots,
            placed_at_unix_ms: crate::ring::now_unix_ms(),
        });
    }
    if let (Some(token), Some(authority), Some(owner), Some(record)) = (
        token,
        authority,
        submission_owner.as_ref(),
        submission_record.as_mut(),
    ) {
        let expected = record.clone();
        for (rank, _, _) in &launched {
            record
                .mark_member_launched(&format!("gang-rank:{rank}"))
                .map_err(|error| {
                    SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                        host: authority.locator.clone(),
                        message: error.to_string(),
                    })
                })?;
        }
        store_submission_progress(
            client, authority, inventory, token, owner, &expected, record,
        )
        .await?;
    }
    Ok(SubmittedSubmission::Gang(Box::new(GangSubmitReport {
        admission,
        launched,
        prune_failed,
        stored_on,
    })))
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
    /// A resume reads the retained jobs completely or refuses: a matrix
    /// point still running on a host that did not answer would otherwise be
    /// placed again beside itself, and a stored manifest not found while a
    /// host did not answer may well be on that host. Narrowing the host set to
    /// leave out a machine known to be gone is the operator's explicit choice,
    /// and the hosts it leaves out are named in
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
    if let (Some(narrowed), Some(narrowing)) = (&narrowed, narrowing) {
        if let Some(on) = narrow_placement(narrowed, &mut candidates, &mut host_sets) {
            return Err(ResumeError::NarrowedAway {
                name: manifest_id.to_owned(),
                on,
                narrowing: narrowing.to_owned(),
            });
        }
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

/// Places what a resume found left to do.
///
/// No prune and no token: a resume is picking up a queue somebody else's submit
/// already tidied and already claimed.
///
/// # Errors
///
/// [`JobClientError`] for a drain that could not start.
pub async fn resume_manifest(
    client: &JobClient<'_>,
    resumption: &Resumption,
    options: &SubmitOptions,
    observer: &dyn DrainObserver,
) -> Result<DrainReport, JobClientError> {
    let prepared = Prepared {
        manifest: resumption.manifest.clone(),
        planned: resumption.remaining.clone(),
        hosts: resumption.hosts.clone(),
        host_sets: resumption.host_sets.clone(),
        expression: resumption.manifest.manifest.on.clone(),
        max_parallel: resumption.max_parallel,
        text: String::new(),
    };
    // Capture passthrough values once for the whole recovery operation. The
    // same snapshot determines the retry identity and every job request; a
    // client environment change between those steps must not fork recovery.
    let effective_environment = crate::env::CapturedEnvironment::capture(&options.env_passthrough);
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
    drain_with_submission_id_and_environment(
        client,
        &resumption.hosts,
        &resumption.manifest,
        &resumption.remaining,
        &drain_options(&prepared, options),
        observer,
        DrainSubmission {
            id: &submission_id,
            created_at_ms: None,
        },
        &effective_environment,
    )
    .await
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
    /// A matrix point could not be placed on this round.
    fn waiting(&self, _index: usize, _reason: &str) {}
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

    /// Where to report a ledger write or a hook that failed.
    ///
    /// Absent, both are silent: a cockpit has no stderr to print to, and
    /// neither failure is worth ending a drain over.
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

    fn waiting(&self, index: usize, reason: &str) {
        if let Some(inner) = self.inner {
            inner.waiting(index, reason);
        }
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
        ) {
            if !self
                .hook_reported
                .swap(true, std::sync::atomic::Ordering::Relaxed)
            {
                self.report(&problem);
            }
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
    queue: Vec<&'a PlannedJob>,
    in_flight: BTreeMap<JobId, JobOutcome>,
    cursor: usize,
    placements: usize,
    report: DrainReport,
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
        host: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), JobClientError>> + Send + 'a>>;
}

struct DurableMatrixAdmission<'client, 'transport, 'record> {
    client: &'client JobClient<'transport>,
    authority: &'client crate::token::TokenAuthority,
    inventory: &'client [Host],
    token: &'client str,
    owner: &'client crate::token::TokenOwner,
    record: &'record mut crate::token::SubmissionRecord,
}

impl MatrixAdmission for DurableMatrixAdmission<'_, '_, '_> {
    fn pinned_host(&self, member_id: &str) -> Option<String> {
        self.record.admission.as_ref().and_then(|admission| {
            admission
                .members
                .iter()
                .find(|member| member.id == member_id)
                .and_then(|member| member.host.clone())
        })
    }

    fn admit<'a>(
        &'a mut self,
        member_id: &str,
        host: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), JobClientError>> + Send + 'a>> {
        let member_id = member_id.to_owned();
        let host = host.to_owned();
        Box::pin(async move {
            let expected = self.record.clone();
            let mut next = expected.clone();
            let candidate_hosts = next.candidate_hosts.clone();
            next.mark_member_admitted(&member_id, &host, &candidate_hosts)
                .map_err(|error| JobClientError::SubmissionRecordProtocol {
                    host: self.authority.locator.clone(),
                    message: error.to_string(),
                })?;
            self.client
                .store_submission_record_cas(
                    self.authority,
                    self.inventory,
                    self.token,
                    self.owner,
                    &expected,
                    &next,
                )
                .await?;
            *self.record = next;
            Ok(())
        })
    }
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
    clock: &(dyn Fn() -> std::time::Instant + Send + Sync),
) -> Result<DrainReport, JobClientError> {
    let mut state = DrainState {
        queue: planned.iter().collect(),
        in_flight: BTreeMap::new(),
        cursor: 0,
        placements: 0,
        report: DrainReport::default(),
    };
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
    while !state.queue.is_empty() || !state.in_flight.is_empty() {
        let refresh_due = clock() >= next_capacity_refresh;
        let (placed, placement_contacts, capacity_read, admission_error) = place_round(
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
        .await;
        if let Some(error) = admission_error {
            return Err(error);
        }
        if capacity_read {
            next_capacity_refresh = clock()
                .checked_add(options.capacity_refresh_interval)
                .unwrap_or_else(clock);
        }

        if state.in_flight.is_empty() && state.queue.is_empty() {
            break;
        }
        if !options.wait_for_completion {
            break;
        }

        let (finished, poll_contacts) =
            observe_round(client, hosts, options, observer, &mut state).await;

        // Ask again next round if something changed: a placement means the
        // fleet had room and may have more, and a finish is the event that
        // frees a slot. The deadline above adds the external-client case.
        worth_asking = capacity_worth_reading(placed, finished, state.in_flight.is_empty());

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

        if placed == 0 && finished == 0 && answered > 0 {
            barren_rounds += 1;
            // A reachable fleet with nothing running and nothing placeable will
            // not improve on its own: no job is going to finish and free a slot.
            if barren_rounds >= BARREN_ROUNDS_BEFORE_GIVING_UP && state.in_flight.is_empty() {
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
    }

    let mut report = state.report;
    report.running = state.in_flight.into_values().collect();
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
    if state.queue.is_empty() || state.in_flight.len() >= options.max_parallel {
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
    let mut room = read_capacity(client, hosts).await;
    let seen = Some(room.len());
    let mut placed = 0usize;
    if let (Some(_), Some(sampler)) = (manifest.manifest.prefer, &options.sampler) {
        sample_room(client, hosts, sampler, &mut room).await;
    }

    // `in_flight` already grows on each placement, so adding `placed` counts
    // every new job twice and halves the effective cap: `max_parallel = 8`
    // placed four. Found by a five-job manifest on a two-slot host placing one.
    while !state.queue.is_empty() && state.in_flight.len() < options.max_parallel {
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
                state.queue.remove(0);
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
            slots: job.slots,
            log_cap_bytes: options.log_cap_bytes,
            allow_degraded: options.allow_degraded,
            max_tenants: options.max_tenants,
            id: Some(id),
        };
        if pinned_host.is_none() {
            if let Some(driver) = admission.as_deref_mut() {
                if let Err(error) = driver.admit(&member_id, &host_name).await {
                    return (placed, seen, true, Some(error));
                }
            }
        }
        match client.submit(host, &request).await {
            Ok(id) => {
                state.queue.remove(0);
                state.placements += 1;
                placed += 1;
                if let Some(slot) = room.iter_mut().find(|c| c.host.name == host_name) {
                    slot.free = slot.free.saturating_sub(job.slots);
                }
                let outcome = JobOutcome {
                    index: job.index,
                    id: id.clone(),
                    host: host_name,
                    tag: rendered.tag,
                    status: JobStatus::Launching,
                    slots: job.slots,
                    placed_at_unix_ms: crate::ring::now_unix_ms(),
                };
                observer.placed(&outcome);
                state.in_flight.insert(id, outcome);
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
                state.queue.remove(0);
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
async fn observe_round(
    client: &JobClient<'_>,
    hosts: &[Host],
    options: &DrainOptions,
    observer: &dyn DrainObserver,
    state: &mut DrainState<'_>,
) -> (usize, Option<usize>) {
    if state.in_flight.is_empty() {
        // Nothing to watch, so this round says nothing about reachability.
        return (0, None);
    }
    tokio::time::sleep(options.poll_interval).await;
    let ids: Vec<JobId> = state.in_flight.keys().cloned().collect();
    let mut finished = 0usize;
    let mut polled = 0usize;
    // One exec per host, carrying every job on it — O(hosts), not O(jobs) —
    // and the hosts in parallel with a bound. Serially, a round cost the sum of
    // every host's latency and a fleet with one machine down paid a full
    // `connect_timeout` per round, per host after it; the HTTP `jobs` handler
    // had already fixed this for itself, which is the definition of a fix in
    // the wrong place.
    // `buffered` rather than `for_each_host`, because this closure borrows the
    // id list and the client from the enclosing frame and cannot satisfy the
    // higher-ranked bound the by-host helper needs. Same bound, same order.
    // The futures are built in a loop rather than by `map`, because a closure
    // that borrows the id list would have to satisfy a higher-ranked bound it
    // cannot; each future here borrows one `host` for one concrete lifetime.
    let mut polls = Vec::with_capacity(hosts.len());
    for host in hosts {
        polls.push(async { client.poll(host, &ids).await });
    }
    let polls = crate::fanout::buffered(polls, crate::fanout::DEFAULT_PROBE_CONCURRENCY).await;
    for (host, poll) in hosts.iter().zip(polls) {
        let Ok(poll) = poll else {
            continue;
        };
        polled += 1;
        for observation in &poll.jobs {
            let Some(outcome) = state.in_flight.get_mut(&observation.id) else {
                continue;
            };
            let status = observation.reconcile(&poll.boot_id);
            outcome.status = status.clone();
            if status.is_terminal() {
                let done = outcome.clone();
                state.in_flight.remove(&observation.id);
                // A lost job's supervisor never ran its release, so its leases
                // are still held by nobody. Reclaiming here keeps a long drain
                // from watching the fleet's capacity shrink every time a host
                // reboots under it.
                if status == JobStatus::Lost {
                    let _ = client.reclaim_lost(host, &observation.id).await;
                }
                observer.finished(&done);
                state.report.finished.push(done);
                finished += 1;
            }
        }
    }
    (finished, Some(polled))
}

/// Attaches one fresh telemetry sample to every candidate.
///
/// Only when a preference will read it: the same O(hosts) round trip occupancy
/// already paid, and no ring needed. A host that did not answer keeps no
/// sample and sorts last under the preference, without ceasing to be a
/// candidate.
async fn sample_room(
    client: &JobClient<'_>,
    hosts: &[Host],
    sampler: &crate::telemetry::Sampler,
    room: &mut [Candidate<'_>],
) {
    let fresh = sampler
        .sample(client.transport(), hosts, room.len().max(1))
        .await;
    for candidate in room {
        candidate.sample = fresh
            .iter()
            .find(|s| s.host == candidate.host.name)
            .cloned();
    }
}

/// Reads free capacity from every host, skipping the ones that do not answer.
///
/// An unreachable host is simply not a candidate this round. Treating it as an
/// error would abort a fleet-wide drain because one machine rebooted, which is
/// the opposite of what a fleet tool is for.
async fn read_capacity<'a>(client: &JobClient<'_>, hosts: &'a [Host]) -> Vec<Candidate<'a>> {
    // In parallel with a bound, for the reason `observe_round` is: this is the
    // read that decides where the next job goes, and paying for it one host at
    // a time made placement the slowest step of a drain on a fleet of any size.
    // The order of the results is the order of `hosts`, which placement depends
    // on — `buffered` preserves it.
    let mut reads = Vec::with_capacity(hosts.len());
    for host in hosts {
        reads.push(async move {
            let occupancy = client.occupancy(host).await.ok()?;
            let mut free = occupancy.free();
            // `strict_gpu = true` is Q-CLI reference's settled answer: on this host, a GPU
            // that somebody else is already using is not capacity, whatever the
            // lease tree says. The lease is per UNIX user, so it cannot see a
            // colleague's work at all — which is exactly the gap this closes,
            // and the key had been read by nothing.
            //
            // Only for hosts that asked. The default stays soft, and a host
            // that did not opt in is scheduled on its leases as before, so this
            // costs one extra round trip per opted-in host per round and none
            // elsewhere.
            if host.strict_gpu && free > 0 {
                if let Ok(foreign) = client.foreign_gpu_groups(host).await {
                    if foreign > 0 {
                        free = 0;
                    }
                }
            }
            Some(free)
        });
    }
    let reads = crate::fanout::buffered(reads, crate::fanout::DEFAULT_PROBE_CONCURRENCY).await;
    let mut out = Vec::with_capacity(hosts.len());
    for (host, free) in hosts.iter().zip(reads) {
        let Some(free) = free else {
            continue;
        };
        out.push(Candidate::new(host, free));
    }
    out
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
                temperature_c: temp,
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

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_external_lease_release_is_seen_while_our_long_job_runs() {
        use std::sync::Mutex;

        struct Placed(Mutex<Vec<usize>>);

        impl DrainObserver for Placed {
            fn placed(&self, outcome: &JobOutcome) {
                self.0.lock().unwrap().push(outcome.index);
            }
        }

        // One lease belongs to another client. The first job below uses the
        // other slot for three seconds, leaving the second matrix point queued.
        // The external client releases its lease before that job finishes. A
        // drain that only asks after its own job finishes would place the queued
        // point second only after five seconds; the deadline must notice the
        // external change while the first job remains in flight.
        let root =
            std::env::temp_dir().join(format!("spacedeck-capacity-refresh-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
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
        let release = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
            let transport = crate::transport::LocalTransport::new();
            // This is a separate client, but it shares the already-probed
            // target facts. A fresh capability probe includes host-side
            // service discovery and can consume most of the short fixture
            // window before cancellation is even published.
            let client = JobClient::with_contexts(&transport, release_contexts);
            let result = client.cancel(&release_host, &release_id, 1).await;
            result.unwrap();
        });

        let manifest = Manifest::from_toml(
            r#"
[manifest]
name = "external-refresh"
on = "refresh"

[matrix]
seed = ["own", "queued"]

[job]
command = ["sh", "-c", "if [ \"{seed}\" = own ]; then sleep 3; else true; fi"]
"#,
        )
        .unwrap();
        let planned = manifest.expand(256).unwrap();
        let options = DrainOptions {
            max_parallel: 2,
            poll_interval: std::time::Duration::from_millis(20),
            capacity_refresh_interval: std::time::Duration::from_millis(50),
            log_cap_bytes: 0,
            ..DrainOptions::default()
        };
        let observer = Placed(Mutex::new(Vec::new()));
        let client = JobClient::new(&transport);
        let report = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            drain_with_clock(
                &client,
                std::slice::from_ref(&host),
                &manifest,
                &planned,
                &options,
                &observer,
                &std::time::Instant::now,
            ),
        )
        .await
        .expect("capacity refresh drain timed out")
        .unwrap();
        release.await.unwrap();

        assert!(report.unplaced.is_empty(), "{:?}", report.unplaced);
        assert_eq!(report.finished.len(), 2, "{report:?}");
        assert_eq!(*observer.0.lock().unwrap(), vec![0, 1]);
        assert_eq!(report.finished[0].index, 1);
        assert_eq!(report.finished[1].index, 0);
        std::fs::remove_dir_all(root).unwrap();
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
        let _ = std::fs::remove_dir_all(&root);
        let target = host("authority", &[], 2);
        let mut target = target;
        target.state_root = Some(root.to_string_lossy().into_owned());
        let inventory = vec![target.clone()];
        let machine_id = std::fs::read_to_string("/etc/machine-id")
            .unwrap()
            .trim()
            .to_owned();
        let authority =
            crate::token::TokenAuthority::new("authority", machine_id, "partial-recovery").unwrap();
        let transport = crate::transport::LocalTransport::new();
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
            None,
            &crate::inventory::Limits::default(),
            &|_| Ok(inventory.clone()),
        )
        .unwrap();
        let options = SubmitOptions {
            token: Some("partial-recovery-token".to_owned()),
            drain_to_completion: true,
            concurrency: 1,
            ..SubmitOptions::default()
        };

        let claimed = claim_store_and_prune_with_authority(
            &client, &prepared, &options, &authority, &inventory,
        )
        .await
        .unwrap();
        let record = claimed.submission_record.unwrap();
        let first = prepared.planned.iter().find(|job| job.index == 0).unwrap();
        let first_id =
            crate::token::stable_job_id(&record.submission_id, "matrix:0", record.created_at_ms);
        client
            .submit(
                &target,
                &crate::jobs::SubmitRequest {
                    command: crate::manifest::RenderedCommand::Argv(vec!["true".to_owned()]),
                    tag: Some("zero".to_owned()),
                    manifest_id: Some("partial-recovery".to_owned()),
                    axes: first.axes.clone(),
                    slots: first.slots,
                    log_cap_bytes: 4096,
                    id: Some(first_id.clone()),
                    ..crate::jobs::SubmitRequest::default()
                },
            )
            .await
            .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !client
            .status(&target, &first_id)
            .await
            .unwrap()
            .is_terminal()
        {
            assert!(
                std::time::Instant::now() < deadline,
                "existing recovery job did not reach a terminal state"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }

        let observer = CountingObserver {
            placed: AtomicUsize::new(0),
            finished: AtomicUsize::new(0),
        };
        let submitted = submit_manifest_with_authority_and_hook(
            &client,
            &prepared,
            &options,
            &authority,
            &inventory,
            &observer,
            || async { Ok(()) },
        )
        .await
        .unwrap();
        let Submitted::Placed(report) = submitted else {
            panic!("partial recovery unexpectedly reported an already-complete submission");
        };
        assert_eq!(report.report.running.len(), 0, "{report:?}");
        assert_eq!(report.report.finished.len(), 2, "{report:?}");
        assert_eq!(
            report
                .report
                .finished
                .iter()
                .map(|outcome| outcome.index)
                .collect::<std::collections::BTreeSet<_>>(),
            [0, 1].into_iter().collect()
        );
        assert_eq!(
            observer.placed.load(Ordering::Relaxed),
            1,
            "the recovered member must not look newly placed"
        );
        assert_eq!(
            observer.finished.load(Ordering::Relaxed),
            1,
            "the recovered member must not replay completion hooks"
        );
        let _ = std::fs::remove_dir_all(root);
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
