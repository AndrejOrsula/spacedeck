//! Job engine request, response, and shared state types.

use std::collections::BTreeMap;

use super::{CancelError, JobClientError};
use crate::capability::Capabilities;
use crate::env::CapturedEnvironment;
use crate::gang::{Admission, GangPlan};
use crate::inventory::Host;
use crate::job::{JobId, JobMeta, JobStatus, LogSlice, StateRoot};
use crate::manifest::RenderedCommand;
use crate::recovery::CapacityPolicy;
use crate::render::WireCommand;
use crate::run::RunId;
use crate::transport::BoxFuture;
use crate::{launch, workflow};
use std::fmt;
use std::fmt::{Display, Formatter};

/// Maximum bytes returned by one log read or one frame in a follow stream.
///
/// The target-side log may be much larger, but every request and frame stays
/// bounded. A caller that needs more asks again with the returned offset.
pub const LOG_FOLLOW_CHUNK_BYTES: u64 = 256 * 1024;

/// The per-host facts a job operation needs, derived once from the probe.
#[derive(Debug, Clone)]
pub struct HostContext {
    /// What the host can do.
    pub capabilities: Capabilities,
    /// Where its job state lives.
    pub state_root: StateRoot,
    /// The wire encoding it understands.
    pub wire: WireCommand,
}

/// One record from a long-lived log-follow channel.
///
/// The status travels with the same frame as the bytes. A follower therefore
/// does not need a second status request to decide whether an empty slice is
/// terminal, and a reconnect can resume from the last acknowledged offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogFollowRecord {
    /// The bytes and generation observed by the target.
    pub slice: LogSlice,
    /// The target status at the same observation point.
    pub status: JobStatus,
}

/// Why a long-lived log-follow request ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogFollowEnd {
    /// The target reported a terminal status and reached the end of the log.
    Terminal(JobStatus),
    /// The channel ended before a terminal frame. The caller may resume from
    /// the report's offset through the bounded polling path.
    Disconnected {
        /// Transport or protocol evidence for the disconnect.
        reason: String,
    },
    /// The consumer dropped its output channel. No reconnect is attempted.
    ConsumerClosed,
}

/// The final cursor and disposition of one long-lived log-follow request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogFollowReport {
    /// How the request ended.
    pub end: LogFollowEnd,
    /// The last complete UTF-8 byte offset acknowledged by the parser.
    pub next_offset: u64,
    /// The generation associated with `next_offset`.
    pub generation: u64,
}

/// The knobs a gang launch shares across every rank.
///
/// A struct rather than three more parameters: `launch_gang` already takes the
/// plan, the admission and the gang id, and a call site with eight positional
/// arguments is one where two of them get swapped eventually.
#[derive(Debug, Clone, Default)]
pub struct GangLaunchOptions {
    /// Log cap for every rank.
    pub log_cap_bytes: u64,
    /// Optional memory limit shared by every rank, in bytes.
    pub memory_max_bytes: Option<u64>,
    /// Whether to place onto hosts probed `degraded`.
    pub allow_degraded: bool,
    /// Variable names lifted from this client's environment into every rank's.
    pub env_passthrough: Vec<String>,
    /// Cap on zero-slot jobs per host. Gangs routinely have a zero-slot rank.
    pub max_tenants: Option<usize>,
    /// Coordinated run identity shared by every rank's launch metadata.
    pub run_id: Option<RunId>,
}

/// Outcome of launching one gang rank.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchedGangRank {
    /// Zero-based rank index.
    pub rank: u32,
    /// Inventory name of the host running the rank.
    pub host: String,
    /// Assigned job identifier.
    pub job_id: JobId,
}

/// Outcome of launching or reconciling one gang rank, including its origin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LaunchedGangRankWithOrigin {
    /// Zero-based rank index.
    pub(crate) rank: u32,
    /// Inventory name of the host running the rank.
    pub(crate) host: String,
    /// Assigned job identifier.
    pub(crate) job_id: JobId,
    /// Whether this invocation created the rank or reconciled an existing one.
    pub(crate) origin: SubmitOrigin,
}

/// One rank acknowledgement retained when a later gang launch fails.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GangRankAcknowledgement {
    /// Zero-based gang rank.
    pub rank: u32,
    /// Inventory name of the target that acknowledged this rank.
    pub host: String,
    /// Immutable job identity returned by the target.
    pub job_id: JobId,
    /// Whether this call created the target job or reconciled an existing one.
    pub origin: SubmitOrigin,
}

pub(super) struct GangAcknowledgementDisplay<'a>(pub(super) &'a [GangRankAcknowledgement]);

impl Display for GangAcknowledgementDisplay<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        for (index, acknowledgement) in self.0.iter().enumerate() {
            if index > 0 {
                formatter.write_str(", ")?;
            }
            write!(
                formatter,
                "rank {} on {} job {} ({})",
                acknowledgement.rank,
                acknowledgement.host,
                acknowledgement.job_id,
                match acknowledgement.origin {
                    SubmitOrigin::Created => "created",
                    SubmitOrigin::Existing => "existing",
                }
            )?;
        }
        Ok(())
    }
}

/// Receives a gang rank acknowledgement before launch advances to the next rank.
pub(crate) trait GangAcknowledgementSink: Send {
    fn acknowledged(
        &mut self,
        acknowledgement: GangRankAcknowledgement,
    ) -> BoxFuture<'_, Result<(), JobClientError>>;
}

/// Inputs shared by the validation, preparation and publication phases of a
/// gang launch.
pub(crate) struct GangLaunchRequest<'a> {
    pub(crate) hosts: &'a [Host],
    pub(crate) plan: &'a GangPlan,
    pub(crate) admission: &'a Admission,
    pub(crate) gang_id: &'a str,
    pub(crate) submission_id: &'a str,
    pub(crate) created_at_ms: u64,
    pub(crate) options: &'a GangLaunchOptions,
    pub(crate) effective_environment: &'a CapturedEnvironment,
    /// The caller's last check before the first rank submits, run once every
    /// awaited preparation and the hostfile publication have returned. A
    /// refusal launches no rank in this invocation and is returned as is.
    ///
    /// The scheduler judges host windows here on a fresh clock; the
    /// job engine stays free of placement policy, so the public launch
    /// wrappers pass none.
    pub(crate) before_first_submit:
        Option<&'a (dyn Fn() -> Result<(), JobClientError> + Send + Sync)>,
}

/// Everything one `submit` needs to know about one job.
#[derive(Debug, Clone)]
pub struct SubmitRequest {
    /// The command, with every template already resolved.
    pub command: RenderedCommand,
    /// Working directory on the target.
    pub cwd: Option<String>,
    /// Environment. Values travel on stdin.
    pub env: BTreeMap<String, String>,
    /// Human label.
    pub tag: Option<String>,
    /// The manifest this job came from, if any.
    pub manifest_id: Option<String>,
    /// Coordinated run identity for a manifest member, when present.
    pub run_id: Option<RunId>,
    /// The gang this job is a rank of, if any.
    ///
    /// Submit sets this field and `rank` for each gang member. Without them,
    /// a gang rank would be indistinguishable from an ordinary job except by
    /// reading its axes. These fields are omitted when absent.
    pub gang_id: Option<String>,
    /// This job's rank within its gang, if any.
    pub rank: Option<u32>,
    /// The axis values that produced it.
    pub axes: BTreeMap<String, String>,
    /// Target-owned workflow authority attributable to this job, when it is a
    /// guarded zero-slot stage.
    pub workflow: Option<workflow::Context>,
    /// Stable target workflow stage identity, when [`Self::workflow`] exists.
    pub workflow_stage: Option<String>,
    /// Whether this workflow stage delegates completion to an external daemon.
    ///
    /// Ordinary jobs leave this false; the value is retained in `JobMeta` only
    /// when [`Self::workflow`] attributes the job to a target workflow lease.
    pub workflow_external_work: bool,
    /// Slots to claim before launching. Zero is a coordinator-style tenant.
    pub slots: u32,
    /// Log cap in bytes.
    pub log_cap_bytes: u64,
    /// Optional per-payload memory limit in bytes.
    pub memory_max_bytes: Option<u64>,
    /// Whether to proceed on a host probed `degraded`.
    pub allow_degraded: bool,
    /// Cap on zero-slot jobs per host, when the caller has one to apply.
    ///
    /// Only consulted for a zero-slot request: a job that claims a slot is
    /// already bounded by the lease. `None` applies no cap, which is what a
    /// caller with no configuration in hand should pass rather than guessing a
    /// number.
    pub max_tenants: Option<usize>,
    /// The id to launch under, when the caller already needed to know it.
    ///
    /// `{job_id}` is a template built-in, and a template is resolved *before*
    /// this request exists — so a caller that renders one has to mint the id
    /// first and say so here, or the rendered command will name a job that is
    /// not the job. `None` mints a fresh id, which is right for every caller
    /// whose command does not reference it.
    pub id: Option<JobId>,
}

impl Default for SubmitRequest {
    fn default() -> Self {
        Self {
            command: RenderedCommand::Argv(Vec::new()),
            cwd: None,
            env: BTreeMap::new(),
            tag: None,
            manifest_id: None,
            run_id: None,
            gang_id: None,
            rank: None,
            axes: BTreeMap::new(),
            workflow: None,
            workflow_stage: None,
            workflow_external_work: false,
            slots: 1,
            log_cap_bytes: launch::DEFAULT_LOG_CAP_BYTES,
            memory_max_bytes: None,
            allow_degraded: false,
            max_tenants: None,
            id: None,
        }
    }
}

/// What a cancel achieved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelOutcome {
    /// The group ended within the grace period, after `SIGTERM`.
    Terminated,
    /// The group needed `SIGKILL`.
    Killed,
    /// The group survived `SIGKILL`; the slot is deliberately still held.
    Unkillable,
    /// The job was already over.
    AlreadyGone,
    /// The recorded boot id no longer matches, so nothing was signalled.
    ///
    /// The job is `lost`. Signalling anyway would have sent `SIGKILL` to
    /// whatever inherited that recycled process-group id.
    StaleBoot,
    /// The job never recorded a process group.
    NoProcessGroup,
    /// There is no such job directory on this host.
    NoSuchJob,
    /// The launch-bound controller could not prove that it accepted the
    /// cancellation request. No process-group fallback is safe here.
    Indeterminate,
}

impl CancelOutcome {
    /// Every cancel-script path prints exactly one `result=` line; anything
    /// else, a blank reply included, proves nothing and is `Indeterminate`.
    pub(super) fn parse(stdout: &str) -> Self {
        let mut answer = None;
        for line in stdout.lines() {
            let line = line.trim();
            let current = if let Some(value) = line.strip_prefix("result=") {
                match value {
                    "terminated" => Self::Terminated,
                    "killed" => Self::Killed,
                    "unkillable" => Self::Unkillable,
                    "already_gone" => Self::AlreadyGone,
                    "stale_boot" => Self::StaleBoot,
                    "no_pgid" => Self::NoProcessGroup,
                    "no_such_job" => Self::NoSuchJob,
                    _ => Self::Indeterminate,
                }
            } else if matches!(
                line,
                "control=indeterminate" | "control=unsupported" | "control=rejected"
            ) {
                Self::Indeterminate
            } else {
                return Self::Indeterminate;
            };
            if answer.replace(current).is_some() {
                return Self::Indeterminate;
            }
        }
        answer.unwrap_or(Self::Indeterminate)
    }
}

/// One host's slot occupancy, read from the host itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Occupancy {
    /// Slot indices currently leased.
    pub held: Vec<u32>,
    /// The capacity the inventory believes this host has.
    ///
    /// Client-side belief on purpose, and stated as such: the `mkdir` mutex
    /// enforces exclusivity *per index*, so a client with a stale inventory
    /// claiming slot 3 on a one-GPU host is permitted. `config check` is what
    /// keeps inventories honest; the lease is not.
    pub capacity: u32,
    /// Fresh GPU-derived capacity policy, when the host has a GPU inventory.
    pub capacity_policy: Option<CapacityPolicy>,
}

impl Occupancy {
    /// Slots free for a new job.
    #[must_use]
    pub fn free(&self) -> u32 {
        self.capacity
            .saturating_sub(u32::try_from(self.held.len()).unwrap_or(u32::MAX))
    }
}

/// Result of the side-effect-free marker read used by deterministic retries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ExistingJobState {
    Absent,
    Present,
    Indeterminate { reason: String },
}

/// Whether one submit invocation created or reconciled a deterministic job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubmitOrigin {
    /// This invocation created and acknowledged the target job.
    Created,
    /// This invocation reconciled an existing deterministic target job.
    Existing,
}

/// What a `cancel` names.
///
/// Three faces each had their own version of "which jobs does this stop", and
/// they disagreed in ways nobody would choose: one dropped terminal jobs and
/// one did not, one matched a gang by its id alone, and the sort order that
/// makes two runs against an unchanged fleet cancel the same jobs in the same
/// order existed in two of the three.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CancelSelector {
    /// One job, by its full id. A prefix is a face's shorthand and is resolved
    /// before it gets here, so that the confirmation names the job that would
    /// actually stop.
    Job(JobId),
    /// Every non-terminal job of one manifest.
    Manifest(String),
    /// Every non-terminal job of one gang, by gang id or by the manifest name
    /// it launched under.
    Gang(String),
    /// Every non-terminal job reachable under this operator's state root.
    AllMine,
}

impl CancelSelector {
    /// Builds a selector from the three mutually exclusive arguments every
    /// face offers, plus `--all-mine`.
    ///
    /// # Errors
    ///
    /// [`CancelError::Selector`] when the count is not exactly one, and
    /// [`CancelError::Job`] when a job id does not parse.
    pub fn try_from_parts(
        job: Option<&str>,
        manifest: Option<&str>,
        gang: Option<&str>,
        all_mine: bool,
    ) -> Result<Self, CancelError> {
        let given = usize::from(job.is_some())
            + usize::from(manifest.is_some())
            + usize::from(gang.is_some())
            + usize::from(all_mine);
        if given != 1 {
            return Err(CancelError::Selector);
        }
        if let Some(raw) = job {
            return Ok(Self::Job(JobId::parse(raw)?));
        }
        if let Some(name) = manifest {
            return Ok(Self::Manifest(name.to_owned()));
        }
        if let Some(name) = gang {
            return Ok(Self::Gang(name.to_owned()));
        }
        Ok(Self::AllMine)
    }

    /// How a confirmation names this selector.
    #[must_use]
    pub fn describe(&self) -> String {
        match self {
            Self::Job(id) => format!("job {id}"),
            Self::Manifest(name) => format!("manifest {name}"),
            Self::Gang(name) => format!("gang {name}"),
            Self::AllMine => "every job of yours".to_owned(),
        }
    }
}

/// One job of a manifest on a host that was read completely.
#[derive(Debug, Clone)]
pub struct ManifestJob {
    /// Inventory name of the host holding the job.
    pub host: String,
    /// Stored job metadata.
    pub meta: JobMeta,
    /// Job status, reconciled against the host's boot id.
    pub status: JobStatus,
}

/// A host whose manifest read failed with a typed client error.
#[derive(Debug, Clone)]
pub struct UnreachableManifestHost {
    /// Inventory name of the host.
    pub host: String,
    /// The first error from polling or reading the host.
    pub error: JobClientError,
}

/// Map key identifying a job on a specific host.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ManifestJobKey {
    /// Inventory name of the host.
    pub host: String,
    /// The job's identifier.
    pub job_id: JobId,
}

/// A stored manifest read from a host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FoundManifest {
    /// Inventory name of the host holding the copy that was read.
    pub host: String,
    /// The stored manifest text.
    pub text: String,
}

/// Every retained job from one manifest, the hosts that could not be read, and
/// the records that could not be read.
///
/// Returned by [`JobClient::jobs_of_manifest_counted`](crate::jobs::JobClient::jobs_of_manifest_counted). A face that shows or
/// acts on these jobs has to know whether the list is complete: an empty
/// `jobs` beside a non-empty `unreachable` is "could not look", not "none".
#[derive(Debug, Default)]
pub struct ManifestJobs {
    /// Every job of the manifest on a host that was read completely, in the
    /// order the hosts were given.
    pub jobs: Vec<ManifestJob>,
    /// Hosts whose poll or retained-metadata read failed, each with the first
    /// error, sorted by host name.
    pub unreachable: Vec<UnreachableManifestHost>,
    /// Retained jobs on hosts that answered whose metadata could not be read,
    /// so which manifest they belong to is not known. Sorted by host name and
    /// then job id.
    ///
    /// Kept apart from `unreachable` because the remedy is different: the host
    /// is up, and waiting will not repair a record. Only records that may be
    /// this manifest's are here — one whose poll line names another manifest
    /// is never read.
    pub unreadable: Vec<UnreadableJob>,
    /// Liveness diagnostics for records whose metadata confirmed membership
    /// in the requested manifest, keyed by host and job id; callers that need
    /// the diagnostic use [`Self::liveness_error`].
    pub liveness_errors: BTreeMap<ManifestJobKey, String>,
}

/// A retained job directory whose `meta.json` could not be read.
///
/// Carried by [`ManifestJobs::unreadable`].
#[derive(Debug)]
pub struct UnreadableJob {
    /// Inventory name of the host that holds the directory.
    pub host: String,
    /// The directory's job id.
    pub job_id: JobId,
    /// The job directory on that host.
    pub path: String,
    /// Why the record could not be read: [`JobClientError::NoSuchJob`] for a
    /// directory without `meta.json`, [`JobClientError::CorruptMetadata`] or
    /// [`JobClientError::SchemaMismatch`] for one that does not parse.
    pub error: JobClientError,
}

impl ManifestJobs {
    /// Whether some host or record could not be read, so `jobs` may be
    /// missing some.
    #[must_use]
    pub fn is_incomplete(&self) -> bool {
        !self.unreachable.is_empty() || !self.unreadable.is_empty()
    }

    /// The inventory names of the hosts that could not be read, in order.
    #[must_use]
    pub fn unreachable_hosts(&self) -> Vec<String> {
        self.unreachable
            .iter()
            .map(|entry| entry.host.clone())
            .collect()
    }

    /// Returns the liveness diagnostic for one matched manifest job, if the
    /// complete poll reported uncertain process liveness for it.
    #[must_use]
    pub fn liveness_error(&self, host: &str, id: &JobId) -> Option<&str> {
        self.liveness_errors
            .get(&ManifestJobKey {
                host: host.to_owned(),
                job_id: id.clone(),
            })
            .map(String::as_str)
    }
}

/// Where a stored manifest was found, if anywhere, and whether the search was
/// complete.
///
/// Returned by [`JobClient::find_manifest_counted`](crate::jobs::JobClient::find_manifest_counted).
#[derive(Debug)]
pub enum ManifestSearch {
    /// A copy was found.
    Found {
        /// Inventory name of the host holding the copy that was read.
        host: String,
        /// The stored manifest text.
        text: String,
    },
    /// Every host answered, and none holds the manifest.
    Missing,
    /// No host that answered holds the manifest, and these did not answer,
    /// each with its error, sorted by host name. The manifest may be on any of
    /// them.
    Unanswered(Vec<UnreachableManifestHost>),
}

/// One job matched by a cancel selector on a host that answered.
#[derive(Debug)]
pub struct CancelTarget<'h> {
    /// The host holding the job.
    pub host: &'h Host,
    /// The job to cancel.
    pub job_id: JobId,
}

/// A host whose poll failed while resolving a cancel selector.
#[derive(Debug)]
pub struct UnreachableCancelHost<'h> {
    /// The host that could not be polled.
    pub host: &'h Host,
    /// Why polling failed.
    pub error: JobClientError,
}

/// What a cancel selector resolved to, including the hosts that could not say.
///
/// The hosts are carried beside the targets, not folded into them, because the
/// two answers mean different things to an operator: a target is a job that
/// will be asked to stop, and an unreachable host is a place where jobs the
/// selector names may still be running. A resolution that only returned
/// targets turned "the only host running this manifest is down" into "nothing
/// to cancel".
#[derive(Debug)]
pub struct CancelResolution<'h> {
    /// The jobs the selector names on hosts that answered, sorted by host name
    /// and then by job id.
    pub targets: Vec<CancelTarget<'h>>,
    /// The hosts whose poll failed, each with its typed error, sorted by host
    /// name.
    ///
    /// Empty for a single job id that an answering host reported: once the job
    /// has been found, a host that did not answer cannot change the answer.
    pub unreachable: Vec<UnreachableCancelHost<'h>>,
}

impl CancelResolution<'_> {
    /// Whether some host could not be asked, so `targets` may not be every job
    /// the selector names.
    #[must_use]
    pub fn is_incomplete(&self) -> bool {
        !self.unreachable.is_empty()
    }

    /// The inventory names of the hosts that could not be asked, in order.
    #[must_use]
    pub fn unreachable_hosts(&self) -> Vec<String> {
        self.unreachable
            .iter()
            .map(|entry| entry.host.name.clone())
            .collect()
    }
}
