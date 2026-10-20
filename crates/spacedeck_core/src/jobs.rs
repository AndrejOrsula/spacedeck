//! The client half of the job engine: one type that turns the generated
//! scripts into typed operations against real hosts.
//!
//! Everything a face needs — the CLI, the MCP server, the TUI — goes through
//! [`JobClient`]. It owns three things the callers should not have to repeat:
//! the capability probe and the per-host facts derived from it, the ordering
//! rules that make a launch safe, and the parsing of every script's output.
//!
//! # What is cached, and why that is safe
//!
//! A host's capabilities are probed once per shared client cache and kept.
//! They describe the machine (`setsid`, `base64`, `/proc`, `$HOME`, the machine id),
//! not its load, so a stale answer would mean the host was reinstalled
//! mid-session. The boot id *is* volatile, and is therefore taken from each
//! poll's own response rather than from the cache — reconciliation depends on
//! it being current, and a cached boot id would make a reboot invisible.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use tokio::sync::Mutex;

use crate::capability::Capabilities;
use crate::inventory::Host;
use crate::job::{JobId, JobMeta, JobStatus, LogSlice, StateRoot};
use crate::launch;
use crate::manifest::RenderedCommand;
use crate::render::WireCommand;
use crate::token::TokenAuthority;
use crate::transport::{BoxFuture, Transport, TransportError};

pub mod run;

mod authority;
mod cancel;
mod clock;
mod context;
mod gang_launch;
mod logs;
mod manifests;
mod meta;
mod poll;
mod submit;

pub use cancel::resolve_cancel;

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

/// Errors from a client-side job operation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum JobClientError {
    /// The host could not be reached, or the command failed to run.
    #[error(transparent)]
    Transport(#[from] TransportError),
    /// The scripts could not be rendered.
    #[error(transparent)]
    Launch(#[from] launch::LaunchError),
    /// A response could not be parsed.
    #[error(transparent)]
    Job(#[from] crate::job::JobError),
    /// The session layer refused, or could not read what came back.
    #[error(transparent)]
    Session(#[from] crate::session::SessionError),
    /// A target acknowledged a coordinated job, but durable run progress could
    /// not be recorded. Reconcile the run before retrying.
    #[error(
        "target {host} acknowledged job {job_id} for run {run_id}, member {member_id}, but durable run progress failed: {source}; reconcile before retrying"
    )]
    AcknowledgedRunProgress {
        /// Durable coordinated run identity.
        run_id: crate::run::RunId,
        /// Manifest member whose target job was acknowledged.
        member_id: String,
        /// Exact acknowledged target job identity.
        job_id: String,
        /// Acknowledged target host, distinct from the host of the progress failure.
        host: String,
        /// Typed cause from durable progress recording.
        #[source]
        source: Box<JobClientError>,
    },
    /// A later gang rank failed after earlier ranks acknowledged their jobs.
    /// Reconcile every listed target before retrying the submission.
    #[error(
        "gang launch for submission {submission_id} partially failed after acknowledging {} rank(s) [{}]: {source}",
        .acknowledged.len(),
        GangAcknowledgementDisplay(.acknowledged)
    )]
    PartialGangLaunch {
        /// Stable submission identity used for rank ids and hostfile state.
        submission_id: String,
        /// Target acknowledgements received before the launch failure.
        acknowledged: Vec<GangRankAcknowledgement>,
        /// Original launch or cleanup failure.
        #[source]
        source: Box<JobClientError>,
    },
    /// A workflow-attributed submission was invalid before any target
    /// transport or mutation was attempted.
    #[error("workflow job on {host} is invalid: {reason}")]
    WorkflowInvalid {
        /// Inventory name of the selected host.
        host: String,
        /// The local validation failure.
        reason: String,
    },
    /// Target workflow fencing failed or returned uncertain evidence. The
    /// ordinary job controller must never be used after this error.
    #[error("workflow fence on {host} did not prove quiescence: {reason}")]
    WorkflowFenceFailed {
        /// Inventory name of the selected host.
        host: String,
        /// Target or protocol evidence for the refusal.
        reason: String,
    },
    /// A configured token authority or its pinned target identity is invalid.
    #[error(transparent)]
    Authority(#[from] crate::token::AuthorityError),
    /// A token claim needs an explicit stable authority.
    #[error(
        "idempotency token claims need an explicit [token_authority] (locator, machine_id and namespace); no claim was attempted"
    )]
    TokenAuthorityRequired,
    /// Coordinated manifest operations need an explicit stable token authority.
    #[error(
        "coordinated manifest operations need an explicit [token_authority] (locator, machine_id and namespace); no run sidecar was accessed"
    )]
    RunAuthorityRequired,
    /// The configured authority resolved to a host with a different identity.
    #[error(
        "token authority host {host} reports machine id {found:?}, but configuration pins {expected:?}; refusing to claim"
    )]
    AuthorityIdentityMismatch {
        /// Inventory name of the authority host.
        host: String,
        /// Identity returned by the target probe.
        found: String,
        /// Identity pinned by configuration.
        expected: String,
    },
    /// The target did not provide a complete, versioned token answer.
    #[error("token authority on {host} returned an invalid protocol answer: {message}")]
    TokenProtocol {
        /// Inventory name of the authority host.
        host: String,
        /// Parsing or validation detail.
        message: String,
    },
    /// The target cannot currently provide a durable authority record.
    #[error("token authority on {host} cannot durably publish a claim: {message}")]
    TokenAuthorityUnavailable {
        /// Inventory name of the authority host.
        host: String,
        /// Target-side reason.
        message: String,
    },
    /// The target could not publish or read the durable submission record.
    #[error("submission record on {host} is unavailable: {message}")]
    SubmissionRecordUnavailable {
        /// Inventory name of the authority host.
        host: String,
        /// Target-side reason.
        message: String,
    },
    /// A concurrent writer advanced the durable submission record after this
    /// caller read its expected version.
    #[error(
        "submission record on {host} changed concurrently (expected {expected}, found {actual}); reread before retrying"
    )]
    SubmissionRecordConflict {
        /// Inventory name of the authority host.
        host: String,
        /// Digest this caller intended to replace, or `absent` on first store.
        expected: String,
        /// Digest found by the target, or `absent` when no record exists.
        actual: String,
    },
    /// A submission-record helper returned a malformed answer.
    #[error("submission record helper on {host} returned an invalid answer: {message}")]
    SubmissionRecordProtocol {
        /// Inventory name of the authority host.
        host: String,
        /// Parsing or validation detail.
        message: String,
    },
    /// A coordinated run sidecar could not be read or durably published.
    #[error("coordinated run sidecar on {host} is unavailable: {message}")]
    RunSidecarUnavailable {
        /// Inventory name of the authority host.
        host: String,
        /// Target or transport evidence for the refusal.
        message: String,
    },
    /// A coordinated run sidecar returned malformed or inconsistent data.
    #[error("coordinated run sidecar on {host} returned an invalid answer: {message}")]
    RunSidecarProtocol {
        /// Inventory name of the authority host.
        host: String,
        /// Parsing or validation detail.
        message: String,
    },
    /// An explicit run ID has no committed sidecar under that manifest name.
    #[error("coordinated run {run_id} for manifest {manifest_id:?} was not found")]
    RunNotFound {
        /// Manifest name used to derive the bounded catalog path.
        manifest_id: String,
        /// Canonical explicit run identity.
        run_id: String,
    },
    /// A concurrent writer advanced the run record after this caller read it.
    #[error(
        "coordinated run sidecar on {host} changed concurrently (expected revision {expected_revision}/{expected_digest}, found {actual_revision}/{actual_digest}); reread before retrying"
    )]
    RunRecordConflict {
        /// Inventory name of the authority host.
        host: String,
        /// Revision this caller intended to replace.
        expected_revision: u64,
        /// Digest this caller intended to replace.
        expected_digest: String,
        /// Revision found by the target.
        actual_revision: u64,
        /// Digest found by the target.
        actual_digest: String,
    },
    /// The run-wide permit cap is currently full; the member remains queued.
    #[error("coordinated run {run_id} is at its max_parallel cap of {cap}; member remains queued")]
    RunCapacityFull {
        /// Canonical run identity whose permits are at capacity.
        run_id: String,
        /// Persisted run-wide parallelism cap.
        cap: usize,
    },
    /// The host carries jobs with a weaker guarantee, and the caller did not
    /// opt in.
    ///
    /// `setsid` without `--wait`: the supervisor cannot be told when the
    /// payload has started, so it waits on the payload's own readiness signal
    /// instead. A host without `python3` cannot answer the process-group
    /// liveness probe while a job is running. `--allow-degraded` accepts either
    /// trade knowingly.
    #[error(
        "host {host} runs detached jobs with a weaker guarantee ({reason}); pass --allow-degraded to accept it"
    )]
    JobsDegraded {
        /// Inventory name of the host.
        host: String,
        /// The probe finding that decided it.
        reason: String,
    },
    /// The host has no stable machine id, so its state root cannot be scoped
    /// to it.
    ///
    /// Keys the job state root on the machine id precisely because the
    /// reference inventory contains hosts with a shared `$HOME`: without it,
    /// five machines collapse into one slot tree and every remote job is
    /// declared `lost`. Falling back to a constant — which is what
    /// `unwrap_or("unknown")` did — recreates that collision for exactly the
    /// hosts that cannot supply an id, silently, under a name that reads like
    /// a placeholder rather than like a shared root.
    ///
    /// The probe tries `/etc/machine-id`, then D-Bus's copy, then `uname -n`,
    /// so reaching this means all three failed. Read-only verbs are
    /// unaffected: this refusal is only for the ones that keep state.
    #[error(
        "host {host} reports no stable machine id (/etc/machine-id, the D-Bus copy and \
         `uname -n` all came back empty), so its job state root cannot be scoped to it. \
         Two hosts sharing a $HOME would then share one slot tree. Run, ping, status \
         and sync still work here"
    )]
    NoMachineId {
        /// Inventory name of the host.
        host: String,
    },
    /// The host is not the machine its inventory entry describes.
    ///
    /// The entry pins a `machine_id` or `hostname` and the capability probe
    /// that precedes execution reported something else, or nothing. Job state
    /// is keyed by the machine id, so work placed on the wrong machine would
    /// read and write another machine's slots; it is refused before anything
    /// runs there.
    #[error(
        "host {host} is not the machine the inventory describes: {field} expected {expected:?}, \
         the host reports {probed:?}; nothing ran there"
    )]
    IdentityMismatch {
        /// Inventory name of the host.
        host: String,
        /// `machine_id` or `hostname`.
        field: &'static str,
        /// What the inventory expects.
        expected: String,
        /// What the probe reported; empty when it reported nothing.
        probed: String,
    },
    /// The host cannot carry detached jobs at all.
    ///
    /// Not something to try harder at, and not something a flag opens: without
    /// a second session the supervisor shares the payload's process group, so
    /// an escalated cancel destroys the status writer and the job is pinned
    /// `running` forever. Opting in would be opting into a confirmed defect,
    /// which is why `--allow-degraded` does not reach this case — it said it
    /// did for a while, and following that advice produced the identical
    /// refusal a second time.
    ///
    /// The message does not promise `run`: when the missing piece is `setsid`,
    /// a supervised run is refused too, and the same text
    /// covers that host.
    #[error(
        "host {host} cannot run detached jobs ({reason}). --allow-degraded does not cover this: without a second session a cancel would destroy the job's own status writer. ping, status and sync still work here"
    )]
    JobsUnsupported {
        /// Inventory name of the host.
        host: String,
        /// The probe finding that decided it.
        reason: String,
    },
    /// The manifest set `memory_max`, and the host has neither a systemd user
    /// manager that answers over this session nor `prlimit`.
    ///
    /// The launch script refused before creating the job directory and the
    /// claimed slots were returned, so nothing was started.
    #[error(
        "host {host} cannot apply memory_max: no systemd user manager answers and prlimit is missing; nothing was started"
    )]
    MemoryLimitUnavailable {
        /// Inventory name of the host.
        host: String,
    },
    /// The host already carries as many zero-slot jobs as the caps allow.
    ///
    /// A zero-slot job takes no lease, so the mutex that stops slots being
    /// double-booked never sees it — the CLI spec says as much, that `slots_per_job = 0`
    /// is otherwise unbounded. `limits.max_tenants` was the answer to that and
    /// was read by nothing, so the answer did not apply.
    #[error(
        "host {host} already runs {running} zero-slot job(s), which is limits.max_tenants = {cap}; those take no capacity lease, so this is the only thing counting them"
    )]
    TooManyTenants {
        /// Inventory name of the host.
        host: String,
        /// How many are already there.
        running: usize,
        /// The configured cap.
        cap: usize,
    },
    /// The host had no free slot for this job.
    #[error("host {host} has no free slot for a job needing {wanted}")]
    NoCapacity {
        /// Inventory name of the host.
        host: String,
        /// Slots the job asked for.
        wanted: u32,
    },
    /// The target could not establish or complete a zero-slot lease safely.
    #[error(
        "host {host} could not establish its zero-slot tenant lease for max_tenants = {cap}; admission is indeterminate and no launch was attempted"
    )]
    TenantLeaseIndeterminate {
        /// Inventory name of the host.
        host: String,
        /// Configured tenant cap.
        cap: usize,
    },
    /// The remote launch may have started, but its acknowledgement was lost.
    ///
    /// Capacity remains leased until a target-side reconciliation proves what
    /// happened. Releasing here would let a retry double-launch the job.
    #[error(
        "launch of job {id} on {host} has an indeterminate outcome ({reason}); leases remain held until the target is reconciled"
    )]
    LaunchIndeterminate {
        /// Immutable job identity used for reconciliation.
        id: String,
        /// Inventory name of the target.
        host: String,
        /// Why the acknowledgement was not conclusive.
        reason: String,
    },
    /// A manifest is too large for the bounded target-side stdin frame.
    #[error("manifest is {bytes} bytes, above the target stdin frame ceiling of {ceiling} bytes")]
    ManifestTooLarge {
        /// UTF-8 byte length of the manifest.
        bytes: usize,
        /// Maximum accepted frame payload.
        ceiling: usize,
    },
    /// Manifest publication may have completed before its acknowledgement was
    /// lost. Callers must reconcile the target before retrying or changing the
    /// authority claim.
    #[error("manifest publication on {host} has an indeterminate outcome: {reason}")]
    ManifestStoreIndeterminate {
        /// Inventory name of the target.
        host: String,
        /// The transport or response evidence that was inconclusive.
        reason: String,
    },
    /// A deterministic job id is already owned by different submission data.
    #[error("job {id} on {host} already belongs to a different submission: {reason}")]
    IdempotencyConflict {
        /// The reused job id.
        id: String,
        /// Inventory name of the target.
        host: String,
        /// The mismatching immutable field.
        reason: String,
    },
    /// An admitted gang was inconsistent before any target-side mutation.
    #[error("gang launch for submission {submission_id} is invalid: {reason}")]
    GangLaunchInvalid {
        /// Stable submission identity used for rank ids and hostfile state.
        submission_id: String,
        /// The invalid plan or admission fact.
        reason: String,
    },
    /// A gang launch failed and rollback could not prove that every newly
    /// created survivor stopped. Reconcile the named submission on its
    /// targets before retrying; existing ranks were not cancelled.
    #[error(
        "gang launch for submission {submission_id} failed: {source}; cleanup unresolved for {unresolved} rank(s), first job {first_job_id}: {reason}"
    )]
    GangCleanupUnresolved {
        /// Stable submission identity whose surviving ranks need inspection.
        submission_id: String,
        /// Original launch failure, preserved independently of rollback.
        source: Box<JobClientError>,
        /// Number of newly created ranks whose cleanup was not confirmed.
        unresolved: usize,
        /// First unresolved immutable job identity.
        first_job_id: String,
        /// Bounded diagnostic for the first unresolved cancellation.
        reason: String,
    },
    /// A log request exceeded the bounded slice protocol.
    #[error(
        "log read requested {requested} bytes, above the bounded per-frame ceiling of {ceiling} bytes"
    )]
    LogReadTooLarge {
        /// Bytes requested by the caller.
        requested: u64,
        /// Maximum bytes accepted in one frame.
        ceiling: u64,
    },
    /// A streaming log follow cannot make progress with an empty frame limit.
    #[error("log follow requires a positive per-frame byte limit")]
    LogFollowZeroBytes,
    /// A remote command exited non-zero.
    #[error("{operation} on {host} failed with exit {exit}: {stderr}")]
    RemoteFailed {
        /// What was being attempted.
        operation: String,
        /// Inventory name of the host.
        host: String,
        /// The remote exit code.
        exit: i32,
        /// Whatever the remote command said.
        stderr: String,
    },
    /// A job's metadata could not be read back.
    #[error("cannot read job {id} on {host}: {message}")]
    NoSuchJob {
        /// The job asked about.
        id: String,
        /// Inventory name of the host.
        host: String,
        /// What went wrong.
        message: String,
    },
    /// A job was written by a client speaking a different contract version.
    ///
    /// Refused rather than interpreted: `JobMeta` carries a `schema` field for
    /// exactly this, and reading a newer layout with an older reader is how a
    /// field that changed meaning becomes a wrong answer instead of an error.
    #[error(
        "job {id} on {host} was written under contract {found}, and this client speaks          {expected}; upgrade the client that reads it, or leave the job to the one that          launched it"
    )]
    SchemaMismatch {
        /// The job asked about.
        id: String,
        /// Inventory name of the host.
        host: String,
        /// What the record says.
        found: String,
        /// What this client speaks.
        expected: &'static str,
    },
    /// The job's `meta.json` is there and is not readable as one, or cannot be
    /// read at all (permissions, an unsearchable directory, an I/O error).
    ///
    /// Distinct from [`JobClientError::NoSuchJob`], which is what a *missing*
    /// record is, and the distinction is the point: a partial read used to
    /// surface as "no such job", so a live job became invisible and the error
    /// told the operator something false about their fleet. The record is
    /// written through `.tmp` plus `mv` so this should not happen from a
    /// concurrent read at all — which is why, if it does, saying what was
    /// actually found matters more than guessing.
    #[error(
        "job {id} on {host} has a meta.json that could not be read as one ({message}); the \
         job may well be running — check `spacedeck jobs --on {host}` before assuming it is gone"
    )]
    CorruptMetadata {
        /// The job asked about.
        id: String,
        /// Inventory name of the host.
        host: String,
        /// What the parser said.
        message: String,
    },
}

impl JobClientError {
    /// Returns the host where this failure originated, when known.
    ///
    /// [`Self::AcknowledgedRunProgress`] carries an acknowledged target in its
    /// own `host` field; this accessor follows its source so that target is not
    /// mistaken for the host where durable progress failed.
    #[must_use]
    pub fn host(&self) -> Option<&str> {
        match self {
            Self::Transport(error) => Some(error.host()),
            Self::Session(error) => match error {
                crate::session::SessionError::NoSuchSession { host, .. }
                | crate::session::SessionError::NotLocal { host }
                | crate::session::SessionError::MalformedPeek { host, .. } => Some(host),
                crate::session::SessionError::Transport { source, .. } => Some(source.host()),
                crate::session::SessionError::MalformedTarget { .. }
                | crate::session::SessionError::MalformedName { .. }
                | crate::session::SessionError::ZellijOptionLikeName { .. } => None,
            },
            Self::AcknowledgedRunProgress { source, .. }
            | Self::PartialGangLaunch { source, .. }
            | Self::GangCleanupUnresolved { source, .. } => source.host(),
            Self::WorkflowInvalid { host, .. }
            | Self::WorkflowFenceFailed { host, .. }
            | Self::AuthorityIdentityMismatch { host, .. }
            | Self::TokenProtocol { host, .. }
            | Self::TokenAuthorityUnavailable { host, .. }
            | Self::SubmissionRecordUnavailable { host, .. }
            | Self::SubmissionRecordConflict { host, .. }
            | Self::SubmissionRecordProtocol { host, .. }
            | Self::RunSidecarUnavailable { host, .. }
            | Self::RunSidecarProtocol { host, .. }
            | Self::RunRecordConflict { host, .. }
            | Self::JobsDegraded { host, .. }
            | Self::JobsUnsupported { host, .. }
            | Self::MemoryLimitUnavailable { host }
            | Self::NoMachineId { host }
            | Self::IdentityMismatch { host, .. }
            | Self::TooManyTenants { host, .. }
            | Self::NoCapacity { host, .. }
            | Self::TenantLeaseIndeterminate { host, .. }
            | Self::LaunchIndeterminate { host, .. }
            | Self::ManifestStoreIndeterminate { host, .. }
            | Self::IdempotencyConflict { host, .. }
            | Self::RemoteFailed { host, .. }
            | Self::NoSuchJob { host, .. }
            | Self::SchemaMismatch { host, .. }
            | Self::CorruptMetadata { host, .. } => Some(host),
            Self::Launch(_)
            | Self::Job(_)
            | Self::Authority(_)
            | Self::TokenAuthorityRequired
            | Self::RunAuthorityRequired
            | Self::RunNotFound { .. }
            | Self::RunCapacityFull { .. }
            | Self::ManifestTooLarge { .. }
            | Self::GangLaunchInvalid { .. }
            | Self::LogReadTooLarge { .. }
            | Self::LogFollowZeroBytes => None,
        }
    }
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
    pub run_id: Option<crate::run::RunId>,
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

struct GangAcknowledgementDisplay<'a>(&'a [GangRankAcknowledgement]);

impl std::fmt::Display for GangAcknowledgementDisplay<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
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
    pub(crate) plan: &'a crate::gang::GangPlan,
    pub(crate) admission: &'a crate::gang::Admission,
    pub(crate) gang_id: &'a str,
    pub(crate) submission_id: &'a str,
    pub(crate) created_at_ms: u64,
    pub(crate) options: &'a GangLaunchOptions,
    pub(crate) effective_environment: &'a crate::env::CapturedEnvironment,
}

/// Everything one `submit` needs to know about one job.
#[derive(Debug, Clone)]
pub struct SubmitRequest {
    /// The command, with every template already resolved.
    pub command: RenderedCommand,
    /// Working directory on the target.
    pub cwd: Option<String>,
    /// Environment. Values travel on stdin.
    pub env: std::collections::BTreeMap<String, String>,
    /// Human label.
    pub tag: Option<String>,
    /// The manifest this job came from, if any.
    pub manifest_id: Option<String>,
    /// Coordinated run identity for a manifest member, when present.
    pub run_id: Option<crate::run::RunId>,
    /// The gang this job is a rank of, if any.
    ///
    /// `JobMeta` has carried this field and `rank` since that change and `submit` set
    /// both to `None` unconditionally, so every rank of every gang recorded
    /// itself as belonging to no gang. They are `skip_serializing_if` fields,
    /// so the effect was not a wrong value but an absent one: a gang rank was
    /// indistinguishable from an ordinary job except by reading its axes.
    pub gang_id: Option<String>,
    /// This job's rank within its gang, if any.
    pub rank: Option<u32>,
    /// The axis values that produced it.
    pub axes: std::collections::BTreeMap<String, String>,
    /// Target-owned workflow authority attributable to this job, when it is a
    /// guarded zero-slot stage.
    pub workflow: Option<crate::workflow::Context>,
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
            env: std::collections::BTreeMap::new(),
            tag: None,
            manifest_id: None,
            run_id: None,
            gang_id: None,
            rank: None,
            axes: std::collections::BTreeMap::new(),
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
    fn parse(stdout: &str) -> Self {
        if stdout.trim().is_empty() {
            return Self::NoSuchJob;
        }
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
    pub capacity_policy: Option<crate::recovery::CapacityPolicy>,
}

impl Occupancy {
    /// Slots free for a new job.
    #[must_use]
    pub fn free(&self) -> u32 {
        self.capacity
            .saturating_sub(u32::try_from(self.held.len()).unwrap_or(u32::MAX))
    }
}

/// A client-side handle to the fleet's job engine.
pub struct JobClient<'a> {
    transport: &'a dyn Transport,
    contexts: ContextCache,
    authority: Option<TokenAuthority>,
}

/// One host's cached context and cold-probe turnstile.
///
/// The host copy is the cache identity. Inventory aliases are reusable, so a
/// changed destination or other host setting must not receive a context probed
/// for the old configuration. The value lock is held only for this host while
/// a cold probe runs; it is never held while acquiring the cache map lock.
#[derive(Debug)]
pub struct ContextEntry {
    host: Host,
    value: Mutex<ContextValue>,
}

impl ContextEntry {
    fn new(host: Host) -> Self {
        Self {
            host,
            value: Mutex::new(ContextValue::default()),
        }
    }
}

/// A host's raw probe and the stateful context derived from it.
///
/// The raw capability answer is useful to read-only fleet views even when a
/// host has no stable machine identity. The state root is deliberately kept
/// separate: only a capability answer with an identity may become a job
/// context. Both values share this one lock so a cold probe is single-flight
/// across `capabilities` and `context` callers.
#[derive(Debug, Default)]
struct ContextValue {
    capabilities: Option<Arc<Capabilities>>,
    context: Option<Arc<HostContext>>,
}

/// A per-host capability/context cache that outlives any one [`JobClient`].
///
/// A `JobClient` borrows its transport, so a long-lived process cannot simply
/// keep one: `serve` builds a client per request, and for a long time that
/// meant re-probing every host on every call — the capability cache and the
/// telemetry TTL never helped the one face built to have many viewers. The
/// cache is therefore its own value, shared by clone, and a client made with
/// [`JobClient::with_contexts`] inherits what earlier ones learned. Each map
/// value also serialises only the cold probe for its own host, so a slow host
/// cannot hold up probes for another one.
pub type ContextCache = Arc<Mutex<HashMap<String, Arc<ContextEntry>>>>;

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
    pub fn from_parts(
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

/// Why a cancel could not be resolved.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CancelError {
    /// Not exactly one of job, manifest, gang or `--all-mine` was given.
    #[error("give exactly one of job_id, manifest_id, gang_id or --all-mine")]
    Selector,
    /// A job id did not parse.
    #[error(transparent)]
    Job(#[from] crate::job::JobError),
}

/// Every retained job from one manifest, the hosts that could not be read, and
/// the records that could not be read.
///
/// Returned by [`JobClient::jobs_of_manifest_counted`]. A face that shows or
/// acts on these jobs has to know whether the list is complete: an empty
/// `jobs` beside a non-empty `unreachable` is "could not look", not "none".
#[derive(Debug, Default)]
pub struct ManifestJobs {
    /// `(host, meta, status)` for every job of the manifest on a host that was
    /// read completely, in the order the hosts were given.
    pub jobs: Vec<(String, JobMeta, JobStatus)>,
    /// Hosts whose poll or retained-metadata read failed, each with the first
    /// error, sorted by host name.
    pub unreachable: Vec<(String, JobClientError)>,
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
    /// in the requested manifest, keyed by host and job id. The public job
    /// tuple remains unchanged for compatibility; callers that need the
    /// diagnostic use [`Self::liveness_error`].
    pub liveness_errors: BTreeMap<(String, JobId), String>,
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
            .map(|(host, _)| host.clone())
            .collect()
    }

    /// Returns the liveness diagnostic for one matched manifest job, if the
    /// complete poll reported uncertain process liveness for it.
    #[must_use]
    pub fn liveness_error(&self, host: &str, id: &JobId) -> Option<&str> {
        self.liveness_errors
            .get(&(host.to_owned(), id.clone()))
            .map(String::as_str)
    }
}

/// Where a stored manifest was found, if anywhere, and whether the search was
/// complete.
///
/// Returned by [`JobClient::find_manifest_counted`].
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
    Unanswered(Vec<(String, JobClientError)>),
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
    pub targets: Vec<(&'h Host, JobId)>,
    /// The hosts whose poll failed, each with its typed error, sorted by host
    /// name.
    ///
    /// Empty for a single job id that an answering host reported: once the job
    /// has been found, a host that did not answer cannot change the answer.
    pub unreachable: Vec<(&'h Host, JobClientError)>,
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
            .map(|(host, _)| host.name.clone())
            .collect()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
