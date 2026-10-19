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
use std::fmt::Write as _;
use std::sync::Arc;

use base64::Engine as _;
use tokio::sync::{Mutex, mpsc};

use crate::capability::{self, Capabilities, JobSupport};
use crate::inventory::Host;
use crate::job::{JobId, JobMeta, JobStatus, LogSlice, PollReport, StateRoot};
use crate::launch::{
    self, LaunchSpec, PollScope, PruneCandidate, PruneIdentity, claim_slots_script, launch,
    log_script, occupancy_script, poll_script,
};
use crate::manifest::RenderedCommand;
use crate::render::{Script, WireCommand};
use crate::token::{AuthorityClaim, SubmissionRecord, TokenAuthority, TokenIdentity, TokenOwner};
use crate::transport::{BoxFuture, Chunk, Transport, TransportError};

pub mod run;

/// Maximum bytes returned by one log read or one frame in a follow stream.
///
/// The target-side log may be much larger, but every request and frame stays
/// bounded. A caller that needs more asks again with the returned offset.
pub const LOG_FOLLOW_CHUNK_BYTES: u64 = 256 * 1024;

/// Capacity of the channel between a transport and the log-follow parser.
///
/// The queue is deliberately finite: a fast target cannot turn a slow CLI
/// reader into unbounded memory growth.
const LOG_FOLLOW_QUEUE_CAPACITY: usize = 32;

/// Maximum size of one line in the private follow protocol.
///
/// A 256 KiB raw slice expands to about 350 KiB as base64, leaving room for
/// framing fields while still refusing a peer that sends an unbounded line.
const LOG_FOLLOW_FRAME_CEILING_BYTES: usize = 512 * 1024;

/// Marker written only after the target has completed the file and directory
/// fsync sequence below. Older authority records used a global `sync`, which
/// is not equivalent proof and must be rejected by new readers.
const AUTHORITY_DURABILITY_MARKER: &str = "python-fsync-v1";

/// Small target-side durability helper. `probe` flushes the nearest existing
/// ancestor without creating anything. `publish` fsyncs the temporary file,
/// atomically replaces the final file, fsyncs the final file, then flushes all
/// directory entries up to the filesystem root. Walking farther than the
/// state-root boundary is intentional: the shell may have created more than
/// one ancestor with `mkdir -p`, and the helper has no safe way to infer which
/// one was already present.
const AUTHORITY_DURABILITY_HELPER: &str = r#"import hashlib,os,sys

def directory_flags():
    return os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)

def sync_directory(path):
    fd = os.open(path, directory_flags())
    try:
        os.fsync(fd)
    finally:
        os.close(fd)

def nearest_existing(path):
    path = os.path.abspath(path)
    while not os.path.isdir(path):
        parent = os.path.dirname(path)
        if parent == path:
            raise OSError("no existing directory ancestor")
        path = parent
    return path

def sync_ancestors(path, anchor):
    path = os.path.abspath(os.path.dirname(path) or ".")
    anchor = os.path.abspath(anchor)
    while True:
        sync_directory(path)
        if path == anchor:
            return
        parent = os.path.dirname(path)
        if parent == path:
            raise OSError("durability anchor is not an ancestor")
        path = parent

if len(sys.argv) < 3:
    raise SystemExit(2)
try:
    mode = sys.argv[1]
    if mode == "probe":
        anchor = nearest_existing(sys.argv[2])
        sync_directory(anchor)
        print(anchor)
    elif mode == "digest" and len(sys.argv) == 3:
        digest = hashlib.sha256()
        digest.update(b"spacedeck/submission-record/v1\0")
        with open(sys.argv[2], "rb") as stream:
            while True:
                chunk = stream.read(1024 * 1024)
                if not chunk:
                    break
                digest.update(chunk)
        print(digest.hexdigest())
    elif mode == "publish" and len(sys.argv) == 5:
        temporary, final, anchor = sys.argv[2:]
        parent = os.path.dirname(final) or "."
        sync_directory(parent)
        fd = os.open(temporary, os.O_WRONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(temporary, final)
        fd = os.open(final, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        sync_ancestors(final, anchor)
    else:
        raise OSError("invalid durability helper invocation")
except (OSError, ValueError):
    raise SystemExit(1)
"#;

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
            | Self::NoMachineId { host }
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

fn prune_protocol_error(host: &Host, message: String) -> JobClientError {
    JobClientError::RemoteFailed {
        operation: "prune retention protocol".to_owned(),
        host: host.name.clone(),
        exit: 0,
        stderr: message,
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

struct IgnoreGangAcknowledgements;

impl GangAcknowledgementSink for IgnoreGangAcknowledgements {
    fn acknowledged(
        &mut self,
        _acknowledgement: GangRankAcknowledgement,
    ) -> BoxFuture<'_, Result<(), JobClientError>> {
        Box::pin(async { Ok(()) })
    }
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

/// One rank prepared for submission after every local check has passed.
struct PreparedGangRank {
    assignment: crate::gang::Assignment,
    host: Host,
    request: SubmitRequest,
}

/// Bounded rollback evidence: count every unresolved rank, retain one detail.
struct GangCleanupSummary {
    unresolved: usize,
    first_job_id: String,
    reason: String,
}

/// Target-independent artifacts ready for hostfile publication and rank
/// submission.
struct PreparedGangLaunch {
    rank_zero_host: Host,
    hostfile: String,
    hostfile_contents: String,
    ranks: Vec<PreparedGangRank>,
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

/// Where one gang's mpirun hostfile lives on the target.
///
/// It is published before the first rank starts, so it cannot live under the
/// rank-0 job directory (that directory is created by the rank launch). The
/// hashed submission component keeps arbitrary caller text out of the path
/// while making retries address the same immutable artifact.
fn hostfile_path(state_root: &str, submission_id: &str) -> String {
    let component = crate::token::fingerprint(submission_id.as_bytes());
    format!("{state_root}/gangs/{component}/hostfile")
}

/// Validates and wraps one workflow submission before the host is contacted.
///
/// The target guard remains authoritative, but rejecting malformed or
/// misattributed context here prevents an invalid request from even reaching a
/// capability probe or a slot/tenant mutation. Shell fragments are represented
/// as `sh -c` argv so their existing shell semantics and stdin environment are
/// preserved inside the workflow-owned descendant supervision.
fn prepare_workflow_command(
    host: &Host,
    request: &SubmitRequest,
) -> Result<Option<RenderedCommand>, JobClientError> {
    if request.workflow.is_none() && request.workflow_external_work {
        return Err(JobClientError::WorkflowInvalid {
            host: host.name.clone(),
            reason: "external-work policy requires a workflow context".to_owned(),
        });
    }
    match (&request.workflow, &request.workflow_stage) {
        (None, None) => Ok(None),
        (Some(context), Some(stage)) => {
            context
                .validate()
                .map_err(|error| JobClientError::WorkflowInvalid {
                    host: host.name.clone(),
                    reason: error.to_string(),
                })?;
            if context.host != host.name {
                return Err(JobClientError::WorkflowInvalid {
                    host: host.name.clone(),
                    reason: format!(
                        "context names host {:?}, selected inventory host is {:?}",
                        context.host, host.name
                    ),
                });
            }
            if context.state_base != host.state_root {
                return Err(JobClientError::WorkflowInvalid {
                    host: host.name.clone(),
                    reason: format!(
                        "context state_base {:?} does not match the selected host state base {:?}",
                        context.state_base, host.state_root
                    ),
                });
            }
            if request.slots != 0 {
                return Err(JobClientError::WorkflowInvalid {
                    host: host.name.clone(),
                    reason: "workflow jobs must request zero slots".to_owned(),
                });
            }
            let argv = match &request.command {
                RenderedCommand::Argv(argv) => {
                    if argv.is_empty() {
                        return Err(JobClientError::WorkflowInvalid {
                            host: host.name.clone(),
                            reason: "workflow command is empty".to_owned(),
                        });
                    }
                    argv.clone()
                }
                RenderedCommand::Shell(text) => {
                    if text.trim().is_empty() {
                        return Err(JobClientError::WorkflowInvalid {
                            host: host.name.clone(),
                            reason: "workflow command is empty".to_owned(),
                        });
                    }
                    vec!["sh".to_owned(), "-c".to_owned(), text.clone()]
                }
            };
            let guarded = crate::workflow::guarded_argv_with_external_work(
                context,
                stage,
                &argv,
                request.workflow_external_work,
            )
            .map_err(|error| JobClientError::WorkflowInvalid {
                host: host.name.clone(),
                reason: error.to_string(),
            })?;
            Ok(Some(RenderedCommand::Argv(guarded)))
        }
        (Some(_), None) => Err(JobClientError::WorkflowInvalid {
            host: host.name.clone(),
            reason: "workflow_stage is required when workflow context is set".to_owned(),
        }),
        (None, Some(_)) => Err(JobClientError::WorkflowInvalid {
            host: host.name.clone(),
            reason: "workflow context is required when workflow_stage is set".to_owned(),
        }),
    }
}

/// Checks the identity observed by the ordinary capability probe before a
/// guarded launch. The target guard repeats this check under its own lock.
fn check_current_workflow_context(
    host: &Host,
    context: &HostContext,
    request: &SubmitRequest,
) -> Result<(), JobClientError> {
    let Some(workflow) = &request.workflow else {
        return Ok(());
    };
    let machine_id = context.capabilities.machine_id.as_deref();
    if machine_id != Some(workflow.machine_id.as_str()) {
        return Err(JobClientError::WorkflowInvalid {
            host: host.name.clone(),
            reason: format!(
                "context machine_id {:?} does not match the current target identity {:?}",
                workflow.machine_id, machine_id
            ),
        });
    }
    let boot_id = context.capabilities.boot_id.as_deref();
    if boot_id != Some(workflow.boot_id.as_str()) {
        return Err(JobClientError::WorkflowInvalid {
            host: host.name.clone(),
            reason: format!(
                "context boot_id {:?} does not match the current target boot {:?}",
                workflow.boot_id, boot_id
            ),
        });
    }
    Ok(())
}

/// Verifies the target's positive quiescence proof after workflow fencing.
fn workflow_fence_confirmed(response: &crate::workflow::Response) -> Result<(), String> {
    let lease = response
        .lease
        .as_ref()
        .ok_or_else(|| "fence response omitted the retained lease".to_owned())?;
    if lease.state != "fenced" {
        return Err(format!(
            "fence response reported lease state {:?}",
            lease.state
        ));
    }
    if let Some(stage) = lease
        .stages
        .iter()
        .find(|stage| matches!(stage.state.as_str(), "launching" | "running" | "uncertain"))
    {
        return Err(format!(
            "fenced lease still reports stage {:?} in state {:?}",
            stage.stage_id, stage.state
        ));
    }
    Ok(())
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

/// The private line protocol emitted by [`log_follow_script`].
///
/// A frame is `slice<TAB>generation<TAB>size<TAB>offset<TAB>status<TAB>data`.
/// `data` is base64, so arbitrary log bytes cannot create a second frame or
/// split a UTF-8 protocol field. The offset names the first byte in `data`;
/// the parser keeps a partial scalar until the next frame.
struct LogFollowDecoder {
    cursor: u64,
    generation: Option<u64>,
    pending: Vec<u8>,
    frame: String,
    seen: bool,
    max_bytes: usize,
}

impl LogFollowDecoder {
    fn new(offset: u64, max_bytes: usize) -> Self {
        Self {
            cursor: offset,
            generation: None,
            pending: Vec::new(),
            frame: String::new(),
            seen: false,
            max_bytes,
        }
    }

    fn next_offset(&self) -> u64 {
        self.cursor
            .saturating_sub(u64::try_from(self.pending.len()).unwrap_or(u64::MAX))
    }

    fn generation(&self) -> u64 {
        self.generation.unwrap_or_default()
    }

    fn finish(&self) -> Result<(), JobClientError> {
        if self.frame.is_empty() {
            Ok(())
        } else {
            Err(malformed_log_follow(
                "log follow ended in the middle of a frame",
            ))
        }
    }

    fn parse_frame(&mut self, line: &str) -> Result<Option<LogFollowRecord>, JobClientError> {
        let line = line.strip_suffix('\r').unwrap_or(line);
        let fields: Vec<&str> = line.split('\t').collect();
        if fields.len() != 6 || fields[0] != "slice" {
            return Err(malformed_log_follow(format!(
                "expected six fields in a slice frame, got {}",
                fields.len()
            )));
        }
        let generation = log_follow_number(fields[1], "generation")?;
        let size = log_follow_number(fields[2], "log size")?;
        let start = log_follow_number(fields[3], "frame offset")?;
        let status = JobStatus::parse(fields[4])?;
        let raw = base64::engine::general_purpose::STANDARD
            .decode(fields[5])
            .map_err(|_| malformed_log_follow("slice data is not valid base64"))?;
        if raw.len() > self.max_bytes {
            return Err(malformed_log_follow(format!(
                "slice carries {} bytes, above the {} byte frame ceiling",
                raw.len(),
                self.max_bytes
            )));
        }

        let generation_changed = if !self.seen {
            // The target clamps an offset beyond the current file size to the
            // end before taking its snapshot. An empty first frame may
            // therefore start below the requested cursor; accepting that
            // specific case keeps a follower from treating an ordinary
            // caught-up request as a protocol failure.
            let clamped = raw.is_empty() && start == size && start < self.cursor;
            if start != self.cursor && !clamped {
                return Err(malformed_log_follow(format!(
                    "first frame starts at {start}, expected {}",
                    self.cursor
                )));
            }
            if clamped {
                self.cursor = start;
            }
            self.seen = true;
            self.generation = Some(generation);
            false
        } else if self.generation == Some(generation) {
            if start != self.cursor {
                return Err(malformed_log_follow(format!(
                    "frame starts at {start}, expected {}",
                    self.cursor
                )));
            }
            false
        } else {
            // A generation change invalidates every old byte offset. The
            // target resets the cursor to zero before emitting the new frame;
            // accepting a non-zero reset would silently skip the new prefix.
            if start != 0 {
                return Err(malformed_log_follow(format!(
                    "generation changed to {generation} without resetting the offset"
                )));
            }
            self.pending.clear();
            self.cursor = 0;
            self.generation = Some(generation);
            true
        };

        if start > size {
            return Err(malformed_log_follow(format!(
                "frame offset {start} is past the reported log size {size}"
            )));
        }
        let end = start
            .checked_add(u64::try_from(raw.len()).unwrap_or(u64::MAX))
            .ok_or_else(|| malformed_log_follow("slice offset overflow"))?;
        if end > size {
            return Err(malformed_log_follow(format!(
                "slice ends at {end}, past the reported log size {size}"
            )));
        }

        let mut combined = std::mem::take(&mut self.pending);
        combined.extend_from_slice(&raw);
        let complete = match std::str::from_utf8(&combined) {
            Err(error) if error.error_len().is_none() => error.valid_up_to(),
            Ok(_) | Err(_) => combined.len(),
        };
        let data = combined[..complete].to_vec();
        self.pending = combined[complete..].to_vec();
        self.cursor = start.saturating_add(u64::try_from(raw.len()).unwrap_or(u64::MAX));
        let next_offset = self
            .next_offset()
            .min(size)
            .max(start.saturating_sub(u64::try_from(self.pending.len()).unwrap_or(u64::MAX)));

        // A frame with only a partial scalar is held until the next one. An
        // empty frame still matters when it carries a generation change or a
        // terminal status, because those are the events that close a follow.
        let should_emit = generation_changed
            || !data.is_empty()
            || (raw.is_empty() && self.pending.is_empty())
            || status.is_terminal();
        if !should_emit {
            return Ok(None);
        }
        Ok(Some(LogFollowRecord {
            slice: LogSlice {
                data,
                next_offset,
                size,
                generation,
            },
            status,
        }))
    }
}

fn log_follow_number(value: &str, field: &str) -> Result<u64, JobClientError> {
    value
        .parse()
        .map_err(|_| malformed_log_follow(format!("invalid {field} {value:?}")))
}

fn malformed_log_follow(reason: impl Into<String>) -> JobClientError {
    JobClientError::Job(crate::job::JobError::MalformedPoll {
        reason: reason.into(),
    })
}

fn check_log_bound(max_bytes: u64) -> Result<(), JobClientError> {
    if max_bytes > LOG_FOLLOW_CHUNK_BYTES {
        return Err(JobClientError::LogReadTooLarge {
            requested: max_bytes,
            ceiling: LOG_FOLLOW_CHUNK_BYTES,
        });
    }
    Ok(())
}

/// Delivers complete private-protocol frames to a bounded consumer.
async fn dispatch_log_follow_chunk(
    chunk: Chunk,
    decoder: &mut LogFollowDecoder,
    records: &mpsc::Sender<LogFollowRecord>,
    terminal: &mut Option<JobStatus>,
) -> Result<bool, JobClientError> {
    if chunk.stream != crate::contract::Stream::Stdout {
        // The follow command reserves stdout for its framed protocol. Any
        // diagnostic on stderr is transport metadata, not log data.
        return Ok(true);
    }
    if decoder.frame.len().saturating_add(chunk.text.len()) > LOG_FOLLOW_FRAME_CEILING_BYTES {
        return Err(malformed_log_follow(
            "log follow frame exceeded the bounded protocol ceiling",
        ));
    }
    decoder.frame.push_str(&chunk.text);
    while let Some(end) = decoder.frame.find('\n') {
        let line: String = decoder.frame.drain(..=end).collect();
        let line = line.trim_end_matches(['\n', '\r']);
        let Some(record) = decoder.parse_frame(line)? else {
            continue;
        };
        if record.status.is_terminal() {
            *terminal = Some(record.status.clone());
        }
        if records.send(record).await.is_err() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Generates the bounded target-side command for a long-lived log follow.
///
/// The command emits one base64-framed snapshot whenever bytes, generation or
/// terminal status changes. It keeps its cursor in the remote shell, so a
/// caught-up follower consumes one SSH channel rather than reopening an exec
/// every half second. A terminal frame is emitted after the log reaches its
/// current end, then the command exits cleanly.
fn log_follow_script(
    state_root: &StateRoot,
    id: &JobId,
    stderr: bool,
    offset: u64,
    max_bytes: u64,
) -> String {
    let file = if stderr { "stderr.log" } else { "stdout.log" };
    let directory = crate::render::sh_quote(&state_root.job_dir(id));
    let mut script = String::new();
    let _ = writeln!(script, "SD_D={directory}");
    let _ = writeln!(script, "SD_F=\"$SD_D/{file}\"");
    let _ = writeln!(script, "SD_O={offset}");
    let _ = writeln!(script, "SD_MAX={max_bytes}");
    let _ = writeln!(script, "SD_LAST_G=");
    let _ = writeln!(script, "SD_FIRST=1");
    let _ = writeln!(script, "SD_WAIT=0");
    let _ = writeln!(script, "SD_TMP=\"$SD_D/.spacedeck-follow.$$\"");
    let _ = writeln!(script, "SD_ENC=\"$SD_D/.spacedeck-follow.$$.b64\"");
    let _ = writeln!(
        script,
        "trap 'rm -f \"$SD_TMP\" \"$SD_ENC\"; exit 143' HUP INT TERM"
    );
    let _ = writeln!(script, "trap 'rm -f \"$SD_TMP\" \"$SD_ENC\"' EXIT");
    let _ = writeln!(script, "while :; do");
    let _ = writeln!(
        script,
        "  SD_G=$(cat \"$SD_D/log_generation\" 2>/dev/null || echo 0)"
    );
    let _ = writeln!(script, "  case \"$SD_G\" in *[!0-9]*|'') exit 70;; esac");
    // The watcher holds `log_trimming` from before its generation bump until
    // the trimmed bytes are in place; reading the old head there would label it
    // with the new generation. A marker that outlives about two seconds was
    // left by a killed watcher and is ignored until it next disappears.
    let _ = writeln!(script, "  if [ -e \"$SD_D/log_trimming\" ]; then");
    let _ = writeln!(
        script,
        "    if [ \"$SD_WAIT\" -lt 20 ]; then SD_WAIT=$((SD_WAIT + 1)); sleep 0.1 || exit 70; continue; fi"
    );
    let _ = writeln!(script, "  else SD_WAIT=0; fi");
    let _ = writeln!(script, "  SD_PO=$SD_O");
    let _ = writeln!(script, "  SD_PLG=$SD_LAST_G");
    let _ = writeln!(
        script,
        "  SD_S=$(wc -c <\"$SD_F\" 2>/dev/null | tr -d '[:space:]' || echo 0)"
    );
    let _ = writeln!(script, "  case \"$SD_S\" in *[!0-9]*|'') SD_S=0;; esac");
    let _ = writeln!(script, "  case \"$SD_O\" in *[!0-9]*|'') exit 70;; esac");
    let _ = writeln!(script, "  SD_CHANGED=0");
    let _ = writeln!(script, "  SD_CLAMPED=0");
    let _ = writeln!(
        script,
        "  if [ -n \"$SD_LAST_G\" ] && [ \"$SD_G\" != \"$SD_LAST_G\" ]; then SD_O=0; SD_CHANGED=1; fi"
    );
    let _ = writeln!(script, "  SD_LAST_G=$SD_G");
    // Compare decimal strings before entering shell arithmetic. POSIX `test`
    // has no portable string-order operator, and a caller-supplied u64 offset
    // must not wrap while it is being clamped to the file size. A first-pass
    // clamp is reported by an empty frame at the end: the decoder adopts only
    // an empty first frame below its cursor, so bytes appended before the
    // next sample would otherwise arrive at an offset it refuses.
    let _ = writeln!(
        script,
        "  if [ \"${{#SD_O}}\" -gt \"${{#SD_S}}\" ] || {{ [ \"${{#SD_O}}\" -eq \"${{#SD_S}}\" ] && [ \"$SD_O\" != \"$SD_S\" ] && [ \"$(printf '%s\\n%s\\n' \"$SD_O\" \"$SD_S\" | LC_ALL=C sort | tail -n 1)\" = \"$SD_O\" ]; }}; then SD_O=$SD_S; [ -n \"$SD_FIRST\" ] && SD_CLAMPED=1; fi"
    );
    let _ = writeln!(script, "  : >\"$SD_TMP\" 2>/dev/null || exit 70");
    let _ = writeln!(script, "  if [ \"$SD_O\" != \"$SD_S\" ]; then");
    // Stop at the size sampled above: a running job appends in between, and
    // bytes past it made the frame malformed and ended the follow.
    let _ = writeln!(script, "    SD_R=$((SD_S - SD_O))");
    let _ = writeln!(script, "    [ \"$SD_R\" -gt \"$SD_MAX\" ] && SD_R=$SD_MAX");
    let _ = writeln!(
        script,
        "    tail -c +$((SD_O + 1)) \"$SD_F\" 2>/dev/null | head -c \"$SD_R\" >\"$SD_TMP\" || exit 70"
    );
    let _ = writeln!(script, "  fi");
    // A trim that began after the marker check moved the generation first, so
    // a changed generation means these bytes may be either side of it.
    let _ = writeln!(
        script,
        "  if [ \"$(cat \"$SD_D/log_generation\" 2>/dev/null || echo 0)\" != \"$SD_G\" ]; then SD_O=$SD_PO; SD_LAST_G=$SD_PLG; continue; fi"
    );
    let _ = writeln!(
        script,
        "  SD_N=$(wc -c <\"$SD_TMP\" 2>/dev/null | tr -d '[:space:]' || echo 0)"
    );
    let _ = writeln!(script, "  case \"$SD_N\" in *[!0-9]*|'') exit 70;; esac");
    let _ = writeln!(
        script,
        "  base64 <\"$SD_TMP\" >\"$SD_ENC\" 2>/dev/null || exit 70"
    );
    let _ = writeln!(
        script,
        "  SD_DATA=$(tr -d '\\r\\n' <\"$SD_ENC\") || exit 70"
    );
    let _ = writeln!(
        script,
        "  SD_ST=$(cat \"$SD_D/status\" 2>/dev/null || echo launching)"
    );
    let _ = writeln!(script, "  SD_TERM=0");
    let _ = writeln!(
        script,
        "  case \"$SD_ST\" in exited:*|killed|unkillable|lost) SD_TERM=1;; esac"
    );
    let _ = writeln!(
        script,
        "  if [ \"$SD_N\" -gt 0 ] || [ \"$SD_CHANGED\" -eq 1 ] || [ \"$SD_CLAMPED\" -eq 1 ] || [ \"$SD_TERM\" -eq 1 ]; then printf 'slice\\t%s\\t%s\\t%s\\t%s\\t%s\\n' \"$SD_G\" \"$SD_S\" \"$SD_O\" \"$SD_ST\" \"$SD_DATA\"; fi"
    );
    let _ = writeln!(script, "  SD_O=$((SD_O + SD_N))");
    let _ = writeln!(script, "  SD_FIRST=");
    let _ = writeln!(script, "  rm -f \"$SD_TMP\" \"$SD_ENC\"");
    let _ = writeln!(
        script,
        "  if [ \"$SD_TERM\" -eq 1 ] && [ \"$SD_O\" -ge \"$SD_S\" ]; then exit 0; fi"
    );
    let _ = writeln!(script, "  sleep 0.5 || exit 70");
    let _ = writeln!(script, "done");
    script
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

impl<'a> JobClient<'a> {
    /// Creates a client over a transport, with a cache of its own.
    #[must_use]
    pub fn new(transport: &'a dyn Transport) -> Self {
        Self {
            transport,
            contexts: ContextCache::default(),
            authority: None,
        }
    }

    /// Creates a client sharing an existing capability cache.
    ///
    /// For a process that answers many requests over one transport. The cache
    /// is keyed by inventory name and invalidated when a host's `boot_id`
    /// changes, so a rebooted machine is re-probed rather than remembered
    /// wrongly.
    #[must_use]
    pub fn with_contexts(transport: &'a dyn Transport, contexts: ContextCache) -> Self {
        Self {
            transport,
            contexts,
            authority: None,
        }
    }

    /// Creates a client with a stable target-side token authority.
    ///
    /// The authority is deliberately supplied independently from a placement
    /// host set. Callers that load an inventory should pass its complete
    /// configured authority here before claiming an idempotency token.
    #[must_use]
    pub fn with_authority(transport: &'a dyn Transport, authority: TokenAuthority) -> Self {
        Self {
            transport,
            contexts: ContextCache::default(),
            authority: Some(authority),
        }
    }

    /// Alias for [`Self::with_authority`] for callers that prefer constructor
    /// names which distinguish it from [`Self::new`].
    #[must_use]
    pub fn new_with_authority(transport: &'a dyn Transport, authority: TokenAuthority) -> Self {
        Self::with_authority(transport, authority)
    }

    /// Creates a client sharing a context cache and using a stable authority.
    #[must_use]
    pub fn with_contexts_and_authority(
        transport: &'a dyn Transport,
        contexts: ContextCache,
        authority: TokenAuthority,
    ) -> Self {
        Self {
            transport,
            contexts,
            authority: Some(authority),
        }
    }

    /// Alias for [`Self::with_contexts_and_authority`].
    #[must_use]
    pub fn with_contexts_authority(
        transport: &'a dyn Transport,
        contexts: ContextCache,
        authority: TokenAuthority,
    ) -> Self {
        Self::with_contexts_and_authority(transport, contexts, authority)
    }

    /// This client's capability cache, to hand to the next client.
    #[must_use]
    pub fn contexts(&self) -> ContextCache {
        Arc::clone(&self.contexts)
    }

    /// The configured stable token authority, if this client has one.
    #[must_use]
    pub fn authority(&self) -> Option<&TokenAuthority> {
        self.authority.as_ref()
    }

    /// Forgets what was probed about `host`.
    ///
    /// Called when a host's `boot_id` no longer matches what the cached
    /// context was probed against: everything in it — the state root, the
    /// wire encoding, what the host can do — was true of a machine that has
    /// since restarted.
    pub async fn forget(&self, host: &str) {
        // Remove the entry from the map first, without awaiting its per-host
        // lock. A probe already in flight keeps its own entry alive for its
        // caller, while the next caller gets a fresh turnstile and cannot be
        // blocked by that probe.
        self.contexts.lock().await.remove(host);
    }

    /// The raw capabilities measured on `host`.
    ///
    /// Successful probe answers are cached even when they cannot authorize a
    /// job state root, such as a host with no machine identity. Transport and
    /// parse failures are left uncached so a later caller may retry. The same
    /// per-host lock as [`Self::context`] covers the cold probe, including
    /// callers that share this cache through another `JobClient`.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`] when the host could not be probed.
    pub async fn capabilities(&self, host: &Host) -> Result<Arc<Capabilities>, JobClientError> {
        let entry = self.context_entry(host).await;
        self.capabilities_for_entry(entry, host).await
    }

    /// The transport this client reaches hosts through, for a sampler that
    /// rides the same connections.
    #[must_use]
    pub fn transport(&self) -> &'a dyn Transport {
        self.transport
    }

    /// Reads a fresh GPU recovery observation and applies the host's capacity
    /// policy. Recovery is intentionally independent from the cached context:
    /// a card may enter or leave recovery while all ordinary host capability
    /// facts remain unchanged. An inventory that omitted its GPU count still
    /// gets a recovery read when the cached capability probe measured GPUs;
    /// the returned policy always applies to the original inventory host so a
    /// measured count cannot silently change configured capacity.
    pub async fn capacity_policy(&self, host: &Host) -> crate::recovery::CapacityPolicy {
        let recovery = if host.gpus > 0 {
            crate::recovery::probe(self.transport, host).await
        } else {
            let capabilities = match self.capabilities(host).await {
                Ok(capabilities) => capabilities,
                Err(error) => {
                    return crate::recovery::CapacityPolicy::for_host(
                        host,
                        crate::recovery::GpuRecovery::unknown(format!(
                            "GPU count capability probe failed: {error}"
                        )),
                    );
                }
            };
            match capabilities.gpu_count {
                Some(count) if count > 0 => {
                    let mut measured = host.clone();
                    measured.gpus = count;
                    crate::recovery::probe(self.transport, &measured).await
                }
                Some(_) => crate::recovery::GpuRecovery::unsupported(),
                None if capabilities.gpu_tool.is_none() => {
                    crate::recovery::GpuRecovery::unsupported()
                }
                None => crate::recovery::GpuRecovery::unknown(
                    "GPU count capability probe did not establish a count",
                ),
            }
        };
        crate::recovery::CapacityPolicy::for_host(host, recovery)
    }

    /// The per-host context, probing on first use.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`] when the host cannot be reached.
    pub async fn context(&self, host: &Host) -> Result<Arc<HostContext>, JobClientError> {
        let entry = self.context_entry(host).await;
        let capabilities = self
            .capabilities_for_entry(Arc::clone(&entry), host)
            .await?;

        let mut value = entry.value.lock().await;
        if let Some(cached) = value.context.as_ref() {
            return Ok(Arc::clone(cached));
        }

        // Refused rather than pooled under a constant: see `NoMachineId`.
        let machine_id = capabilities
            .machine_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| JobClientError::NoMachineId {
                host: host.name.clone(),
            })?;
        let state_root = match &host.state_root {
            Some(base) => StateRoot::under(base, machine_id),
            None => StateRoot::new(&capabilities.home, machine_id),
        };
        let context = Arc::new(HostContext {
            wire: capabilities.wire_command(),
            capabilities: (*capabilities).clone(),
            state_root,
        });
        value.context = Some(Arc::clone(&context));
        Ok(context)
    }

    /// Finds the cache entry for the exact host configuration.
    ///
    /// Replacing an entry when any host setting changes gives the new
    /// configuration an independent turnstile. A probe for an old destination
    /// therefore cannot stall or populate the new one.
    async fn context_entry(&self, host: &Host) -> Arc<ContextEntry> {
        let mut contexts = self.contexts.lock().await;
        match contexts.get(&host.name) {
            Some(entry) if entry.host == *host => Arc::clone(entry),
            _ => {
                let entry = Arc::new(ContextEntry::new(host.clone()));
                contexts.insert(host.name.clone(), Arc::clone(&entry));
                entry
            }
        }
    }

    /// Reads or fills the raw capability half of one cache entry.
    async fn capabilities_for_entry(
        &self,
        entry: Arc<ContextEntry>,
        host: &Host,
    ) -> Result<Arc<Capabilities>, JobClientError> {
        let mut value = entry.value.lock().await;
        if let Some(cached) = value.capabilities.as_ref() {
            return Ok(Arc::clone(cached));
        }

        // Failed or cancelled initialisers leave `capabilities` empty, so the
        // next caller retries. The guard is also the shared turnstile between
        // raw capability readers and context builders.
        let capabilities = Arc::new(capability::probe(self.transport, host).await?);
        value.capabilities = Some(Arc::clone(&capabilities));
        Ok(capabilities)
    }

    /// Resolves and freshly probes the configured authority host.
    ///
    /// A cached context is useful for ordinary fleet operations, but a pinned
    /// authority is an identity boundary: checking a stale machine id after a
    /// host replacement could publish claims into a different machine's state.
    /// Forget and probe this host for every authority operation.
    async fn authority_context<'i>(
        &self,
        authority: &TokenAuthority,
        inventory: &'i [Host],
    ) -> Result<(&'i Host, Arc<HostContext>), JobClientError> {
        authority.validate()?;
        let host = authority.host(inventory)?;
        self.forget(&host.name).await;
        let context = match self.context(host).await {
            Ok(context) => context,
            Err(JobClientError::NoMachineId { .. }) => {
                return Err(JobClientError::AuthorityIdentityMismatch {
                    host: host.name.clone(),
                    found: String::new(),
                    expected: authority.machine_id.clone(),
                });
            }
            Err(error) => return Err(error),
        };
        let actual = context
            .capabilities
            .machine_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
            .unwrap_or_default();
        if actual != authority.machine_id {
            return Err(JobClientError::AuthorityIdentityMismatch {
                host: host.name.clone(),
                found: actual.to_owned(),
                expected: authority.machine_id.clone(),
            });
        }
        Ok((host, context))
    }

    /// Runs one already-rendered script on a host and returns its stdout.
    async fn exec(
        &self,
        host: &Host,
        context: &HostContext,
        operation: &str,
        script: &str,
        stdin: Option<&[u8]>,
    ) -> Result<String, JobClientError> {
        let outcome = self
            .transport
            .exec(host, &context.wire.render(script), stdin)
            .await?;
        if outcome.truncated {
            return Err(JobClientError::RemoteFailed {
                operation: operation.to_owned(),
                host: host.name.clone(),
                exit: outcome.exit.unwrap_or(-1),
                stderr: "the remote response exceeded the output ceiling and may be incomplete"
                    .to_owned(),
            });
        }
        match outcome.exit {
            Some(0) => Ok(outcome.stdout),
            // No exit status means the channel ended without one — the peer
            // dropped, or the command was signalled. Whatever arrived is a
            // *prefix*, and every parser below this point reads a prefix as a
            // complete answer: a truncated poll is a job that has vanished from
            // the listing, a truncated cancel is `no_such_job`. `exec.rs` has
            // always called this a failure for `run`; the job path treated it
            // as success, which is the same evidence read two ways.
            None => Err(JobClientError::RemoteFailed {
                operation: operation.to_owned(),
                host: host.name.clone(),
                exit: -1,
                stderr: "the remote command ended without an exit status, so its \
                         output may be incomplete"
                    .to_owned(),
            }),
            Some(exit) => Err(JobClientError::RemoteFailed {
                operation: operation.to_owned(),
                host: host.name.clone(),
                exit,
                stderr: outcome.stderr.trim().to_owned(),
            }),
        }
    }

    /// Claims slots, launches the job, and returns its id.
    ///
    /// The ordering is the contract: slots are claimed *before* the launch, and
    /// the job's `meta.json` records which ones, so the supervisor can release
    /// exactly those and a reclaimer can tell whose lease it is looking at. A
    /// launch that fails after the claim gives the slots straight back rather
    /// than leaking them.
    ///
    /// # Errors
    ///
    /// [`JobClientError::JobsDegraded`] for a host that needs `--allow-degraded`,
    /// [`JobClientError::JobsUnsupported`] for one that cannot carry jobs at all,
    /// [`JobClientError::NoCapacity`] when the slots could not be claimed, and
    /// [`JobClientError::Transport`] for anything the network did.
    pub async fn submit(
        &self,
        host: &Host,
        request: &SubmitRequest,
    ) -> Result<JobId, JobClientError> {
        self.submit_with_origin(host, request)
            .await
            .map(|(id, _)| id)
    }

    /// Submits one job and records whether this invocation created its target
    /// record. Gang rollback must cancel only records it owns: a concurrent
    /// retry can reconcile an already-created rank successfully.
    pub(crate) async fn submit_with_origin(
        &self,
        host: &Host,
        request: &SubmitRequest,
    ) -> Result<(JobId, SubmitOrigin), JobClientError> {
        let guarded_command = prepare_workflow_command(host, request)?;
        let mut effective_request = request.clone();
        if let Some(command) = guarded_command {
            effective_request.command = command;
        }
        let context = self.context(host).await?;
        check_current_workflow_context(host, &context, &effective_request)?;
        Self::check_job_support(host, &context, &effective_request)?;

        let id = effective_request.id.clone().unwrap_or_else(JobId::mint);
        if effective_request.id.is_some() {
            match self.existing_job_state(host, &context, &id).await? {
                ExistingJobState::Absent => {}
                ExistingJobState::Present => {
                    let expected =
                        Self::launch_spec(&context, host, &id, &effective_request, Vec::new());
                    return self
                        .reconcile_existing_submission(
                            host,
                            &context,
                            &id,
                            &expected,
                            expected_slot_count(&effective_request),
                        )
                        .await
                        .map(|id| (id, SubmitOrigin::Existing));
                }
                ExistingJobState::Indeterminate { reason } => {
                    return Err(JobClientError::LaunchIndeterminate {
                        id: id.to_string(),
                        host: host.name.clone(),
                        reason,
                    });
                }
            }
        }
        let lease_claim = self
            .claim_submission_leases(&context, host, &id, &effective_request)
            .await?;
        let slots = match lease_claim {
            SlotClaim::Claimed(slots) => slots,
            SlotClaim::Existing => {
                // Another caller won the target-side id gate. It has not
                // necessarily published metadata yet, so reconcile the
                // existing identity and preserve an indeterminate outcome
                // instead of acquiring a second GPU lease.
                let expected =
                    Self::launch_spec(&context, host, &id, &effective_request, Vec::new());
                return self
                    .reconcile_existing_submission(
                        host,
                        &context,
                        &id,
                        &expected,
                        expected_slot_count(&effective_request),
                    )
                    .await
                    .map(|id| (id, SubmitOrigin::Existing));
            }
        };
        let spec = Self::launch_spec(&context, host, &id, &effective_request, slots.clone());
        self.launch_submission(host, &context, &id, &slots, &spec)
            .await
    }

    /// Probes whether a deterministic job id already has a target-side job
    /// directory, without claiming leases or launching. Coordinated gang
    /// retries use it to find ranks whose target acknowledgement was never
    /// recorded, before any missing peer can launch.
    pub(crate) async fn deterministic_job_state(
        &self,
        host: &Host,
        id: &JobId,
    ) -> Result<ExistingJobState, JobClientError> {
        let context = self.context(host).await?;
        self.existing_job_state(host, &context, id).await
    }

    /// Reads the target-side job directory marker before acquiring another
    /// lease for a deterministic retry. A marker without complete metadata is
    /// deliberately indeterminate: a retry must not create a second job while
    /// trying to repair the first one.
    async fn existing_job_state(
        &self,
        host: &Host,
        context: &HostContext,
        id: &JobId,
    ) -> Result<ExistingJobState, JobClientError> {
        let script = existing_job_probe_script(&context.state_root, id);
        let out = match self
            .exec(host, context, "job identity probe", &script, None)
            .await
        {
            Ok(out) => out,
            Err(error) => {
                return Ok(ExistingJobState::Indeterminate {
                    reason: format!("job identity probe failed: {error}"),
                });
            }
        };
        let mut result = None;
        for line in out.lines() {
            let line = line.trim();
            let value = line.strip_prefix("result=").ok_or_else(|| {
                JobClientError::LaunchIndeterminate {
                    id: id.to_string(),
                    host: host.name.clone(),
                    reason: "job identity probe returned a malformed answer".to_owned(),
                }
            })?;
            if result.replace(value).is_some() {
                return Ok(ExistingJobState::Indeterminate {
                    reason: "job identity probe returned duplicate results".to_owned(),
                });
            }
        }
        match result {
            Some("absent") => Ok(ExistingJobState::Absent),
            Some("present") => Ok(ExistingJobState::Present),
            Some("indeterminate") | None => Ok(ExistingJobState::Indeterminate {
                reason: "job identity probe could not establish directory ownership".to_owned(),
            }),
            Some(other) => Ok(ExistingJobState::Indeterminate {
                reason: format!("job identity probe returned unknown result {other:?}"),
            }),
        }
    }

    /// Confirms that an existing deterministic id belongs to this exact
    /// submission. A matching id alone is not enough: explicit ids remain a
    /// public API and changed commands must be reported as a conflict.
    async fn reconcile_existing_submission(
        &self,
        host: &Host,
        context: &HostContext,
        id: &JobId,
        expected: &LaunchSpec,
        expected_slots: usize,
    ) -> Result<JobId, JobClientError> {
        let meta = match self.meta(host, id).await {
            Ok(meta) => meta,
            Err(JobClientError::NoSuchJob { .. }) => {
                return Err(JobClientError::LaunchIndeterminate {
                    id: id.to_string(),
                    host: host.name.clone(),
                    reason: "job directory exists but its metadata is not published".to_owned(),
                });
            }
            Err(error) => return Err(error),
        };
        if !metadata_matches(&meta, &expected.meta, expected_slots) {
            return Err(JobClientError::IdempotencyConflict {
                id: id.to_string(),
                host: host.name.clone(),
                reason: "job metadata differs from the deterministic retry".to_owned(),
            });
        }
        let command = Self::existing_command(context, id);
        let actual = match self
            .exec(host, context, "job identity command", &command, None)
            .await
        {
            Ok(actual) => actual,
            Err(error) => {
                return Err(JobClientError::LaunchIndeterminate {
                    id: id.to_string(),
                    host: host.name.clone(),
                    reason: format!("existing job command could not be reconciled: {error}"),
                });
            }
        };
        let expected_command = command_record(&expected.command).map_err(|error| {
            JobClientError::IdempotencyConflict {
                id: id.to_string(),
                host: host.name.clone(),
                reason: format!("submission command could not be encoded: {error}"),
            }
        })?;
        if actual.trim_end() != expected_command {
            return Err(JobClientError::IdempotencyConflict {
                id: id.to_string(),
                host: host.name.clone(),
                reason: "job command differs from the deterministic retry".to_owned(),
            });
        }
        // `meta.json` intentionally does not carry the working directory or
        // the private environment. The launch scripts do, so compare the
        // target's complete launch material before treating an explicit-id
        // retry as the same submission. Reusing only the command and metadata
        // would accept a retry that silently runs with different inputs.
        let expected_env = launch::env_payload(&expected.env).map_err(|error| {
            JobClientError::IdempotencyConflict {
                id: id.to_string(),
                host: host.name.clone(),
                reason: format!("submission environment could not be encoded: {error}"),
            }
        })?;
        let actual_env = self
            .existing_file(host, context, id, "env", "job identity environment")
            .await?;
        if actual_env.as_bytes() != expected_env {
            return Err(JobClientError::IdempotencyConflict {
                id: id.to_string(),
                host: host.name.clone(),
                reason: "job environment differs from the deterministic retry".to_owned(),
            });
        }

        let (expected_payload, expected_supervisor) = reconciliation_scripts(expected, &meta.slots)
            .map_err(|reason| JobClientError::IdempotencyConflict {
                id: id.to_string(),
                host: host.name.clone(),
                reason,
            })?;
        let actual_payload = self
            .existing_file(host, context, id, "payload.sh", "job identity payload")
            .await?;
        if actual_payload != expected_payload {
            return Err(JobClientError::IdempotencyConflict {
                id: id.to_string(),
                host: host.name.clone(),
                reason:
                    "job working directory or payload policy differs from the deterministic retry"
                        .to_owned(),
            });
        }
        let actual_supervisor = self
            .existing_file(
                host,
                context,
                id,
                "supervisor.sh",
                "job identity supervisor",
            )
            .await?;
        if actual_supervisor != expected_supervisor {
            return Err(JobClientError::IdempotencyConflict {
                id: id.to_string(),
                host: host.name.clone(),
                reason: "job supervision policy differs from the deterministic retry".to_owned(),
            });
        }
        Ok(id.clone())
    }

    fn existing_command(context: &HostContext, id: &JobId) -> String {
        let command_path = format!("{}/cmd", context.state_root.job_dir(id));
        format!("cat -- {}", crate::render::sh_quote(&command_path))
    }

    /// Reads one immutable launch file while preserving the distinction
    /// between a proven mismatch and a target that cannot be reconciled.
    async fn existing_file(
        &self,
        host: &Host,
        context: &HostContext,
        id: &JobId,
        name: &str,
        operation: &str,
    ) -> Result<String, JobClientError> {
        let path = format!("{}/{}", context.state_root.job_dir(id), name);
        self.exec(
            host,
            context,
            operation,
            &format!("cat -- {}", crate::render::sh_quote(&path)),
            None,
        )
        .await
        .map_err(|error| JobClientError::LaunchIndeterminate {
            id: id.to_string(),
            host: host.name.clone(),
            reason: format!("existing job {name} could not be reconciled: {error}"),
        })
    }

    fn check_job_support(
        host: &Host,
        context: &HostContext,
        request: &SubmitRequest,
    ) -> Result<(), JobClientError> {
        match context.capabilities.job_support() {
            JobSupport::Supported => Ok(()),
            JobSupport::Degraded if request.allow_degraded => Ok(()),
            JobSupport::Degraded => Err(JobClientError::JobsDegraded {
                host: host.name.clone(),
                reason: Self::job_degraded_reason(&context.capabilities),
            }),
            JobSupport::Unsupported => Err(JobClientError::JobsUnsupported {
                host: host.name.clone(),
                // The deciding finding, not `warnings().first()`: the report
                // order puts the GPU tool first and includes degraded findings.
                reason: context
                    .capabilities
                    .job_unsupported_reason()
                    .unwrap_or("no setsid")
                    .to_owned(),
            }),
        }
    }

    /// Names every measured degradation that made a submit require consent.
    ///
    /// `JobSupport` intentionally remains a small wire enum, so the details
    /// stay in the capability facts. Keep both findings when a host has both:
    /// the caller needs to know that allowing the weaker launch still leaves
    /// liveness status unavailable without Python 3.
    fn job_degraded_reason(capabilities: &Capabilities) -> String {
        let mut reasons = Vec::new();
        if !capabilities.setsid_wait {
            reasons.push("setsid cannot wait, so an exit code is recovered indirectly");
        }
        if capabilities.lacks("python3") {
            reasons.push(crate::capability::PYTHON3_LIVENESS_WARNING);
        }
        if reasons.is_empty() {
            // `JobSupport::Degraded` currently has exactly the two branches
            // above. Keep a stable answer if a future branch is added before
            // its user-facing wording reaches this match.
            "job capability probe reported degraded support".to_owned()
        } else {
            reasons.join("; ")
        }
    }

    /// Claims every lease required by one submit, with target responses kept
    /// separate from launch publication so an ambiguous claim cannot be
    /// mistaken for a launch refusal.
    async fn claim_submission_leases(
        &self,
        context: &HostContext,
        host: &Host,
        id: &JobId,
        request: &SubmitRequest,
    ) -> Result<SlotClaim, JobClientError> {
        if request.slots == 0 {
            let Some(cap) = request.max_tenants else {
                return Ok(SlotClaim::Claimed(Vec::new()));
            };
            return match self.claim_tenant(context, host, id, cap).await? {
                TenantClaim::Claimed { lease } => Ok(SlotClaim::Claimed(vec![lease])),
                TenantClaim::Full { running } => Err(JobClientError::TooManyTenants {
                    host: host.name.clone(),
                    running,
                    cap,
                }),
            };
        }

        let policy = self.capacity_policy(host).await;
        let capacity = policy.effective;
        let out = match self
            .exec(
                host,
                context,
                "slot claim",
                &claim_slots_script(&context.state_root, id, request.slots, capacity),
                None,
            )
            .await
        {
            Ok(out) => out,
            Err(error) if launch_not_started(&error) => return Err(error),
            Err(error) => {
                return Err(JobClientError::LaunchIndeterminate {
                    id: id.to_string(),
                    host: host.name.clone(),
                    reason: format!("slot claim: {error}"),
                });
            }
        };
        match parse_slot_claim(&out, &context.state_root, request.slots, capacity) {
            Ok(Some(claim)) => Ok(claim),
            Ok(None) => Err(JobClientError::NoCapacity {
                host: host.name.clone(),
                wanted: request.slots,
            }),
            Err(reason) => Err(JobClientError::LaunchIndeterminate {
                id: id.to_string(),
                host: host.name.clone(),
                reason: format!("slot claim response: {reason}"),
            }),
        }
    }

    fn launch_spec(
        context: &HostContext,
        host: &Host,
        id: &JobId,
        request: &SubmitRequest,
        slots: Vec<String>,
    ) -> LaunchSpec {
        let mut spec = LaunchSpec::new(
            context.state_root.clone(),
            id.clone(),
            request.command.clone(),
            JobMeta {
                schema: crate::contract::SCHEMA.to_owned(),
                job_id: id.clone(),
                manifest_id: request.manifest_id.clone(),
                run_id: None,
                gang_id: request.gang_id.clone(),
                rank: request.rank,
                tag: request.tag.clone(),
                host: host.name.clone(),
                owner: std::env::var("USER").unwrap_or_default(),
                submitted_at: now_rfc3339(),
                slots,
                log_cap_bytes: request.log_cap_bytes,
                axes: request.axes.clone(),
                workflow: request.workflow.clone(),
                workflow_stage: request.workflow_stage.clone(),
                workflow_external_work: request
                    .workflow
                    .as_ref()
                    .map(|_| request.workflow_external_work),
            },
        );
        if let Some(run_id) = request.run_id.clone() {
            spec = spec.with_run_id(run_id);
        }
        spec.cwd.clone_from(&request.cwd);
        spec.env.clone_from(&request.env);
        spec.log_cap_bytes = request.log_cap_bytes;
        spec.setsid_wait = context.capabilities.setsid_wait;
        spec.path.clone_from(&host.path);
        if let Some(flag @ ("-d" | "-D")) = context.capabilities.base64_decode_flag.as_deref() {
            (*flag).clone_into(&mut spec.base64_decode_flag);
        }
        spec
    }

    async fn launch_submission(
        &self,
        host: &Host,
        context: &HostContext,
        id: &JobId,
        slots: &[String],
        spec: &LaunchSpec,
    ) -> Result<(JobId, SubmitOrigin), JobClientError> {
        let rendered = match launch(spec) {
            Ok(rendered) => rendered,
            Err(error) => {
                // No remote command was sent. The lease owner is ours and can
                // be returned immediately.
                self.release_leases(host, context, id, slots).await;
                return Err(JobClientError::Launch(error));
            }
        };
        match self
            .exec(
                host,
                context,
                "launch",
                &rendered.script,
                Some(&rendered.stdin),
            )
            .await
        {
            Ok(stdout) => {
                Self::parse_launch_ack(host, id, &stdout).map(|id| (id, SubmitOrigin::Created))
            }
            Err(error) if launch_not_started(&error) => {
                // These variants prove that the command did not reach a
                // running target-side shell. Return capacity to avoid a leak.
                self.release_leases(host, context, id, slots).await;
                Err(error)
            }
            Err(JobClientError::RemoteFailed { exit: 125, .. }) => {
                // The launch script uses 125 for an existing job directory.
                // Reconcile its immutable record before accepting a retry. Do
                // not release them until reconciliation proves that this
                // invocation's claim can be distinguished from the existing
                // job's leases.
                match self
                    .reconcile_existing_submission(host, context, id, spec, slots.len())
                    .await
                {
                    Ok(id) => {
                        self.release_leases(host, context, &id, slots).await;
                        Ok((id, SubmitOrigin::Existing))
                    }
                    Err(error) => {
                        // This invocation did not create the directory: the
                        // launch script returned 125 only after the atomic
                        // mkdir lost to an existing owner. Its lease paths
                        // are therefore distinct from the owner's paths and
                        // can be returned even when the winner has not
                        // published metadata yet. Keeping them here would
                        // strand capacity until a manual reclaim, while a
                        // retry would still be unable to distinguish the
                        // winner by id alone.
                        self.release_leases(host, context, id, slots).await;
                        Err(error)
                    }
                }
            }
            Err(error) => {
                // A command failure, timeout, or channel close may have arrived
                // after the target created the job. Releasing here would let a
                // retry double-launch while the old job still owns capacity.
                Err(JobClientError::LaunchIndeterminate {
                    id: id.to_string(),
                    host: host.name.clone(),
                    reason: error.to_string(),
                })
            }
        }
    }

    fn parse_launch_ack(host: &Host, id: &JobId, stdout: &str) -> Result<JobId, JobClientError> {
        let mut acknowledged = false;
        for line in stdout.lines() {
            let line = line.trim();
            if line == "launch=indeterminate" {
                return Err(JobClientError::LaunchIndeterminate {
                    id: id.to_string(),
                    host: host.name.clone(),
                    reason: "the target did not publish controller readiness".to_owned(),
                });
            }
            if let Some(found) = line.strip_prefix("job_id=") {
                if found != id.as_str() || acknowledged {
                    return Err(JobClientError::LaunchIndeterminate {
                        id: id.to_string(),
                        host: host.name.clone(),
                        reason: "the launch acknowledgement was malformed".to_owned(),
                    });
                }
                acknowledged = true;
                continue;
            }
            return Err(JobClientError::LaunchIndeterminate {
                id: id.to_string(),
                host: host.name.clone(),
                reason: "the launch acknowledgement was malformed".to_owned(),
            });
        }
        if !acknowledged {
            return Err(JobClientError::LaunchIndeterminate {
                id: id.to_string(),
                host: host.name.clone(),
                reason: "the launch acknowledgement was incomplete".to_owned(),
            });
        }
        Ok(id.clone())
    }

    /// Lists the multiplexer sessions on one host.
    ///
    /// Sessions are not jobs and this method changes nothing: it is here rather
    /// than in a client of its own because the probe cache, the wire encoding
    /// and the connection pool are all already here, and a second client would
    /// mean a second probe of every host to learn the same three facts.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`] for anything the network did.
    pub async fn sessions(
        &self,
        host: &Host,
    ) -> Result<Vec<crate::session::Session>, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "sessions",
                &crate::session::list_script(),
                None,
            )
            .await?;
        // The fallback clock is this machine's, and it is used only when the
        // target could not report its own — which is why it is passed in
        // rather than reached for inside the parser.
        Ok(crate::session::parse_list(&out, now_unix()))
    }

    /// Reads a session's visible pane without attaching to it.
    ///
    /// Read-only in both backends. An agent calling this cannot move the focus
    /// of whoever is sitting at that machine, which is the property that makes
    /// it safe to expose over MCP without a plan-then-confirm rail.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Session`] for a name no multiplexer could have made or
    /// a response that is not a pane, [`JobClientError::Transport`] otherwise.
    pub async fn peek(
        &self,
        host: &Host,
        backend: crate::session::Backend,
        name: &str,
        lines: u32,
    ) -> Result<Vec<u8>, JobClientError> {
        crate::session::check_name(name)?;
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "peek",
                &crate::session::peek_script(backend, name, lines),
                None,
            )
            .await?;
        Ok(crate::session::parse_peek(&out, &host.name)?)
    }

    /// Acquires a target-side zero-slot tenant reservation under a bounded
    /// lock. Polling is deliberately absent: the target reservation is the
    /// admission fact, so two independent clients cannot both pass a snapshot.
    async fn claim_tenant(
        &self,
        context: &HostContext,
        host: &Host,
        id: &JobId,
        cap: usize,
    ) -> Result<TenantClaim, JobClientError> {
        let lease = tenant_lease_path(&context.state_root);
        let out = match self
            .exec(
                host,
                context,
                "tenant lease",
                &tenant_claim_script(&context.state_root, id, cap),
                None,
            )
            .await
        {
            Ok(out) => out,
            Err(error) if launch_not_started(&error) => return Err(error),
            Err(_error) => {
                return Err(JobClientError::TenantLeaseIndeterminate {
                    host: host.name.clone(),
                    cap,
                });
            }
        };
        parse_tenant_claim(&out, &lease, host, cap)
    }

    /// Releases all target-side leases held by `id`, best effort.
    async fn release_leases(
        &self,
        host: &Host,
        context: &HostContext,
        id: &JobId,
        slots: &[String],
    ) {
        if slots.is_empty() {
            return;
        }
        let give_back = release_script(&context.state_root, slots, id);
        let _ = self
            .exec(host, context, "lease release", &give_back, None)
            .await;
    }

    /// Polls one host: every job in its active index, plus any named extras.
    ///
    /// One round trip per host, not per job — a host with fifty jobs costs the
    /// same as a host with one.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`], or a parse failure if the script and this
    /// client disagree.
    pub async fn poll(&self, host: &Host, extra: &[JobId]) -> Result<PollReport, JobClientError> {
        self.poll_scoped(host, extra, PollScope::Active).await
    }

    /// Polls one host, choosing whether finished jobs are included.
    ///
    /// # Errors
    ///
    /// As [`Self::poll`].
    pub async fn poll_scoped(
        &self,
        host: &Host,
        extra: &[JobId],
        scope: PollScope,
    ) -> Result<PollReport, JobClientError> {
        let context = self.context(host).await?;
        // Poll is the one protocol with a typed, complete exit-75 answer.
        // Keep this exception here rather than weakening `exec`: exit 75 from
        // an ordinary command is still a command failure, while a complete
        // poll uses it to say that one or more rows could not prove liveness.
        let outcome = self
            .transport
            .exec(
                host,
                &context
                    .wire
                    .render(&poll_script(&context.state_root, extra, scope)),
                None,
            )
            .await?;
        if outcome.truncated {
            return Err(JobClientError::RemoteFailed {
                operation: "poll".to_owned(),
                host: host.name.clone(),
                exit: outcome.exit.unwrap_or(-1),
                stderr: "the remote response exceeded the output ceiling and may be incomplete"
                    .to_owned(),
            });
        }
        let exit = outcome.exit.ok_or_else(|| JobClientError::RemoteFailed {
            operation: "poll".to_owned(),
            host: host.name.clone(),
            exit: -1,
            stderr:
                "the remote command ended without an exit status, so its output may be incomplete"
                    .to_owned(),
        })?;
        if exit != 0 && exit != 75 {
            return Err(JobClientError::RemoteFailed {
                operation: "poll".to_owned(),
                host: host.name.clone(),
                exit,
                stderr: outcome.stderr.trim().to_owned(),
            });
        }
        let report = PollReport::parse_complete(&outcome.stdout)?;
        let has_unknown = report
            .jobs
            .iter()
            .any(|observation| observation.liveness_error.is_some());
        if (exit == 0 && has_unknown) || (exit == 75 && !has_unknown) {
            return Err(JobClientError::Job(crate::job::JobError::MalformedPoll {
                reason: format!("poll exit {exit} is inconsistent with liveness diagnostics"),
            }));
        }
        // A poll is the one call that returns the target's current boot id, so
        // it is where a cache shared across requests learns that the machine it
        // remembers has restarted. Everything in the context — the state root,
        // the wire encoding, what the host can do — was probed on the machine
        // before the reboot, and a `serve` that keeps one cache for its whole
        // life would otherwise hold that answer forever.
        if crate::job::valid_boot_id(&report.boot_id)
            && context
                .capabilities
                .boot_id
                .as_deref()
                .is_some_and(|known| crate::job::valid_boot_id(known) && known != report.boot_id)
        {
            self.forget(&host.name).await;
        }
        Ok(report)
    }

    /// Cancels one job.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`] or [`JobClientError::LaunchIndeterminate`]
    /// when the target cannot establish that an owner process group is absent.
    pub async fn cancel(
        &self,
        host: &Host,
        id: &JobId,
        grace_secs: u32,
    ) -> Result<CancelOutcome, JobClientError> {
        let context = self.context(host).await?;
        let metadata = match self.meta(host, id).await {
            Ok(metadata) => Some(metadata),
            // The regular controller preserves the existing answer for a job
            // whose directory is already gone. If the directory remains but
            // its metadata cannot be read, do not guess that it is ordinary:
            // an attributed workflow job must never reach numeric fallback.
            Err(JobClientError::NoSuchJob { .. }) => {
                match self.existing_job_state(host, &context, id).await {
                    Ok(ExistingJobState::Absent) => None,
                    Ok(ExistingJobState::Present) => {
                        return Err(JobClientError::WorkflowFenceFailed {
                            host: host.name.clone(),
                            reason: "job metadata is unavailable while its directory remains"
                                .to_owned(),
                        });
                    }
                    Ok(ExistingJobState::Indeterminate { reason }) => {
                        return Err(JobClientError::WorkflowFenceFailed {
                            host: host.name.clone(),
                            reason: format!(
                                "job metadata is unavailable and directory ownership is uncertain: {reason}"
                            ),
                        });
                    }
                    Err(error) => return Err(error),
                }
            }
            Err(error) => return Err(error),
        };
        if let Some(metadata) = metadata
            && let Some(workflow) = metadata.workflow
        {
            let response = crate::workflow::fence(self.transport, host, &workflow)
                .await
                .map_err(|error| JobClientError::WorkflowFenceFailed {
                    host: host.name.clone(),
                    reason: error.to_string(),
                })?;
            workflow_fence_confirmed(&response).map_err(|reason| {
                JobClientError::WorkflowFenceFailed {
                    host: host.name.clone(),
                    reason,
                }
            })?;
        }
        let out = self
            .exec(
                host,
                &context,
                "cancel",
                &controller_cancel_script(&context.state_root, id, grace_secs),
                None,
            )
            .await?;
        Ok(CancelOutcome::parse(&out))
    }

    /// Reads one job's `meta.json`.
    ///
    /// # Errors
    ///
    /// [`JobClientError::NoSuchJob`] only when the target affirmatively reports
    /// that there is no record, [`JobClientError::CorruptMetadata`] when there
    /// is one and it cannot be read or is not readable as a record,
    /// [`JobClientError::SchemaMismatch`] when it names a contract this client
    /// does not speak, and [`JobClientError::RemoteFailed`] or
    /// [`JobClientError::Transport`] when the read itself did not complete.
    pub async fn meta(&self, host: &Host, id: &JobId) -> Result<JobMeta, JobClientError> {
        let context = self.context(host).await?;
        // Absent and unreadable are different facts and used to be the same
        // error. An empty answer was taken to mean "no such job", but
        // `cat` of a record it may not open writes nothing and exits 1, and a
        // decoder that produced no script runs `eval ""` and exits 0 having
        // done nothing: either way a running job was reported gone, and the
        // callers that skip, forget or stop reclaiming a job act on that.
        // Absence is now something the target has to say, and it says it out
        // of band: a distinct exit status plus a marker on stderr, never a
        // line on stdout, where a damaged record could print the same thing.
        let out = match self
            .exec(
                host,
                &context,
                "meta read",
                &meta_read_script(&context.state_root, id),
                None,
            )
            .await
        {
            Ok(out) => out,
            Err(JobClientError::RemoteFailed {
                exit: META_UNREADABLE_EXIT,
                stderr,
                ..
            }) => {
                return Err(JobClientError::CorruptMetadata {
                    id: id.to_string(),
                    host: host.name.clone(),
                    message: format!("the record exists but could not be read: {stderr}"),
                });
            }
            // Both halves, so an exit 72 that some other layer produced is a
            // failed read rather than a job declared gone. The marker is
            // matched per line: a login shell may write its own noise first.
            Err(JobClientError::RemoteFailed {
                exit: META_ABSENT_EXIT,
                stderr,
                ..
            }) if stderr.lines().any(|line| line.trim() == META_ABSENT_MARKER) => {
                return Err(JobClientError::NoSuchJob {
                    id: id.to_string(),
                    host: host.name.clone(),
                    message: "the target reports no meta.json for this job".to_owned(),
                });
            }
            Err(error) => return Err(error),
        };
        parse_meta_record(host, id, &out)
    }

    /// Reads one job's recorded status directly, without the index.
    ///
    /// Used by `job <id>`, which must work for a finished job that has already
    /// left the active index.
    ///
    /// # Errors
    ///
    /// [`JobClientError::NoSuchJob`] when the status cannot be read.
    pub async fn status(&self, host: &Host, id: &JobId) -> Result<JobStatus, JobClientError> {
        let report = self.poll(host, std::slice::from_ref(id)).await?;
        report
            .jobs
            .iter()
            .find(|j| &j.id == id)
            .map(|j| j.reconcile(&report.boot_id))
            .ok_or_else(|| JobClientError::NoSuchJob {
                id: id.to_string(),
                host: host.name.clone(),
                message: "no job directory on this host".to_owned(),
            })
    }

    /// Removes old verified legacy jobs. Coordinated and unrecognized jobs
    /// require authority-aware retention and cause this operation to fail.
    ///
    /// The architecture's "garbage-collected on next contact", which nothing was doing. Best
    /// effort by nature: a host that cannot be reached simply keeps its
    /// directories until it can be.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError::Transport`] when the host cannot answer,
    /// [`JobClientError::RemoteFailed`] for a malformed retention frame or a
    /// target-side recheck/removal failure, [`JobClientError::NoSuchJob`] or
    /// [`JobClientError::CorruptMetadata`] when a legacy candidate's metadata
    /// is absent or unreadable, and [`JobClientError::SchemaMismatch`] when it
    /// does not carry the exact legacy schema/run-id pairing.
    pub async fn prune(&self, host: &Host, days: u32) -> Result<usize, JobClientError> {
        let candidates = self.prune_candidates(host, days).await?;
        if let Some(candidate) = candidates
            .iter()
            .find(|candidate| candidate.identity != PruneIdentity::Legacy)
        {
            return Err(prune_protocol_error(
                host,
                format!(
                    "job {} is coordinated or has unknown identity; retention authority required",
                    candidate.job_id
                ),
            ));
        }
        // Every candidate's whole record is parsed here before anything is
        // removed; the target-side identity check is a `sed` over line one and
        // cannot see a record that is damaged further in. That check used to
        // cost one exec per candidate. The records now arrive in framed
        // batches (`meta_records`), each judged exactly as `meta` would judge
        // it and in candidate order, so the first failure, and therefore what
        // is pruned, is unchanged; only the round trips are not.
        let ids: Vec<JobId> = candidates
            .iter()
            .map(|candidate| candidate.job_id.clone())
            .collect();
        self.check_meta_records(host, &ids, |id, metadata| {
            if metadata.job_id != *id
                || metadata.schema != crate::contract::SCHEMA
                || metadata.run_id.is_some()
            {
                return Err(prune_protocol_error(
                    host,
                    format!(
                        "job {id} metadata does not match its verified legacy candidate identity"
                    ),
                ));
            }
            Ok(())
        })
        .await?;
        self.prune_selected_candidates(host, days, &candidates)
            .await
    }

    /// Reads every job's `meta.json` in framed batches and hands each record,
    /// judged exactly as [`Self::meta`] judges it, to `check` in `ids` order.
    ///
    /// The first failure — a record that is absent, unreadable or damaged, or
    /// one `check` refuses — ends the walk, so it is the same failure one read
    /// per job would have met first; only the round trips differ. A record too
    /// large to share a frame, or one the batch could not read, is read on its
    /// own, so its failure is the single read's.
    pub(crate) async fn check_meta_records(
        &self,
        host: &Host,
        ids: &[JobId],
        mut check: impl FnMut(&JobId, JobMeta) -> Result<(), JobClientError>,
    ) -> Result<(), JobClientError> {
        if ids.is_empty() {
            return Ok(());
        }
        let context = self.context(host).await?;
        let mut next = 0;
        while next < ids.len() {
            let end = (next + launch::MAX_PRUNE_BATCH).min(ids.len());
            let records = self.meta_records(host, &context, &ids[next..end]).await?;
            for (id, record) in ids[next..].iter().zip(&records) {
                let metadata = self.judge_meta_record(host, id, record).await?;
                check(id, metadata)?;
            }
            next += records.len();
        }
        Ok(())
    }

    /// Reads every job's `meta.json` in framed batches and answers, per id and
    /// in `ids` order, what [`Self::meta`] would have answered for it.
    ///
    /// Unlike [`Self::check_meta_records`] a record's own failure does not end
    /// the walk: it is that id's answer, for a caller that decides per record.
    /// Only a batch exec that fails fails the whole read, as the first single
    /// read to fail that way would have.
    async fn meta_each(
        &self,
        host: &Host,
        ids: &[JobId],
    ) -> Result<Vec<Result<JobMeta, JobClientError>>, JobClientError> {
        let mut answers = Vec::with_capacity(ids.len());
        if ids.is_empty() {
            return Ok(answers);
        }
        let context = self.context(host).await?;
        let mut next = 0;
        while next < ids.len() {
            let end = (next + launch::MAX_PRUNE_BATCH).min(ids.len());
            let records = self.meta_records(host, &context, &ids[next..end]).await?;
            for (id, record) in ids[next..].iter().zip(&records) {
                answers.push(self.judge_meta_record(host, id, record).await);
            }
            next += records.len();
        }
        Ok(answers)
    }

    /// What [`Self::meta`] answers for one batched record.
    async fn judge_meta_record(
        &self,
        host: &Host,
        id: &JobId,
        record: &MetaRecord,
    ) -> Result<JobMeta, JobClientError> {
        match record {
            MetaRecord::Present(text) => parse_meta_record(host, id, text),
            // A record too large to share a frame, or one the batch could not
            // read, is read on its own: the single read's failure names what
            // the target saw, which the batch's fixed reason does not.
            MetaRecord::Large | MetaRecord::Unreadable(_) => self.meta(host, id).await,
            MetaRecord::Absent => Err(JobClientError::NoSuchJob {
                id: id.to_string(),
                host: host.name.clone(),
                message: "the target reports no meta.json for this job".to_owned(),
            }),
        }
    }

    /// Reads the `meta.json` of a prefix of `ids` in one exec.
    ///
    /// The answer always covers at least the first id and stops early before
    /// the record that would take it past [`META_BATCH_BUDGET_BYTES`], frames
    /// and envelope included, so the response stays well inside the
    /// transport's output ceiling however many ids were asked for; the caller
    /// asks again from where it stopped. Each
    /// record is classified with the same walk as [`meta_read_script`].
    async fn meta_records(
        &self,
        host: &Host,
        context: &HostContext,
        ids: &[JobId],
    ) -> Result<Vec<MetaRecord>, JobClientError> {
        let out = self
            .exec(
                host,
                context,
                "meta batch read",
                &meta_batch_read_script(&context.state_root, ids),
                None,
            )
            .await?;
        parse_meta_batch(&out, ids).map_err(|message| JobClientError::RemoteFailed {
            operation: "meta batch read".to_owned(),
            host: host.name.clone(),
            exit: 0,
            stderr: message,
        })
    }

    /// Lists bounded expired target jobs with their proven identity.
    pub(crate) async fn prune_candidates(
        &self,
        host: &Host,
        days: u32,
    ) -> Result<Vec<PruneCandidate>, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "prune candidates",
                &launch::prune_candidates_script(&context.state_root, days),
                None,
            )
            .await?;
        launch::parse_prune_candidates(&out).map_err(|message| prune_protocol_error(host, message))
    }

    /// Deletes selected legacy or authority-approved coordinated candidates.
    ///
    /// The target repeats age, active-index, directory, ended-marker and exact
    /// identity checks immediately before removal. Batches cap the command
    /// size and a count mismatch is a retention failure.
    pub(crate) async fn prune_selected_candidates(
        &self,
        host: &Host,
        days: u32,
        candidates: &[PruneCandidate],
    ) -> Result<usize, JobClientError> {
        if candidates.is_empty() {
            return Ok(0);
        }
        if candidates.len() > launch::MAX_PRUNE_CANDIDATES
            || candidates
                .iter()
                .any(|candidate| candidate.identity == PruneIdentity::Unknown)
        {
            return Err(prune_protocol_error(
                host,
                "invalid or over-limit selected prune candidates".to_owned(),
            ));
        }
        let context = self.context(host).await?;
        let mut removed = 0;
        for batch in candidates.chunks(launch::MAX_PRUNE_BATCH) {
            let script = launch::prune_selected_script(&context.state_root, days, batch)
                .ok_or_else(|| prune_protocol_error(host, "invalid prune batch".to_owned()))?;
            let out = self
                .exec(host, &context, "prune selected", &script, None)
                .await?;
            let count = launch::parse_prune_selected(&out, batch.len())
                .map_err(|message| prune_protocol_error(host, message))?;
            removed += count;
        }
        Ok(removed)
    }

    /// How many process groups are using this host's GPUs and are not ours.
    ///
    /// What `strict_gpu = true` consults. settled on soft-by-default with
    /// a per-host opt-in, and the opt-in did nothing: the key was parsed and
    /// never read, so a host that asked to be protected from a colleague's work
    /// was scheduled onto exactly as before.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn foreign_gpu_groups(&self, host: &Host) -> Result<usize, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "foreign gpu",
                &launch::foreign_gpu_script(&context.state_root),
                None,
            )
            .await?;
        Ok(launch::parse_foreign_gpu(&out))
    }

    /// Reads what the supervisor recorded when a job ended.
    ///
    /// The result line above all: the architecture says it is surfaced in `job --json` and in
    /// the MCP `job_status` return, and it was surfaced in neither — the
    /// supervisor wrote the file and no client opened it, so the ecosystem
    /// convention this exists for (an objective value on the last stdout line)
    /// captured a value and threw it away.
    ///
    /// The same exec brings back the job's lifecycle journal
    /// ([`launch::JobOutcomeRecord::events`]): a target that wrote no
    /// `events.jsonl` yields an empty journal, never an error, and nothing in
    /// it changes the status or result line a face reports.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn outcome(
        &self,
        host: &Host,
        id: &JobId,
    ) -> Result<launch::JobOutcomeRecord, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "outcome",
                &launch::outcome_script(&context.state_root, id),
                None,
            )
            .await?;
        Ok(launch::parse_outcome(&out, id))
    }

    /// Reads a slice of one job's log.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`], or a decode failure.
    pub async fn log(
        &self,
        host: &Host,
        id: &JobId,
        stderr: bool,
        offset: u64,
        max_bytes: u64,
    ) -> Result<LogSlice, JobClientError> {
        check_log_bound(max_bytes)?;
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "log read",
                &log_script(&context.state_root, id, stderr, offset, max_bytes),
                None,
            )
            .await?;
        Ok(LogSlice::parse(&out, offset)?)
    }

    /// Follows one job's log over a long-lived transport stream.
    ///
    /// The target keeps a bounded cursor and emits status with each framed
    /// slice. The output channel is also bounded; a slow consumer applies
    /// backpressure all the way to the transport instead of retaining an
    /// unbounded log in the client. A transport or target that closes before a
    /// terminal frame returns [`LogFollowEnd::Disconnected`], allowing the
    /// caller to resume with [`Self::log`] from the report's offset.
    ///
    /// # Errors
    ///
    /// [`JobClientError::LogFollowZeroBytes`] when `max_bytes` is zero,
    /// [`JobClientError::Job`] when a frame is malformed, or
    /// [`JobClientError::Transport`] when probing the host fails before the
    /// stream can start.
    pub async fn log_follow(
        &self,
        host: &Host,
        id: &JobId,
        stderr: bool,
        offset: u64,
        max_bytes: u64,
        records: mpsc::Sender<LogFollowRecord>,
    ) -> Result<LogFollowReport, JobClientError> {
        check_log_bound(max_bytes)?;
        if max_bytes == 0 {
            return Err(JobClientError::LogFollowZeroBytes);
        }
        let context = self.context(host).await?;
        let script = log_follow_script(&context.state_root, id, stderr, offset, max_bytes);
        let command = context.wire.render(&script);
        let (chunks, mut incoming) = mpsc::channel(LOG_FOLLOW_QUEUE_CAPACITY);
        let stream = self.transport.exec_streaming(host, &command, None, chunks);
        tokio::pin!(stream);
        let max_bytes = usize::try_from(max_bytes).unwrap_or(usize::MAX);
        let mut decoder = LogFollowDecoder::new(offset, max_bytes);
        let mut terminal = None;
        let mut outcome = None;
        let mut consumer_closed = false;

        loop {
            tokio::select! {
                result = &mut stream => {
                    outcome = Some(result);
                    // `exec_streaming` awaits every bounded send before it
                    // returns. Drain those queued chunks so a final frame is
                    // never lost to select! choosing the result first.
                    while let Ok(chunk) = incoming.try_recv() {
                        if !dispatch_log_follow_chunk(
                            chunk,
                            &mut decoder,
                            &records,
                            &mut terminal,
                        ).await? {
                            consumer_closed = true;
                            break;
                        }
                    }
                    break;
                }
                chunk = incoming.recv() => {
                    let Some(chunk) = chunk else {
                        outcome = Some(stream.await);
                        break;
                    };
                    if !dispatch_log_follow_chunk(
                        chunk,
                        &mut decoder,
                        &records,
                        &mut terminal,
                    ).await? {
                        consumer_closed = true;
                        break;
                    }
                }
            }
        }

        let next_offset = decoder.next_offset();
        let generation = decoder.generation();
        if consumer_closed {
            return Ok(LogFollowReport {
                end: LogFollowEnd::ConsumerClosed,
                next_offset,
                generation,
            });
        }
        // A cleanly closed channel must end on a frame boundary. Treating a
        // truncated final line as a disconnect would let the CLI silently
        // switch to polling after accepting a response whose cursor was never
        // validated.
        if let Some(Ok(_)) = outcome.as_ref() {
            decoder.finish()?;
        }
        if let Some(status) = terminal {
            return Ok(LogFollowReport {
                end: LogFollowEnd::Terminal(status),
                next_offset,
                generation,
            });
        }
        let reason = match outcome {
            Some(Ok(result)) => result.exit.map_or_else(
                || "long-lived log channel closed without an exit status".to_owned(),
                |exit| format!("long-lived log channel ended with exit {exit}"),
            ),
            Some(Err(error)) => error.to_string(),
            None => "long-lived log channel ended without an outcome".to_owned(),
        };
        Ok(LogFollowReport {
            end: LogFollowEnd::Disconnected { reason },
            next_offset,
            generation,
        })
    }

    /// Claims an idempotency token on one host.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn claim_token(
        &self,
        host: &Host,
        digest: &str,
        owner: &str,
    ) -> Result<crate::token::TokenClaim, JobClientError> {
        validate_legacy_token_inputs(digest, owner)?;
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "token claim",
                &launch::claim_token_script(&context.state_root, digest, owner),
                None,
            )
            .await?;
        parse_legacy_token_claim(&out, host)
    }

    /// Reads a token's record on one host without claiming it.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn lookup_token(
        &self,
        host: &Host,
        digest: &str,
    ) -> Result<crate::token::TokenClaim, JobClientError> {
        validate_legacy_digest(digest)?;
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "token lookup",
                &launch::token_lookup_script(&context.state_root, digest),
                None,
            )
            .await?;
        parse_legacy_token_claim(&out, host)
    }

    /// Claims an idempotency token on the configured stable authority.
    ///
    /// The complete inventory is required even when placement selected one
    /// worker. The authority locator is resolved from that inventory and its
    /// probed machine identity is compared with the pinned value before any
    /// target state is touched. A missing authority never falls back to a
    /// placement host or to a new rendezvous home.
    ///
    /// `fingerprint` binds the token to the effective submission. Reusing a
    /// token with changed content returns [`AuthorityClaim::Conflict`].
    ///
    /// # Errors
    ///
    /// [`JobClientError::TokenAuthorityRequired`] when this client has no
    /// configured authority, [`JobClientError::AuthorityIdentityMismatch`]
    /// when the pinned target was replaced, and
    /// [`JobClientError::TokenAuthorityUnavailable`] when the target cannot
    /// durably publish its record.
    pub async fn claim_configured_token(
        &self,
        inventory: &[Host],
        token: &str,
        owner: &str,
        fingerprint: &str,
    ) -> Result<AuthorityClaim, JobClientError> {
        let authority = self
            .authority
            .as_ref()
            .ok_or(JobClientError::TokenAuthorityRequired)?;
        self.claim_token_with_authority(authority, inventory, token, owner, fingerprint)
            .await
    }

    /// Alias for [`Self::claim_configured_token`].
    ///
    /// # Errors
    ///
    /// Propagates the configured-authority, identity, protocol, and target
    /// durability errors from [`Self::claim_configured_token`].
    pub async fn claim_token_with_configured_authority(
        &self,
        inventory: &[Host],
        token: &str,
        owner: &str,
        fingerprint: &str,
    ) -> Result<AuthorityClaim, JobClientError> {
        self.claim_configured_token(inventory, token, owner, fingerprint)
            .await
    }

    /// Claims an idempotency token on an explicitly supplied stable authority.
    ///
    /// This is the shared matrix and gang protocol. The authority does not
    /// depend on candidate ordering or on the selected placement host.
    ///
    /// # Errors
    ///
    /// Returns an authority validation or identity error before target state is
    /// touched, and returns a protocol or durability error for an inconclusive
    /// target response.
    pub async fn claim_token_with_authority(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        token: &str,
        owner: &str,
        fingerprint: &str,
    ) -> Result<AuthorityClaim, JobClientError> {
        let identity = authority.token(token)?;
        let owner_record = TokenOwner::new(owner, Some(fingerprint))?;
        let (host, context) = self
            .authority_context(authority, inventory)
            .await
            .map_err(|error| authority_operation_error(error, &authority.locator))?;
        require_durable_authority_capability(host, &context)?;
        let stdin = authority_token_stdin_payload(&identity, &owner_record);
        let out = match self
            .exec(
                host,
                &context,
                "token authority claim",
                &authority_token_claim_script(&context.state_root, &identity),
                Some(&stdin),
            )
            .await
        {
            Ok(out) => out,
            Err(error) => {
                // Even an authentication or reachability failure must not be
                // rehomed opportunistically. Preserve the typed authority
                // outage result so callers cannot mistake it for a new claim.
                return Err(JobClientError::TokenAuthorityUnavailable {
                    host: host.name.clone(),
                    message: error.to_string(),
                });
            }
        };
        parse_authority_claim(&out, &identity, &owner_record, host)
    }

    /// Alias naming the old fleet-wide entry point while retaining the stable
    /// authority semantics.
    ///
    /// # Errors
    ///
    /// Propagates the errors from [`Self::claim_token_with_authority`].
    pub async fn claim_token_fleetwide_with_authority(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        token: &str,
        owner: &str,
        fingerprint: &str,
    ) -> Result<AuthorityClaim, JobClientError> {
        self.claim_token_with_authority(authority, inventory, token, owner, fingerprint)
            .await
    }

    /// Reads a stable authority claim without changing it.
    ///
    /// # Errors
    ///
    /// Returns an authority validation or identity error before target state is
    /// touched, and returns a protocol or durability error for an inconclusive
    /// target response.
    pub async fn lookup_token_with_authority(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        token: &str,
        fingerprint: &str,
    ) -> Result<AuthorityClaim, JobClientError> {
        let identity = authority.token(token)?;
        let owner_record = TokenOwner::new("lookup", Some(fingerprint))?;
        let (host, context) = self
            .authority_context(authority, inventory)
            .await
            .map_err(|error| authority_operation_error(error, &authority.locator))?;
        let out = match self
            .exec(
                host,
                &context,
                "token authority lookup",
                &authority_token_lookup_script(&context.state_root, &identity),
                None,
            )
            .await
        {
            Ok(out) => out,
            Err(error) => {
                return Err(JobClientError::TokenAuthorityUnavailable {
                    host: host.name.clone(),
                    message: error.to_string(),
                });
            }
        };
        parse_authority_claim(&out, &identity, &owner_record, host)
    }

    /// Publishes the complete immutable submission record below an authority
    /// claim.
    ///
    /// The token owner is checked again on the target. This keeps a retry from
    /// writing a record into a replaced or differently-owned claim directory.
    /// The record arrives as a bounded stdin frame, is atomically replaced,
    /// fsynced, and has its containing directory entries flushed by the
    /// target's measured Python helper before success is returned. A target
    /// without a fresh `has_python3=yes` probe refuses the write.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError::SubmissionRecordUnavailable`] when the
    /// authority cannot provide the durable publication boundary, and
    /// [`JobClientError::SubmissionRecordProtocol`] for malformed answers.
    pub async fn store_submission_record(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        token: &str,
        owner: &TokenOwner,
        record: &SubmissionRecord,
    ) -> Result<(), JobClientError> {
        let identity = authority.token(token)?;
        self.store_submission_record_with_identity(authority, inventory, &identity, owner, record)
            .await
    }

    /// Publishes a submission record using an already persisted token identity.
    ///
    /// This supports coordinated runs whose durable authority stores the
    /// digest identity but deliberately does not retain the caller's raw token.
    /// The identity must still belong to this configured authority namespace.
    ///
    /// # Errors
    ///
    /// Returns the same authority, durability, conflict, and protocol errors
    /// as [`Self::store_submission_record`].
    pub async fn store_submission_record_with_identity(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        identity: &TokenIdentity,
        owner: &TokenOwner,
        record: &SubmissionRecord,
    ) -> Result<(), JobClientError> {
        self.store_submission_record_cas_inner(authority, inventory, identity, owner, None, record)
            .await
    }

    /// Atomically replaces a durable submission record if its target-side
    /// digest still matches `expected`.
    ///
    /// The target accepts the record only when `submission.json` still has the
    /// bytes represented by `expected`. A present record is a
    /// compare-and-swap conflict when it differs, so a retry cannot overwrite
    /// a concurrent phase transition. The initial publication boundary uses
    /// an absent expected record through [`Self::store_submission_record`].
    ///
    /// The target serializes the digest check and atomic replacement under a
    /// stable submission lock. A concurrent Existing/Pending caller therefore
    /// cannot both publish `Running` and invoke the same pre-launch hook.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError::SubmissionRecordConflict`] when another
    /// writer advanced the record, [`JobClientError::SubmissionRecordUnavailable`]
    /// when the target cannot provide the durable publication boundary, and
    /// [`JobClientError::SubmissionRecordProtocol`] for malformed answers.
    pub async fn store_submission_record_cas(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        token: &str,
        owner: &TokenOwner,
        expected: &SubmissionRecord,
        record: &SubmissionRecord,
    ) -> Result<(), JobClientError> {
        let identity = authority.token(token)?;
        self.store_submission_record_cas_with_identity(
            authority, inventory, &identity, owner, expected, record,
        )
        .await
    }

    /// Atomically replaces a record by its persisted token identity.
    ///
    /// The raw caller token is not needed because `TokenIdentity` is already
    /// the namespace-scoped, digest-only authority key.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError::Authority`] for an invalid authority or
    /// identity, [`JobClientError::AuthorityIdentityMismatch`] when the
    /// resolved host does not match the authority's pinned machine identity,
    /// [`JobClientError::TokenAuthorityUnavailable`] when the authority cannot
    /// be reached, [`JobClientError::SubmissionRecordProtocol`] when the
    /// identity belongs to another authority namespace or the helper returns
    /// a malformed answer, [`JobClientError::SubmissionRecordConflict`] when
    /// the stored digest differs from `expected`, and
    /// [`JobClientError::SubmissionRecordUnavailable`] when the target cannot
    /// provide the durable update.
    pub async fn store_submission_record_cas_with_identity(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        identity: &TokenIdentity,
        owner: &TokenOwner,
        expected: &SubmissionRecord,
        record: &SubmissionRecord,
    ) -> Result<(), JobClientError> {
        self.store_submission_record_cas_inner(
            authority,
            inventory,
            identity,
            owner,
            Some(expected),
            record,
        )
        .await
    }

    async fn store_submission_record_cas_inner(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        identity: &TokenIdentity,
        owner: &TokenOwner,
        expected: Option<&SubmissionRecord>,
        record: &SubmissionRecord,
    ) -> Result<(), JobClientError> {
        validate_authority_token_identity(authority, identity)?;
        let bytes = record
            .encode()
            .map_err(|error| JobClientError::SubmissionRecordProtocol {
                host: authority.locator.clone(),
                message: error.to_string(),
            })?;
        let (host, context) = self
            .authority_context(authority, inventory)
            .await
            .map_err(|error| authority_operation_error(error, &authority.locator))?;
        if context.capabilities.tools.get("python3") != Some(&true) {
            return Err(JobClientError::SubmissionRecordUnavailable {
                host: host.name.clone(),
                message: "target capability probe did not report has_python3=yes; refusing durable record publication".to_owned(),
            });
        }
        let stdin = submission_record_stdin_payload(&bytes);
        let expected_digest = match expected {
            Some(expected) => Some(crate::token::submission_record_digest(
                &expected
                    .encode()
                    .map_err(|error| JobClientError::SubmissionRecordProtocol {
                        host: authority.locator.clone(),
                        message: error.to_string(),
                    })?,
            )),
            None => None,
        };
        let out = match self
            .exec(
                host,
                &context,
                "submission record store",
                &submission_record_store_script(
                    &context.state_root,
                    identity,
                    owner,
                    expected_digest.as_deref(),
                ),
                Some(&stdin),
            )
            .await
        {
            Ok(out) => out,
            Err(error) => {
                return Err(JobClientError::SubmissionRecordUnavailable {
                    host: host.name.clone(),
                    message: error.to_string(),
                });
            }
        };
        parse_submission_record_store_response(
            &out,
            host,
            expected_digest.as_deref().unwrap_or("absent"),
        )
    }

    /// Reads the durable submission record owned by a token.
    ///
    /// `None` means the claim is valid but its record has not been published;
    /// callers must retain the claim and report reconciliation required. A
    /// malformed record is an error rather than an empty result.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError::SubmissionRecordUnavailable`] when the
    /// authority cannot be read, and [`JobClientError::SubmissionRecordProtocol`]
    /// for an owner mismatch or malformed record.
    pub async fn read_submission_record(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        token: &str,
        owner: &TokenOwner,
    ) -> Result<Option<SubmissionRecord>, JobClientError> {
        let identity = authority.token(token)?;
        self.read_submission_record_with_identity(authority, inventory, &identity, owner)
            .await
    }

    /// Reads the durable submission record using a persisted token identity.
    ///
    /// `None` means the claim is valid but its record has not been published;
    /// callers must retain the claim and report reconciliation required. A
    /// malformed record is an error rather than an empty result.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError::Authority`] for an invalid authority or
    /// identity, [`JobClientError::AuthorityIdentityMismatch`] when the
    /// resolved host does not match the authority's pinned machine identity,
    /// [`JobClientError::TokenAuthorityUnavailable`] when the authority cannot
    /// be reached, [`JobClientError::SubmissionRecordUnavailable`] when the
    /// record cannot be read, and [`JobClientError::SubmissionRecordProtocol`]
    /// when the identity belongs to another namespace or the response is
    /// malformed or owned by another caller.
    pub async fn read_submission_record_with_identity(
        &self,
        authority: &TokenAuthority,
        inventory: &[Host],
        identity: &TokenIdentity,
        owner: &TokenOwner,
    ) -> Result<Option<SubmissionRecord>, JobClientError> {
        validate_authority_token_identity(authority, identity)?;
        let (host, context) = self
            .authority_context(authority, inventory)
            .await
            .map_err(|error| authority_operation_error(error, &authority.locator))?;
        let out = match self
            .exec(
                host,
                &context,
                "submission record read",
                &submission_record_read_script(&context.state_root, identity, owner),
                None,
            )
            .await
        {
            Ok(out) => out,
            Err(error) => {
                return Err(JobClientError::SubmissionRecordUnavailable {
                    host: host.name.clone(),
                    message: error.to_string(),
                });
            }
        };
        parse_submission_record_read_response(&out, host)
    }

    /// Claims a token on its home host, sweeping the fleet if that host is
    /// unreachable.
    ///
    /// Returns `Won` only when nothing anywhere holds the token. An unreachable
    /// home host is deliberately *not* treated as "no token": that assumption
    /// is precisely how the duplicate this mechanism prevents gets launched.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`] when the home host is unreachable *and*
    /// some other host reports the token held — the caller must not proceed.
    pub async fn claim_token_fleetwide(
        &self,
        hosts: &[Host],
        token: &str,
        owner: &str,
    ) -> Result<crate::token::TokenClaim, JobClientError> {
        use crate::token::{self, TokenClaim};

        let digest = token::digest(token);
        let Some(home) = token::home(token, hosts) else {
            return Ok(TokenClaim::Won);
        };

        match self.claim_token(home, &digest, owner).await {
            Ok(TokenClaim::Pending) => {
                // The winner is mid-claim. Bounded backoff, because the gap
                // between the two `mkdir`s is one round trip at most.
                for _ in 0..5 {
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                    match self.lookup_token(home, &digest).await {
                        Ok(TokenClaim::Pending) => {}
                        other => return other,
                    }
                }
                Ok(TokenClaim::Pending)
            }
            Ok(claim) => Ok(claim),
            Err(home_error) => {
                // The home host is unreachable. Sweep the rest before deciding:
                // a token claimed earlier, when the fleet looked different, may
                // live elsewhere, and assuming absence launches the duplicate.
                for host in hosts {
                    if host.name == home.name {
                        continue;
                    }
                    if let Ok(TokenClaim::Lost { owner }) = self.lookup_token(host, &digest).await {
                        return Ok(TokenClaim::Lost { owner });
                    }
                }
                Err(home_error)
            }
        }
    }

    /// Stores a manifest's text on the host that owns its record.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn store_manifest(
        &self,
        host: &Host,
        manifest_id: &str,
        toml: &str,
    ) -> Result<(), JobClientError> {
        let bytes = toml.len();
        if bytes > launch::MANIFEST_FRAME_CEILING {
            return Err(JobClientError::ManifestTooLarge {
                bytes,
                ceiling: launch::MANIFEST_FRAME_CEILING,
            });
        }
        let context = self.context(host).await?;
        let decode_flag = context
            .capabilities
            .base64_decode_flag
            .as_deref()
            .filter(|flag| matches!(*flag, "-d" | "-D"))
            .unwrap_or("-d");
        let stdin = launch::manifest_stdin_payload(toml);
        let out = match self
            .exec(
                host,
                &context,
                "manifest store",
                &launch::store_manifest_script(&context.state_root, manifest_id, toml, decode_flag),
                Some(&stdin),
            )
            .await
        {
            Ok(out) => out,
            Err(JobClientError::Transport(TransportError::TimedOut { .. })) => {
                return Err(JobClientError::ManifestStoreIndeterminate {
                    host: host.name.clone(),
                    reason: "the manifest command timed out after it reached the target".to_owned(),
                });
            }
            // The command started, so the store may have happened.
            Err(JobClientError::Transport(error @ TransportError::PostSpawnFailed { .. })) => {
                return Err(JobClientError::ManifestStoreIndeterminate {
                    host: host.name.clone(),
                    reason: error.to_string(),
                });
            }
            Err(JobClientError::RemoteFailed { exit, stderr, .. })
                if exit < 0 || stderr.contains("response exceeded the output ceiling") =>
            {
                return Err(JobClientError::ManifestStoreIndeterminate {
                    host: host.name.clone(),
                    reason: stderr,
                });
            }
            Err(error) => return Err(error),
        };
        // The script exits zero either way, so the answer is in its output. A
        // store that failed and was reported as success is a `resume` that
        // finds nothing later, a long way from the cause.
        let mut stored = false;
        let mut malformed = false;
        for line in out.lines() {
            if line.trim() == "result=stored" && !stored {
                stored = true;
            } else {
                malformed = true;
            }
        }
        if !stored || malformed {
            return Err(JobClientError::ManifestStoreIndeterminate {
                host: host.name.clone(),
                reason: "the target response did not prove that the manifest was stored".to_owned(),
            });
        }
        Ok(())
    }

    /// Reads a stored manifest back, if this host has one.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn read_manifest(
        &self,
        host: &Host,
        manifest_id: &str,
    ) -> Result<Option<String>, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "manifest read",
                &launch::read_manifest_script(&context.state_root, manifest_id),
                None,
            )
            .await?;
        Ok(launch::parse_stored_manifest(&out))
    }

    /// Finds a stored manifest anywhere on the fleet.
    ///
    /// Tries the hash-derived home first, then sweeps. The sweep is not
    /// belt-and-braces: a manifest stored when the inventory had a different
    /// host list hashes to a different home, and refusing to look would turn
    /// "resume this" into "no such manifest" for the oldest sweeps.
    ///
    /// # Errors
    ///
    /// Never — an unreachable host is simply not where the manifest was found.
    pub async fn find_manifest(
        &self,
        hosts: &[Host],
        manifest_id: &str,
    ) -> Result<Option<(String, String)>, JobClientError> {
        let home = crate::token::home(manifest_id, hosts);
        if let Some(home) = home
            && let Ok(Some(text)) = self.read_manifest(home, manifest_id).await
        {
            return Ok(Some((home.name.clone(), text)));
        }
        for host in hosts {
            if home.is_some_and(|h| h.name == host.name) {
                continue;
            }
            if let Ok(Some(text)) = self.read_manifest(host, manifest_id).await {
                return Ok(Some((host.name.clone(), text)));
            }
        }
        Ok(None)
    }

    /// Finds a stored manifest while proving that every requested host was
    /// readable.
    ///
    /// A watch snapshot cannot treat an unreachable host as an absent member:
    /// the missing host may own a rank. This strict variant also rejects
    /// divergent copies of the same manifest, since their gang plans would
    /// not describe one immutable approval target. Each host's read runs under
    /// `deadline` (zero is unbounded), so a host that stalls after the
    /// handshake is a failed read rather than a snapshot that never returns.
    ///
    /// # Errors
    ///
    /// [`JobClientError`] when any requested host cannot be queried or when
    /// stored copies disagree.
    pub async fn find_manifest_strict(
        &self,
        hosts: &[Host],
        manifest_id: &str,
        deadline: std::time::Duration,
    ) -> Result<Option<(String, String)>, JobClientError> {
        let preferred = crate::token::home(manifest_id, hosts);
        let mut found: Option<(String, String)> = None;
        if let Some(host) = preferred
            && let Some(text) = crate::transport::within(
                &host.name,
                deadline,
                self.read_manifest(host, manifest_id),
            )
            .await?
        {
            found = Some((host.name.clone(), text));
        }
        for host in hosts {
            if preferred.is_some_and(|preferred| preferred.name == host.name) {
                continue;
            }
            let read = self.read_manifest(host, manifest_id);
            let Some(text) = crate::transport::within(&host.name, deadline, read).await? else {
                continue;
            };
            if let Some((found_on, existing)) = &found {
                if existing != &text {
                    return Err(JobClientError::RemoteFailed {
                        host: host.name.clone(),
                        operation: "manifest consistency".to_owned(),
                        exit: 1,
                        stderr: format!(
                            "manifest {manifest_id:?} differs from the copy on host {found_on:?}"
                        ),
                    });
                }
            } else {
                found = Some((host.name.clone(), text));
            }
        }
        Ok(found)
    }

    /// Every job on the fleet that came from one manifest.
    ///
    /// Reads the retained job directories rather than the active index, because
    /// resuming has to know what already *finished* as well as what is running.
    ///
    /// # Errors
    ///
    /// Never — an unreachable host contributes nothing rather than failing the
    /// whole query.
    pub async fn jobs_of_manifest(
        &self,
        hosts: &[Host],
        manifest_id: &str,
    ) -> Result<Vec<(String, JobMeta, JobStatus)>, JobClientError> {
        let mut out = Vec::new();
        for host in hosts {
            let Ok(report) = self.poll_scoped(host, &[], PollScope::All).await else {
                continue;
            };
            for observation in &report.jobs {
                let Ok(meta) = self.meta(host, &observation.id).await else {
                    continue;
                };
                if meta.manifest_id.as_deref() == Some(manifest_id) {
                    out.push((
                        host.name.clone(),
                        meta,
                        observation.reconcile(&report.boot_id),
                    ));
                }
            }
        }
        Ok(out)
    }

    /// Every retained job from one manifest, with no silent host omissions.
    ///
    /// Gang approval uses this instead of [`Self::jobs_of_manifest`]. The
    /// ordinary listing semantics intentionally skip unavailable hosts, while
    /// a gang snapshot must report uncertainty rather than turn an unreachable
    /// rank into a smaller, apparently complete world.
    ///
    /// # Errors
    ///
    /// [`JobClientError`] when a host poll or retained metadata read fails.
    /// Every polled job's record is read, in framed batches: membership is
    /// decided by `meta.json` alone, never by the poll line's label, so a
    /// record whose label disagrees can neither drop a rank nor hide a failure.
    /// Each host's poll and record reads share `deadline` (zero is
    /// unbounded).
    pub async fn jobs_of_manifest_strict(
        &self,
        hosts: &[Host],
        manifest_id: &str,
        deadline: std::time::Duration,
    ) -> Result<Vec<(String, JobMeta, JobStatus)>, JobClientError> {
        let mut out = Vec::new();
        for host in hosts {
            let reads = async {
                let report = self.poll_scoped(host, &[], PollScope::All).await?;
                let ids: Vec<JobId> = report
                    .jobs
                    .iter()
                    .map(|observation| observation.id.clone())
                    .collect();
                let mut next = report.jobs.iter();
                self.check_meta_records(host, &ids, |_, meta| {
                    let Some(observation) = next.next() else {
                        return Ok(());
                    };
                    if meta.manifest_id.as_deref() == Some(manifest_id) {
                        out.push((
                            host.name.clone(),
                            meta,
                            observation.reconcile(&report.boot_id),
                        ));
                    }
                    Ok(())
                })
                .await
            };
            crate::transport::within(&host.name, deadline, reads).await?;
        }
        Ok(out)
    }

    /// Every retained job from one manifest, the hosts that could not be read
    /// completely, and the retained records that could not be read at all.
    ///
    /// Resume uses this instead of [`Self::jobs_of_manifest`]. A
    /// matrix point still running on a host that is rebooting is not a point
    /// left to place, and the lenient read counted it as one — so a resume
    /// launched it again beside itself, which is exactly what
    /// [`crate::schedule::remaining_after`] exists to prevent. Unlike
    /// [`Self::jobs_of_manifest_strict`] it does not stop at the first failure:
    /// a face has to name *every* host it could not read, not the first.
    ///
    /// Only the records that may belong to the manifest are read. The poll
    /// line already carries each job's manifest (written at launch after
    /// `meta.json`), so a job it names as another manifest's is neither read
    /// nor able to fail the answer: one broken record from an unrelated sweep
    /// used to make every resume on its host refuse. A job with no manifest in
    /// its poll line — launched before the file existed, or stopped before it
    /// was written — still has its metadata read.
    ///
    /// A host is unreachable when its poll or a metadata read fails for a
    /// transport-class reason. A record is *unreadable* — reported per job in
    /// [`ManifestJobs::unreadable`], not as an unreachable host — when the host
    /// answered but its `meta.json` does not parse, carries another schema, or
    /// is absent from a directory that is still there. Absence is looked at
    /// twice, because it is not always a broken record:
    ///
    /// - A job whose status file says `lost` and has no `meta.json` is
    ///   skipped. The launch recipe writes `meta.json` before it spawns the
    ///   supervisor, and only the supervisor starts a payload, so a terminal
    ///   record without metadata is a launch that failed before handoff (the
    ///   pre-launch cleanup marks it `lost`): nothing of it ever ran.
    /// - A job still `launching` (or with no status file) and no `meta.json`
    ///   whose start key names another boot than the host's current one is
    ///   skipped: the host rebooted under that launch, so nothing of it can
    ///   be running. The same record from the current boot is not skipped.
    /// - Otherwise the directory is asked about once more. A job in the middle
    ///   of launching reads as "no such job" too, and so does one the
    ///   retention sweep removed between the poll and the read; only a host
    ///   that then does not report the job lets it be skipped. That second
    ///   round trip happens only on the rare path.
    ///
    /// Hosts are read concurrently, bounded by `concurrency`; `jobs` keeps the
    /// order the hosts were given in, and `unreachable` and `unreadable` are
    /// sorted by host name (and then job id).
    pub async fn jobs_of_manifest_counted(
        &self,
        hosts: &[Host],
        manifest_id: &str,
        concurrency: usize,
    ) -> ManifestJobs {
        let mut reads = Vec::with_capacity(hosts.len());
        for host in hosts {
            reads.push(self.jobs_of_manifest_on(host, manifest_id));
        }
        let mut out = ManifestJobs::default();
        for (host, read) in hosts
            .iter()
            .zip(crate::fanout::buffered(reads, concurrency.max(1)).await)
        {
            match read {
                Ok(host_jobs) => {
                    out.jobs.extend(host_jobs.jobs);
                    out.unreadable.extend(host_jobs.unreadable);
                    out.liveness_errors.extend(host_jobs.liveness_errors);
                }
                Err(error) => out.unreachable.push((host.name.clone(), error)),
            }
        }
        out.unreachable.sort_by(|a, b| a.0.cmp(&b.0));
        out.unreadable
            .sort_by(|a, b| (&a.host, &a.job_id).cmp(&(&b.host, &b.job_id)));
        out
    }

    /// One host's half of [`Self::jobs_of_manifest_counted`]: its retained
    /// jobs from the manifest and the records that could not be read, or the
    /// error that makes the host's answer incomplete.
    async fn jobs_of_manifest_on(
        &self,
        host: &Host,
        manifest_id: &str,
    ) -> Result<ManifestHostJobs, JobClientError> {
        let report = self.poll_scoped(host, &[], PollScope::All).await?;
        let mut out = Vec::new();
        let mut unreadable = Vec::new();
        let mut liveness_errors = BTreeMap::new();
        // The poll line carries the name as `poll_label` leaves it, so that is
        // what it is compared with; the raw name is compared with `meta.json`.
        let label = crate::job::poll_label(manifest_id);
        let candidates: Vec<_> = report
            .jobs
            .iter()
            .filter(|observation| may_be_of_manifest(observation, label.as_ref()))
            .collect();
        // One framed read per batch rather than one exec per job: a sweep of
        // hundreds of points was as many round trips per host. Each answer is
        // what the single read would have said, so the arms below decide each
        // record exactly as before.
        let ids: Vec<JobId> = candidates
            .iter()
            .map(|observation| observation.id.clone())
            .collect();
        let reads = self.meta_each(host, &ids).await?;
        for (observation, read) in candidates.into_iter().zip(reads) {
            let meta = match read {
                Ok(meta) => meta,
                // A launch that failed before handoff: never ran, see above.
                // The raw status, not the reconciled one — reconciliation can
                // call a launch still in progress `lost`. Only `lost`: that is
                // the one status the pre-launch cleanup writes, and any other
                // terminal status without metadata is not a record this path
                // knows how to have produced.
                Err(JobClientError::NoSuchJob { .. }) if observation.status == JobStatus::Lost => {
                    continue;
                }
                // A launch the host rebooted under: still `launching` (or
                // with no status file, which the poll reports as `launching`),
                // with a start key from another boot. Whatever that directory
                // started, it did not survive the boot boundary, so it cannot
                // be running — the same conclusion reconciliation reaches, but
                // only its boot rule, not its liveness guess, which can call a
                // launch still in progress `lost`. A same-boot record stays a
                // refusal: removing the directory is the fix there. So does
                // one whose process group the poll still sees alive: that is
                // live evidence the boot rule cannot outweigh — a boot id
                // misread or rewritten is not a reason to count a running
                // point as never launched and place it again beside itself.
                Err(JobClientError::NoSuchJob { .. })
                    if observation.status == JobStatus::Launching
                        && !observation.group_alive
                        && observation.start_key.as_ref().is_some_and(|key| {
                            crate::job::valid_boot_id(&report.boot_id)
                                && crate::job::valid_boot_id(&key.boot_id)
                                && key.boot_id != report.boot_id
                        }) =>
                {
                    continue;
                }
                Err(missing @ JobClientError::NoSuchJob { .. }) => {
                    // Gone, or not written yet? Only the first is safe to skip.
                    let again = self
                        .poll_scoped(
                            host,
                            std::slice::from_ref(&observation.id),
                            PollScope::Active,
                        )
                        .await?;
                    if !again.jobs.iter().any(|j| j.id == observation.id) {
                        continue;
                    }
                    unreadable.push(self.unreadable_job(host, &observation.id, missing).await?);
                    continue;
                }
                Err(
                    broken @ (JobClientError::CorruptMetadata { .. }
                    | JobClientError::SchemaMismatch { .. }),
                ) => {
                    unreadable.push(self.unreadable_job(host, &observation.id, broken).await?);
                    continue;
                }
                Err(error) => return Err(error),
            };
            if meta.manifest_id.as_deref() == Some(manifest_id) {
                if let Some(error) = &observation.liveness_error {
                    liveness_errors
                        .insert((host.name.clone(), observation.id.clone()), error.clone());
                }
                out.push((
                    host.name.clone(),
                    meta,
                    observation.reconcile(&report.boot_id),
                ));
            }
        }
        Ok(ManifestHostJobs {
            jobs: out,
            unreadable,
            liveness_errors,
        })
    }

    /// Names a retained record that could not be read, with the directory an
    /// operator would look at on the host.
    async fn unreadable_job(
        &self,
        host: &Host,
        id: &JobId,
        error: JobClientError,
    ) -> Result<UnreadableJob, JobClientError> {
        // Already resolved by the poll that found the job, so this is a cache
        // read rather than a round trip.
        let context = self.context(host).await?;
        Ok(UnreadableJob {
            host: host.name.clone(),
            job_id: id.clone(),
            path: context.state_root.job_dir(id),
            error,
        })
    }

    /// Finds a stored manifest, or says which hosts could not be searched.
    ///
    /// [`Self::find_manifest`] answers "not found" when the only copy is on a
    /// host that did not answer, and resume turned that into "no stored
    /// manifest" — a `not_stored` refusal for a fleet that was never fully
    /// asked. This variant keeps the same search order (the
    /// hash-derived home first, then every other host) and stops at the first
    /// copy, but an answer of "not found" is only [`ManifestSearch::Missing`]
    /// when every host was read; otherwise it is
    /// [`ManifestSearch::Unanswered`], naming each host with its error, sorted
    /// by host name.
    ///
    /// Unlike [`Self::find_manifest_strict`] divergent copies are not checked:
    /// the first copy found is the answer, as it is for the lenient search.
    pub async fn find_manifest_counted(&self, hosts: &[Host], manifest_id: &str) -> ManifestSearch {
        let home = crate::token::home(manifest_id, hosts);
        let order = home.into_iter().chain(
            hosts
                .iter()
                .filter(|host| home.is_none_or(|h| h.name != host.name)),
        );
        let mut unanswered = Vec::new();
        for host in order {
            match self.read_manifest(host, manifest_id).await {
                Ok(Some(text)) => {
                    return ManifestSearch::Found {
                        host: host.name.clone(),
                        text,
                    };
                }
                Ok(None) => {}
                Err(error) => unanswered.push((host.name.clone(), error)),
            }
        }
        if unanswered.is_empty() {
            ManifestSearch::Missing
        } else {
            unanswered.sort_by(|a: &(String, JobClientError), b| a.0.cmp(&b.0));
            ManifestSearch::Unanswered(unanswered)
        }
    }

    /// Lists jobs belonging to other UNIX users on a host.
    ///
    /// Returns the jobs and the number of home directories that could not be
    /// read — on most systems most of them cannot, and reporting "nobody" when
    /// the answer is "I could not look" would be worse than saying nothing.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn foreign_jobs(
        &self,
        host: &Host,
    ) -> Result<(Vec<launch::ForeignJob>, u32), JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "foreign jobs",
                &launch::foreign_jobs_script(&context.capabilities.home),
                None,
            )
            .await?;
        Ok(launch::parse_foreign_jobs(&out))
    }

    /// Launches an admitted gang, rank by rank.
    ///
    /// Launching is **not atomic and the design says so**: admission is
    /// all-or-nothing, but N workers are N independent SSH execs with no
    /// two-phase commit. If one fails, the ranks already started are cancelled
    /// unless the policy says to leave them — recorded as a defined state
    /// rather than left as N orphans waiting on a `world_size` that will never
    /// arrive.
    ///
    /// # Errors
    ///
    /// The first launch failure, after cleaning up whatever had started.
    pub async fn launch_gang(
        &self,
        hosts: &[Host],
        plan: &crate::gang::GangPlan,
        admission: &crate::gang::Admission,
        gang_id: &str,
        options: &GangLaunchOptions,
    ) -> Result<Vec<(u32, String, JobId)>, JobClientError> {
        let submission_id = legacy_gang_submission_id(gang_id, plan);
        self.launch_gang_with_submission_id(
            hosts,
            plan,
            admission,
            gang_id,
            &submission_id,
            options,
        )
        .await
    }

    /// Launches an admitted gang using a caller-persisted submission identity.
    ///
    /// The submission identity is the retry boundary. Every rank id and the
    /// hostfile path derive from it, so a lost response or a resumed partial
    /// launch addresses the same target records. Callers that have an
    /// idempotency authority should pass the authority's persisted submission
    /// identity here; [`Self::launch_gang`] remains a compatibility wrapper for
    /// untokened callers.
    ///
    /// All admission and target preparation happens before the first rank is
    /// submitted. In particular, rank 0's hostfile is immutable and ready for
    /// the process before any rank can consume its rendezvous environment.
    ///
    /// # Errors
    ///
    /// The first invalid admission, hostfile publication, or rank launch error.
    pub async fn launch_gang_with_submission_id(
        &self,
        hosts: &[Host],
        plan: &crate::gang::GangPlan,
        admission: &crate::gang::Admission,
        gang_id: &str,
        submission_id: &str,
        options: &GangLaunchOptions,
    ) -> Result<Vec<(u32, String, JobId)>, JobClientError> {
        // Untokened callers have no authority creation record. Derive one
        // stable timestamp so retries keep the same rank ids; tokenized
        // callers use the persisted `_at` form instead.
        self.launch_gang_with_submission_id_at(
            hosts,
            plan,
            admission,
            gang_id,
            submission_id,
            legacy_submission_timestamp(submission_id),
            options,
        )
        .await
    }

    /// Launches a gang with a caller-captured passthrough environment.
    ///
    /// The snapshot must be captured before claim or admission. This seam is
    /// used by the submission scheduler so every rank and retry receives the
    /// same values even if the client's process environment changes later.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError`] when validation, hostfile publication, or a
    /// rank launch fails.
    #[expect(
        clippy::too_many_arguments,
        reason = "retain the public compatibility API while the request data remains shared"
    )]
    pub async fn launch_gang_with_submission_id_and_environment(
        &self,
        hosts: &[Host],
        plan: &crate::gang::GangPlan,
        admission: &crate::gang::Admission,
        gang_id: &str,
        submission_id: &str,
        options: &GangLaunchOptions,
        effective_environment: &crate::env::CapturedEnvironment,
    ) -> Result<Vec<(u32, String, JobId)>, JobClientError> {
        self.launch_gang_with_submission_id_at_and_environment(
            hosts,
            plan,
            admission,
            gang_id,
            submission_id,
            legacy_submission_timestamp(submission_id),
            options,
            effective_environment,
        )
        .await
    }

    /// Launches a gang with a persisted submission identity and authority
    /// creation time.
    ///
    /// The creation time is part of each rank's stable ULID prefix. Callers
    /// using a token authority must pass the `created_at_ms` carried by the
    /// winning owner record; a retry must reuse that value exactly.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError`] when validation, hostfile publication, or a
    /// rank launch fails.
    #[expect(
        clippy::too_many_arguments,
        reason = "retain the public compatibility API while the request data remains shared"
    )]
    pub async fn launch_gang_with_submission_id_at(
        &self,
        hosts: &[Host],
        plan: &crate::gang::GangPlan,
        admission: &crate::gang::Admission,
        gang_id: &str,
        submission_id: &str,
        created_at_ms: u64,
        options: &GangLaunchOptions,
    ) -> Result<Vec<(u32, String, JobId)>, JobClientError> {
        let effective_environment =
            crate::env::CapturedEnvironment::capture(&options.env_passthrough);
        self.launch_gang_with_submission_id_at_and_environment(
            hosts,
            plan,
            admission,
            gang_id,
            submission_id,
            created_at_ms,
            options,
            &effective_environment,
        )
        .await
    }

    /// Launches a gang with a persisted identity and a caller-captured
    /// passthrough environment.
    ///
    /// # Errors
    ///
    /// Returns [`JobClientError`] when validation, hostfile publication, or a
    /// rank launch fails.
    #[expect(
        clippy::too_many_arguments,
        reason = "retain the public compatibility API while the request data remains shared"
    )]
    pub async fn launch_gang_with_submission_id_at_and_environment(
        &self,
        hosts: &[Host],
        plan: &crate::gang::GangPlan,
        admission: &crate::gang::Admission,
        gang_id: &str,
        submission_id: &str,
        created_at_ms: u64,
        options: &GangLaunchOptions,
        effective_environment: &crate::env::CapturedEnvironment,
    ) -> Result<Vec<(u32, String, JobId)>, JobClientError> {
        self.launch_gang_with_submission_id_at_and_environment_with_origin(
            hosts,
            plan,
            admission,
            gang_id,
            submission_id,
            created_at_ms,
            options,
            effective_environment,
        )
        .await
        .map(|ranks| {
            ranks
                .into_iter()
                .map(|(rank, host, id, _origin)| (rank, host, id))
                .collect()
        })
    }

    /// Launches a gang and preserves whether this caller created or reconciled
    /// each deterministic rank. Coordinated schedulers use this to run
    /// placement observers only for ranks created by this invocation.
    #[expect(
        clippy::too_many_arguments,
        reason = "retain the shared gang transaction and compatibility argument set"
    )]
    pub(crate) async fn launch_gang_with_submission_id_at_and_environment_with_origin(
        &self,
        hosts: &[Host],
        plan: &crate::gang::GangPlan,
        admission: &crate::gang::Admission,
        gang_id: &str,
        submission_id: &str,
        created_at_ms: u64,
        options: &GangLaunchOptions,
        effective_environment: &crate::env::CapturedEnvironment,
    ) -> Result<Vec<(u32, String, JobId, SubmitOrigin)>, JobClientError> {
        let input = GangLaunchRequest {
            hosts,
            plan,
            admission,
            gang_id,
            submission_id,
            created_at_ms,
            options,
            effective_environment,
        };
        let mut sink = IgnoreGangAcknowledgements;
        self.launch_gang_request(&input, &mut sink).await
    }

    pub(crate) async fn launch_gang_request(
        &self,
        input: &GangLaunchRequest<'_>,
        sink: &mut dyn GangAcknowledgementSink,
    ) -> Result<Vec<(u32, String, JobId, SubmitOrigin)>, JobClientError> {
        validate_gang_launch_request(input)?;
        let prepared = self.prepare_gang_launch(input).await?;
        self.write_hostfile(
            &prepared.rank_zero_host,
            &prepared.hostfile,
            &prepared.hostfile_contents,
            input.submission_id,
        )
        .await?;

        let mut launched = Vec::with_capacity(prepared.ranks.len());
        let mut owned = Vec::with_capacity(prepared.ranks.len());
        let mut acknowledged = Vec::with_capacity(prepared.ranks.len());
        for rank in prepared.ranks {
            let PreparedGangRank {
                assignment,
                host,
                request,
            } = rank;
            match self.submit_with_origin(&host, &request).await {
                Ok((id, origin)) => {
                    launched.push((assignment.rank, host.name.clone(), id.clone(), origin));
                    if origin == SubmitOrigin::Created {
                        owned.push((assignment.rank, host.name.clone(), id.clone()));
                    }
                    let acknowledgement = GangRankAcknowledgement {
                        rank: assignment.rank,
                        host: host.name.clone(),
                        job_id: id,
                        origin,
                    };
                    acknowledged.push(acknowledgement.clone());
                    sink.acknowledged(acknowledgement).await?;
                }
                Err(error) => {
                    let source = if let Some(cleanup) =
                        self.unwind_gang(input.hosts, &owned, input.plan).await
                    {
                        JobClientError::GangCleanupUnresolved {
                            submission_id: input.submission_id.to_owned(),
                            source: Box::new(error),
                            unresolved: cleanup.unresolved,
                            first_job_id: cleanup.first_job_id,
                            reason: cleanup.reason,
                        }
                    } else {
                        error
                    };
                    if acknowledged.is_empty() {
                        return Err(source);
                    }
                    return Err(JobClientError::PartialGangLaunch {
                        submission_id: input.submission_id.to_owned(),
                        acknowledged,
                        source: Box::new(source),
                    });
                }
            }
        }
        Ok(launched)
    }

    async fn prepare_gang_launch(
        &self,
        input: &GangLaunchRequest<'_>,
    ) -> Result<PreparedGangLaunch, JobClientError> {
        let context_by_host = self.probe_gang_contexts(input).await?;
        let rank_zero = input
            .admission
            .assignments
            .iter()
            .find(|assignment| assignment.rank == 0)
            .ok_or_else(|| {
                gang_invalid(input.submission_id, "admission has no rank 0 coordinator")
            })?;
        let rank_zero_host = input
            .hosts
            .iter()
            .find(|host| host.name == rank_zero.host)
            .cloned()
            .ok_or_else(|| {
                gang_invalid(
                    input.submission_id,
                    "rank 0 host disappeared before hostfile publication",
                )
            })?;
        let rank_zero_context = context_by_host.get(&rank_zero.host).ok_or_else(|| {
            gang_invalid(input.submission_id, "rank 0 host has no prepared context")
        })?;
        let hostfile = hostfile_path(rank_zero_context.state_root.path(), input.submission_id);
        let hostfile_contents = input.admission.hostfile();

        let mut ranks = Vec::with_capacity(input.admission.assignments.len());
        for assignment in &input.admission.assignments {
            let host = input
                .hosts
                .iter()
                .find(|host| host.name == assignment.host)
                .cloned()
                .ok_or_else(|| {
                    gang_invalid(
                        input.submission_id,
                        format!(
                            "rank {} names unknown host {:?}",
                            assignment.rank, assignment.host
                        ),
                    )
                })?;
            let requirement = input
                .plan
                .ranks
                .get(usize::try_from(assignment.rank).unwrap_or(usize::MAX))
                .ok_or_else(|| {
                    gang_invalid(
                        input.submission_id,
                        format!("rank {} has no plan requirement", assignment.rank),
                    )
                })?;
            let request = prepare_gang_rank(input, assignment, &host, requirement, &hostfile)?;
            let context = context_by_host.get(&host.name).ok_or_else(|| {
                gang_invalid(
                    input.submission_id,
                    format!("rank {} host has no prepared context", assignment.rank),
                )
            })?;
            Self::check_job_support(&host, context, &request)?;
            ranks.push(PreparedGangRank {
                assignment: assignment.clone(),
                host,
                request,
            });
        }

        Ok(PreparedGangLaunch {
            rank_zero_host,
            hostfile,
            hostfile_contents,
            ranks,
        })
    }

    async fn probe_gang_contexts(
        &self,
        input: &GangLaunchRequest<'_>,
    ) -> Result<HashMap<String, Arc<HostContext>>, JobClientError> {
        let mut contexts = HashMap::new();
        for assignment in &input.admission.assignments {
            if contexts.contains_key(&assignment.host) {
                continue;
            }
            let host = input
                .hosts
                .iter()
                .find(|host| host.name == assignment.host)
                .ok_or_else(|| {
                    gang_invalid(
                        input.submission_id,
                        format!(
                            "rank {} names unknown host {:?}",
                            assignment.rank, assignment.host
                        ),
                    )
                })?;
            let context = self.context(host).await?;
            contexts.insert(host.name.clone(), context);
        }
        Ok(contexts)
    }

    /// Cancels the ranks that had started when a gang launch failed.
    async fn unwind_gang(
        &self,
        hosts: &[Host],
        launched: &[(u32, String, JobId)],
        plan: &crate::gang::GangPlan,
    ) -> Option<GangCleanupSummary> {
        if plan.on_worker_exit == crate::gang::OnWorkerExit::Ignore {
            // The one policy that says to leave survivors alone means exactly
            // that, including here.
            return None;
        }
        // Every launched rank is asked at once, one host's after another: each
        // cancel can wait out its grace, so unwinding a wide gang took the
        // sum. The first unresolved rank in launch order names the summary.
        let runs = crate::fanout::host_runs(
            launched
                .iter()
                .map(|(_, host_name, id)| (host_name.as_str(), id.as_str())),
        );
        let mut asks = Vec::with_capacity(runs.len());
        for run in runs {
            asks.push(async move {
                let mut answers = Vec::with_capacity(run.len());
                for index in run {
                    let (_, host_name, id) = &launched[index];
                    answers.push((index, self.unwind_rank(hosts, host_name, id).await));
                }
                answers
            });
        }
        let reasons = crate::fanout::in_given_order(
            crate::fanout::buffered(asks, crate::fanout::DEFAULT_PROBE_CONCURRENCY).await,
        );
        let mut summary: Option<GangCleanupSummary> = None;
        for ((_, _, id), reason) in launched.iter().zip(reasons) {
            if let Some(mut reason) = reason {
                if let Some(summary) = summary.as_mut() {
                    summary.unresolved = summary.unresolved.saturating_add(1);
                } else {
                    if reason.len() > 4096 {
                        let mut end = 4096;
                        while !reason.is_char_boundary(end) {
                            end -= 1;
                        }
                        reason.truncate(end);
                        reason.push_str(" [truncated]");
                    }
                    summary = Some(GangCleanupSummary {
                        unresolved: 1,
                        first_job_id: id.to_string(),
                        reason,
                    });
                }
            }
        }
        summary
    }

    /// Why cancelling one launched rank left it unresolved, or `None`.
    async fn unwind_rank(&self, hosts: &[Host], host_name: &str, id: &JobId) -> Option<String> {
        let Some(host) = hosts.iter().find(|h| h.name == host_name) else {
            return Some("the launch host is no longer available for cancellation".to_owned());
        };
        match self
            .cancel(host, id, crate::launch::DEFAULT_KILL_GRACE_SECS)
            .await
        {
            Ok(
                CancelOutcome::Terminated
                | CancelOutcome::Killed
                | CancelOutcome::AlreadyGone
                | CancelOutcome::StaleBoot,
            ) => None,
            Ok(outcome) => Some(format!("cancellation returned {outcome:?}")),
            Err(error) => Some(format!("cancellation failed: {error}")),
        }
    }

    /// Publishes rank 0's mpirun hostfile before any rank launch.
    async fn write_hostfile(
        &self,
        host: &Host,
        path: &str,
        contents: &str,
        submission_id: &str,
    ) -> Result<(), JobClientError> {
        let context = self.context(host).await?;
        let directory = path.rsplit_once('/').map_or("", |(dir, _)| dir).to_owned();
        let gang_root = directory
            .rsplit_once('/')
            .map_or_else(|| directory.clone(), |(root, _)| root.to_owned());
        let script = Script::new([
            "sh",
            "-c",
            // The hostfile is an immutable submission artifact. An exclusive
            // temporary plus `ln` prevents a retry with a changed admission
            // from replacing the file a running rank already consumes.
            &format!(
                "set -e; umask 077; \
                 if [ -L {root} ] || {{ [ -e {root} ] && [ ! -d {root} ]; }}; then exit 3; fi; \
                 mkdir -p {root}; chmod 700 {root}; \
                 if [ -L {dir} ] || {{ [ -e {dir} ] && [ ! -d {dir} ]; }}; then exit 3; fi; \
                 mkdir -p {dir}; chmod 700 {dir}; \
                 tmp={file}.tmp.$$; (set -C; : >\"$tmp\"); \
                 cat >\"$tmp\"; chmod 600 \"$tmp\"; \
                 if [ -L {file} ]; then rm -f \"$tmp\"; exit 3; fi; \
                 if [ -e {file} ]; then \
                   cmp -s \"$tmp\" {file} || {{ rm -f \"$tmp\"; exit 3; }}; \
                 else \
                   if ln \"$tmp\" {file} 2>/dev/null; then :; \
                   else cmp -s \"$tmp\" {file} || {{ rm -f \"$tmp\"; exit 3; }}; fi; \
                 fi; rm -f \"$tmp\"",
                root = crate::render::sh_quote(&gang_root),
                dir = crate::render::sh_quote(&directory),
                file = crate::render::sh_quote(path)
            ),
        ]);
        let command = context
            .wire
            .render_script(&script)
            .map_err(|e| JobClientError::Launch(crate::launch::LaunchError::from(e)))?;
        let outcome = match self
            .transport
            .exec(host, &command, Some(contents.as_bytes()))
            .await
        {
            Ok(outcome) => outcome,
            Err(error @ TransportError::TimedOut { .. }) => {
                return Err(JobClientError::LaunchIndeterminate {
                    id: submission_id.to_owned(),
                    host: host.name.clone(),
                    reason: format!("hostfile publication timed out: {error}"),
                });
            }
            // The command started, so the hostfile may be published.
            Err(error @ TransportError::PostSpawnFailed { .. }) => {
                return Err(JobClientError::LaunchIndeterminate {
                    id: submission_id.to_owned(),
                    host: host.name.clone(),
                    reason: format!("hostfile publication was not confirmed: {error}"),
                });
            }
            Err(error) => return Err(JobClientError::Transport(error)),
        };
        // A transport that delivered the command is not a command that worked:
        // a full disk, a read-only state root or a conflicting retry all come
        // back as a clean exec with a non-zero status.
        if outcome.truncated {
            return Err(JobClientError::LaunchIndeterminate {
                id: submission_id.to_owned(),
                host: host.name.clone(),
                reason: format!(
                    "hostfile publication response exceeded the output ceiling at {path}"
                ),
            });
        }
        if outcome.exit.is_none() {
            return Err(JobClientError::LaunchIndeterminate {
                id: submission_id.to_owned(),
                host: host.name.clone(),
                reason: format!("hostfile publication ended without an exit status at {path}"),
            });
        }
        if outcome.exit != Some(0) {
            if outcome.exit == Some(3) {
                return Err(JobClientError::IdempotencyConflict {
                    id: submission_id.to_owned(),
                    host: host.name.clone(),
                    reason: format!(
                        "hostfile at {path} is not compatible: the target already has a different immutable hostfile"
                    ),
                });
            }
            return Err(JobClientError::RemoteFailed {
                operation: "gang hostfile".to_owned(),
                host: host.name.clone(),
                exit: outcome.exit.unwrap_or(-1),
                stderr: outcome.stderr.trim().to_owned(),
            });
        }
        Ok(())
    }

    /// Reclaims every lease held by a job that is gone.
    ///
    /// Only the supervisor releases a lease in the normal case, because it
    /// outlives the client by construction. That leaves one hole: a job whose
    /// supervisor died — an OOM kill, a reboot — holds its slots forever, and a
    /// host quietly loses capacity every time it happens. This is the deliberate
    /// act that closes it, and it re-checks liveness on the target rather than
    /// trusting a decision the client made several round trips ago.
    ///
    /// Returns the number of leases actually reclaimed.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`] or [`JobClientError::LaunchIndeterminate`]
    /// when the target cannot establish that an owner process group is absent,
    /// and any error of [`Self::meta`] other than
    /// [`JobClientError::NoSuchJob`] when the job's slots cannot be learned.
    pub async fn reclaim_lost(&self, host: &Host, id: &JobId) -> Result<usize, JobClientError> {
        let context = self.context(host).await?;
        // Only a record the target says is not there means there is nothing to
        // reclaim. An unreachable host or an unreadable record is a reclaim
        // that did not happen, and reporting it as zero leases freed hides a
        // host that is still losing capacity.
        let meta = match self.meta(host, id).await {
            Ok(meta) => meta,
            Err(JobClientError::NoSuchJob { .. }) => return Ok(0),
            Err(error) => return Err(error),
        };
        let mut reclaimed = 0;
        for (index, slot) in meta.slots.iter().enumerate() {
            // The tomb name only has to be unique among concurrent reclaimers
            // of the same slot, and the job id already is.
            let tomb = format!("{id}-{index}");
            let out = self
                .exec(
                    host,
                    &context,
                    "lease reclaim",
                    &launch::reclaim_slot_script(&context.state_root, slot, id, &tomb),
                    None,
                )
                .await?;
            match launch::parse_reclaim(&out) {
                launch::Reclaim::Reclaimed => reclaimed += 1,
                launch::Reclaim::OwnerUnknown => {
                    return Err(JobClientError::LaunchIndeterminate {
                        id: id.to_string(),
                        host: host.name.clone(),
                        reason: "the target could not establish owner process-group absence; the lease remains held".to_owned(),
                    });
                }
                launch::Reclaim::Absent
                | launch::Reclaim::NotOwner
                | launch::Reclaim::NotLost
                | launch::Reclaim::OwnerAlive
                | launch::Reclaim::Raced => {}
            }
        }
        Ok(reclaimed)
    }

    /// Reads a host's slot occupancy from the host itself.
    ///
    /// # Errors
    ///
    /// [`JobClientError::Transport`].
    pub async fn occupancy(&self, host: &Host) -> Result<Occupancy, JobClientError> {
        let context = self.context(host).await?;
        let out = self
            .exec(
                host,
                &context,
                "occupancy",
                &occupancy_script(&context.state_root),
                None,
            )
            .await?;
        let mut held = Vec::new();
        for line in out.lines() {
            if let Some(value) = line.trim().strip_prefix("slot=")
                && let Ok(index) = value.parse()
            {
                held.push(index);
            }
        }
        held.sort_unstable();
        let capacity_policy = self.capacity_policy(host).await;
        Ok(Occupancy {
            held,
            capacity: capacity_policy.effective,
            capacity_policy: Some(capacity_policy),
        })
    }

    /// Reads placement evidence in one target interpreter after context
    /// warm-up. Missing authoritative evidence excludes the host.
    pub(crate) async fn placement_read(
        &self,
        host: &Host,
        sampler: Option<&crate::telemetry::Sampler>,
    ) -> Option<crate::placement_read::Read> {
        let context = self.context(host).await.ok()?;
        Some(crate::placement_read::read(self.transport, host, &context, sampler).await)
    }
}

/// A script that hands a set of leases back.
///
/// A zero-slot tenant reservation is shared by every retry of one explicit
/// job id. If the target job directory already exists, that directory is the
/// winner's claim even when its metadata is still being published. Retaining
/// the tenant lease in that case prevents a losing retry from opening the cap
/// while the winner is live.
fn release_script(state_root: &StateRoot, slots: &[String], id: &JobId) -> String {
    use std::fmt::Write as _;

    use crate::render::sh_quote;

    let mut s = String::new();
    let _ = writeln!(s, "SD_JOB={}", sh_quote(id.as_str()));
    let _ = writeln!(s, "SD_TENANTS={}", sh_quote(&tenant_lease_path(state_root)));
    let _ = writeln!(s, "SD_JOB_DIR={}", sh_quote(&state_root.job_dir(id)));
    let _ = writeln!(
        s,
        "SD_CLAIM={}",
        sh_quote(&format!("{}/claims/{id}", state_root.path()))
    );
    for slot in slots {
        let quoted = sh_quote(slot);
        let _ = writeln!(
            s,
            "if [ {quoted} = \"$SD_TENANTS\" ] && [ -d \"$SD_JOB_DIR\" ]; then :; else"
        );
        let _ = writeln!(s, "  rmdir {quoted}/\"$SD_JOB\" 2>/dev/null || true");
        let _ = writeln!(s, "  rmdir {quoted} 2>/dev/null || true");
        let _ = writeln!(s, "fi");
    }
    // A pre-launch failure has no job directory and therefore owns the id
    // claim. Once a job directory exists, keep the claim for its supervisor;
    // removing it from a losing retry would let a third caller reserve another
    // GPU while the winner is still being reconciled.
    let _ = writeln!(
        s,
        "if [ ! -d \"$SD_JOB_DIR\" ]; then rmdir \"$SD_CLAIM\" 2>/dev/null || true; fi"
    );
    s
}

/// A tenant reservation result. The reservation path itself is stable for the
/// whole host and is recorded as one of the job's lease paths.
#[derive(Debug, Clone, PartialEq, Eq)]
enum TenantClaim {
    Claimed { lease: String },
    Full { running: usize },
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

/// Result of the target-side id gate and slot claim.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SlotClaim {
    /// This caller owns the returned slot paths.
    Claimed(Vec<String>),
    /// Another caller already owns this deterministic id.
    Existing,
}

/// Number of lease paths a request records in `meta.json`.
fn expected_slot_count(request: &SubmitRequest) -> usize {
    if request.slots == 0 {
        usize::from(request.max_tenants.is_some())
    } else {
        usize::try_from(request.slots).unwrap_or(usize::MAX)
    }
}

/// Compares the immutable metadata of a deterministic retry.
///
/// `owner`, `submitted_at` and exact lease paths are intentionally excluded:
/// the first two are client-local facts and target lease selection is allowed
/// to differ after a reconciliation. The command is checked separately by
/// `reconcile_existing_submission`.
fn metadata_matches(meta: &JobMeta, expected: &JobMeta, expected_slots: usize) -> bool {
    meta.schema == expected.schema
        && meta.job_id == expected.job_id
        && meta.manifest_id == expected.manifest_id
        && meta.run_id == expected.run_id
        && meta.gang_id == expected.gang_id
        && meta.rank == expected.rank
        && meta.tag == expected.tag
        && meta.host == expected.host
        && meta.slots.len() == expected_slots
        && meta.log_cap_bytes == expected.log_cap_bytes
        && meta.axes == expected.axes
        && meta.workflow == expected.workflow
        && meta.workflow_stage == expected.workflow_stage
        && meta.workflow_external_work == expected.workflow_external_work
}

/// Encodes the command record exactly as [`launch`] writes it to `cmd`.
///
/// `RenderedCommand` intentionally remains an internal, non-serialized model
/// type. Its two variants use different JSON shapes on disk, so comparing the
/// same record here keeps deterministic retry reconciliation aligned with the
/// launch script without widening that public type's serialization contract.
fn command_record(command: &RenderedCommand) -> Result<String, serde_json::Error> {
    launch::command_record(command)
}

/// Renders the immutable target-side scripts used to reconcile a deterministic
/// retry. The metadata's lease paths come from the existing record: they are
/// part of the supervisor script, but a retry has not acquired a second lease.
fn reconciliation_scripts(
    expected: &LaunchSpec,
    slots: &[String],
) -> Result<(String, String), String> {
    let mut comparison = expected.clone();
    comparison.meta.slots = slots.to_vec();
    let rendered = launch(&comparison).map_err(|error| error.to_string())?;
    let terminator = format!("SPACEDECK_EOF_{}", &comparison.job_id.as_str()[3..]);
    let payload =
        extract_launch_heredoc(&rendered.script, "cat >\"$SD_DIR/payload.sh\"", &terminator)
            .ok_or_else(|| "generated launch is missing its payload script".to_owned())?;
    let supervisor = extract_launch_heredoc(
        &rendered.script,
        "cat >\"$SD_DIR/supervisor.sh\"",
        &terminator,
    )
    .ok_or_else(|| "generated launch is missing its supervisor script".to_owned())?;
    Ok((payload, supervisor))
}

/// Extracts one quoted here-document body from a generated launch script.
fn extract_launch_heredoc(script: &str, marker_prefix: &str, terminator: &str) -> Option<String> {
    let marker = format!("{marker_prefix} <<'{terminator}'\n");
    let body = script.split_once(&marker)?.1;
    let end = format!("\n{terminator}\n");
    let body = body.split_once(&end)?.0;
    Some(format!("{body}\n"))
}

/// Derives the submission identity retained by the compatibility gang API.
///
/// The scheduled API receives this identity from the token authority. The
/// older direct API has only `gang_id`, so keep one deterministic identity per
/// gang instead of minting a new random id for every rank. The gang id is the
/// direct API's submission boundary: a changed plan reuses the same rank ids
/// and is reported as an idempotency conflict during reconciliation.
fn legacy_gang_submission_id(gang_id: &str, _plan: &crate::gang::GangPlan) -> String {
    crate::token::stable_submission_id("legacy-gang", "gang", gang_id, "legacy-gang-v1")
}

/// Returns the stable job identity for one rank of a gang submission.
fn deterministic_rank_id(submission_id: &str, rank: u32, created_at_ms: u64) -> JobId {
    crate::token::stable_job_id(submission_id, &format!("gang-rank:{rank}"), created_at_ms)
}

/// Supplies a stable ULID timestamp for the legacy gang API.
///
/// That API has no persisted authority record. A deterministic value keeps a
/// retry on the same submission pointed at the same rank ids instead of
/// creating a new identity from the wall clock.
fn legacy_submission_timestamp(submission_id: &str) -> u64 {
    let mut timestamp = 0_u64;
    for byte in submission_id.as_bytes().iter().take(6) {
        timestamp = ((timestamp << 8) | u64::from(*byte)) & crate::token::MAX_ULID_TIMESTAMP_MS;
    }
    timestamp.max(1)
}

/// Checks a persisted gang identity before it reaches any target-side path or
/// shell environment.
fn validate_gang_submission_id(submission_id: &str) -> Result<(), String> {
    if submission_id.is_empty() {
        return Err("submission identity is empty".to_owned());
    }
    if submission_id.len() > crate::token::MAX_AUTHORITY_COMPONENT_BYTES {
        return Err(format!(
            "submission identity is {} bytes, above the {}-byte limit",
            submission_id.len(),
            crate::token::MAX_AUTHORITY_COMPONENT_BYTES
        ));
    }
    if submission_id == "." || submission_id == ".." {
        return Err("submission identity cannot be a path dot component".to_owned());
    }
    if !submission_id
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(
            "submission identity must contain only ASCII letters, digits, '-' or '_'".to_owned(),
        );
    }
    Ok(())
}

/// Checks the gang label before it is copied into metadata, environment and
/// template substitutions. It is not a path component, so Unicode and
/// punctuation remain valid; only control records and unbounded input are
/// refused.
fn validate_gang_id(gang_id: &str) -> Result<(), String> {
    if gang_id.is_empty() {
        return Err("gang id is empty".to_owned());
    }
    if gang_id.len() > crate::token::MAX_OWNER_BYTES {
        return Err(format!(
            "gang id is {} bytes, above the {}-byte limit",
            gang_id.len(),
            crate::token::MAX_OWNER_BYTES
        ));
    }
    if gang_id.chars().any(char::is_control) {
        return Err("gang id contains control characters".to_owned());
    }
    Ok(())
}

fn gang_invalid(submission_id: &str, reason: impl Into<String>) -> JobClientError {
    JobClientError::GangLaunchInvalid {
        submission_id: submission_id.to_owned(),
        reason: reason.into(),
    }
}

fn validate_gang_launch_request(input: &GangLaunchRequest<'_>) -> Result<(), JobClientError> {
    validate_gang_submission_id(input.submission_id)
        .map_err(|reason| gang_invalid(input.submission_id, reason))?;
    validate_gang_id(input.gang_id).map_err(|reason| gang_invalid(input.submission_id, reason))?;
    if input.created_at_ms == 0 || input.created_at_ms > crate::token::MAX_ULID_TIMESTAMP_MS {
        return Err(gang_invalid(
            input.submission_id,
            format!(
                "submission creation time {} is outside the valid ULID timestamp range",
                input.created_at_ms
            ),
        ));
    }
    validate_gang_launch_inputs(
        input.hosts,
        input.plan,
        input.admission,
        input.submission_id,
    )?;
    validate_gang_options(input)
}

fn validate_gang_options(input: &GangLaunchRequest<'_>) -> Result<(), JobClientError> {
    let zero_slot = input
        .admission
        .assignments
        .iter()
        .filter(|assignment| assignment.slots == 0);
    if input.options.max_tenants == Some(0) && zero_slot.clone().next().is_some() {
        return Err(gang_invalid(
            input.submission_id,
            "max_tenants = 0 cannot admit a zero-slot rank",
        ));
    }
    let Some(cap) = input.options.max_tenants else {
        return Ok(());
    };
    let mut tenant_counts: HashMap<&str, usize> = HashMap::new();
    for assignment in zero_slot {
        let count = tenant_counts.entry(assignment.host.as_str()).or_default();
        *count = count.saturating_add(1);
        if *count > cap {
            return Err(gang_invalid(
                input.submission_id,
                format!(
                    "host {:?} has {} zero-slot ranks, above max_tenants {}",
                    assignment.host, count, cap
                ),
            ));
        }
    }
    Ok(())
}

fn prepare_gang_rank(
    input: &GangLaunchRequest<'_>,
    assignment: &crate::gang::Assignment,
    host: &Host,
    requirement: &crate::gang::RankRequirement,
    hostfile: &str,
) -> Result<SubmitRequest, JobClientError> {
    let rank_id = deterministic_rank_id(input.submission_id, assignment.rank, input.created_at_ms);
    let mut vars =
        input
            .admission
            .rendezvous(input.gang_id, assignment.rank, input.plan.worker_port_base);
    vars.insert("host".to_owned(), host.name.clone());
    vars.insert("job_id".to_owned(), rank_id.to_string());

    let rendered =
        crate::manifest::render_job(&requirement.job, &input.plan.name, vars).map_err(|error| {
            gang_invalid(
                input.submission_id,
                format!("rank {} cannot be rendered: {error}", assignment.rank),
            )
        })?;
    let mut env = rendered.env;
    input.effective_environment.apply_to(&mut env);
    for (key, value) in input.admission.environment(
        input.gang_id,
        assignment.rank,
        input.plan.worker_port_base,
        (assignment.rank == 0).then_some(hostfile),
    ) {
        env.insert(key, value);
    }

    Ok(SubmitRequest {
        command: rendered.command,
        cwd: rendered.cwd,
        env,
        tag: rendered
            .tag
            .or_else(|| Some(format!("{}-r{}", input.plan.name, assignment.rank))),
        manifest_id: Some(input.plan.name.clone()),
        run_id: input.options.run_id.clone(),
        gang_id: Some(input.gang_id.to_owned()),
        rank: Some(assignment.rank),
        axes: std::collections::BTreeMap::from([
            ("rank".to_owned(), assignment.rank.to_string()),
            ("role".to_owned(), requirement.role.to_string()),
            // The admitted size may be below the plan's requested worker
            // count when quorum admission is elastic. Persist that placement
            // truth with every rank so a later watch cannot mistake a partial
            // observation for a complete smaller gang.
            (
                "world_size".to_owned(),
                input.admission.world_size.to_string(),
            ),
        ]),
        workflow: None,
        workflow_stage: None,
        workflow_external_work: false,
        slots: assignment.slots,
        log_cap_bytes: input.options.log_cap_bytes,
        allow_degraded: input.options.allow_degraded,
        max_tenants: input.options.max_tenants,
        id: Some(rank_id),
    })
}

/// Validates the complete in-memory gang plan and admission before publishing
/// a hostfile or claiming any rank lease.
fn validate_gang_launch_inputs(
    hosts: &[Host],
    plan: &crate::gang::GangPlan,
    admission: &crate::gang::Admission,
    submission_id: &str,
) -> Result<(), JobClientError> {
    validate_gang_hosts(hosts, submission_id)?;
    let worker_count = validate_gang_plan(plan, submission_id)?;
    let assignment_count =
        validate_gang_admission_shape(plan, admission, worker_count, submission_id)?;
    validate_gang_assignments(hosts, plan, admission, assignment_count, submission_id)
}

fn validate_gang_hosts(hosts: &[Host], submission_id: &str) -> Result<(), JobClientError> {
    if hosts.is_empty() {
        return Err(gang_invalid(submission_id, "host set is empty"));
    }
    let mut host_names = std::collections::BTreeSet::new();
    for host in hosts {
        if host.name.trim().is_empty()
            || host
                .name
                .chars()
                .any(|character| character.is_control() || character.is_whitespace())
        {
            return Err(gang_invalid(
                submission_id,
                format!(
                    "host name {:?} is empty or contains whitespace or control characters",
                    host.name
                ),
            ));
        }
        if !host_names.insert(host.name.as_str()) {
            return Err(gang_invalid(
                submission_id,
                format!("host name {:?} occurs more than once", host.name),
            ));
        }
    }
    Ok(())
}

fn validate_gang_plan(
    plan: &crate::gang::GangPlan,
    submission_id: &str,
) -> Result<usize, JobClientError> {
    if plan.workers == 0 {
        return Err(gang_invalid(submission_id, "plan declares zero workers"));
    }
    if plan.min_workers > plan.workers {
        return Err(gang_invalid(
            submission_id,
            format!(
                "plan quorum {} exceeds worker count {}",
                plan.min_workers, plan.workers
            ),
        ));
    }
    if plan.name.is_empty()
        || plan.name.len() > crate::token::MAX_OWNER_BYTES
        || plan.name.chars().any(char::is_control)
    {
        return Err(gang_invalid(
            submission_id,
            "plan name is empty, oversized or contains control characters",
        ));
    }
    let worker_count = usize::try_from(plan.workers).map_err(|_| {
        gang_invalid(
            submission_id,
            format!("plan worker count {} cannot be represented", plan.workers),
        )
    })?;
    if plan.ranks.len() != worker_count {
        return Err(gang_invalid(
            submission_id,
            format!(
                "plan has {} rank requirements for {} workers",
                plan.ranks.len(),
                plan.workers
            ),
        ));
    }
    for (index, requirement) in plan.ranks.iter().enumerate() {
        let expected_rank = u32::try_from(index).unwrap_or(u32::MAX);
        if requirement.rank != expected_rank {
            return Err(gang_invalid(
                submission_id,
                format!(
                    "plan rank requirements are not the complete ordered range 0..{}",
                    plan.workers
                ),
            ));
        }
        let expected_role = if requirement.rank == 0 {
            crate::gang::Role::Coordinator
        } else {
            crate::gang::Role::Worker
        };
        if requirement.role != expected_role {
            return Err(gang_invalid(
                submission_id,
                format!(
                    "plan rank {} has role {}, expected {}",
                    requirement.rank, requirement.role, expected_role
                ),
            ));
        }
    }
    Ok(worker_count)
}

fn validate_gang_admission_shape(
    plan: &crate::gang::GangPlan,
    admission: &crate::gang::Admission,
    worker_count: usize,
    submission_id: &str,
) -> Result<usize, JobClientError> {
    let assignment_count = admission.assignments.len();
    let expected_world_size = u32::try_from(assignment_count).map_err(|_| {
        gang_invalid(
            submission_id,
            format!("admission has {assignment_count} assignments, above the protocol limit"),
        )
    })?;
    if admission.world_size != expected_world_size {
        return Err(gang_invalid(
            submission_id,
            format!(
                "admission world_size {} does not match {} assignments",
                admission.world_size, assignment_count
            ),
        ));
    }
    if assignment_count < usize::try_from(plan.min_workers).unwrap_or(usize::MAX) {
        return Err(gang_invalid(
            submission_id,
            format!(
                "admission has {} ranks, below quorum {}",
                assignment_count, plan.min_workers
            ),
        ));
    }
    if assignment_count > worker_count {
        return Err(gang_invalid(
            submission_id,
            format!(
                "admission has {} ranks, above plan worker count {}",
                assignment_count, plan.workers
            ),
        ));
    }
    if let Some(limit) = plan.max_parallel
        && assignment_count > limit
    {
        return Err(gang_invalid(
            submission_id,
            format!("admission has {assignment_count} ranks, above plan max_parallel {limit}"),
        ));
    }
    if admission.assignments.is_empty()
        || !admission
            .assignments
            .iter()
            .any(|assignment| assignment.rank == 0)
    {
        return Err(gang_invalid(
            submission_id,
            "admission has no rank 0 coordinator",
        ));
    }
    if admission.peers.len() != assignment_count {
        return Err(gang_invalid(
            submission_id,
            format!(
                "admission has {} peers for {} assignments",
                admission.peers.len(),
                assignment_count
            ),
        ));
    }
    if admission.coord_addr.trim().is_empty()
        || admission
            .coord_addr
            .chars()
            .any(|character| character.is_control() || character.is_whitespace())
    {
        return Err(gang_invalid(
            submission_id,
            "admission coordinator address is empty or unsafe",
        ));
    }
    if admission.coord_port != plan.coord_port {
        return Err(gang_invalid(
            submission_id,
            format!(
                "admission coordinator port {} differs from plan port {}",
                admission.coord_port, plan.coord_port
            ),
        ));
    }
    if admission.peers.iter().any(|peer| {
        peer.trim().is_empty()
            || peer
                .chars()
                .any(|character| character.is_control() || character.is_whitespace())
    }) {
        return Err(gang_invalid(
            submission_id,
            "admission contains an empty or unsafe peer endpoint",
        ));
    }
    Ok(assignment_count)
}

fn validate_gang_assignments(
    hosts: &[Host],
    plan: &crate::gang::GangPlan,
    admission: &crate::gang::Admission,
    assignment_count: usize,
    submission_id: &str,
) -> Result<(), JobClientError> {
    let mut ranks = std::collections::BTreeSet::new();
    let mut local_ranks: HashMap<&str, std::collections::BTreeSet<u32>> = HashMap::new();
    let mut host_slots: HashMap<&str, u32> = HashMap::new();
    let mut expected_peers = Vec::with_capacity(assignment_count);
    let mut expected_coord_addr = None;
    for (position, assignment) in admission.assignments.iter().enumerate() {
        if usize::try_from(assignment.rank).ok() != Some(position) {
            return Err(gang_invalid(
                submission_id,
                format!(
                    "admission rank {} is not contiguous: expected rank {position} in world_size {}",
                    assignment.rank, admission.world_size
                ),
            ));
        }
        if position > 0 && admission.assignments[position - 1].rank >= assignment.rank {
            return Err(gang_invalid(
                submission_id,
                "admission assignments are not in rank order",
            ));
        }
        if !ranks.insert(assignment.rank) || assignment.rank >= plan.workers {
            return Err(gang_invalid(
                submission_id,
                format!(
                    "admission rank {} is duplicated or outside the plan",
                    assignment.rank
                ),
            ));
        }
        let (host, _requirement, peer, port) =
            gang_assignment_facts(hosts, plan, assignment, submission_id)?;
        let slots = host_slots.entry(host.name.as_str()).or_default();
        let Some(total) = slots.checked_add(assignment.slots) else {
            return Err(gang_invalid(
                submission_id,
                format!("slot total for host {:?} overflowed u32", host.name),
            ));
        };
        *slots = total;
        if total > host.slots {
            return Err(gang_invalid(
                submission_id,
                format!(
                    "admission assigns {} slot(s) to host {:?}, above capacity {}",
                    total, host.name, host.slots
                ),
            ));
        }
        if !local_ranks
            .entry(host.name.as_str())
            .or_default()
            .insert(assignment.local_rank)
        {
            return Err(gang_invalid(
                submission_id,
                format!(
                    "host {:?} has duplicate local rank {}",
                    host.name, assignment.local_rank
                ),
            ));
        }
        if assignment.rank == 0 {
            expected_coord_addr = Some(peer.clone());
        }
        expected_peers.push(gang_endpoint(&peer, port));
    }
    for (host_name, ranks) in local_ranks {
        for (expected, actual) in ranks.iter().enumerate() {
            let Some(expected) = u32::try_from(expected).ok() else {
                return Err(gang_invalid(
                    submission_id,
                    format!("host {host_name:?} has too many local ranks"),
                ));
            };
            if *actual != expected {
                return Err(gang_invalid(
                    submission_id,
                    format!("host {host_name:?} has non-contiguous local ranks"),
                ));
            }
        }
    }
    if admission.coord_addr != expected_coord_addr.unwrap_or_default() {
        return Err(gang_invalid(
            submission_id,
            "admission coordinator address does not match rank 0's host",
        ));
    }
    if admission.peers != expected_peers {
        return Err(gang_invalid(
            submission_id,
            "admission peer endpoints do not match its assignments",
        ));
    }
    Ok(())
}

fn gang_assignment_facts<'a>(
    hosts: &'a [Host],
    plan: &'a crate::gang::GangPlan,
    assignment: &crate::gang::Assignment,
    submission_id: &str,
) -> Result<(&'a Host, &'a crate::gang::RankRequirement, String, u32), JobClientError> {
    let Some(host) = hosts.iter().find(|host| host.name == assignment.host) else {
        return Err(gang_invalid(
            submission_id,
            format!(
                "rank {} names unknown host {:?}",
                assignment.rank, assignment.host
            ),
        ));
    };
    let Some(requirement) = plan
        .ranks
        .get(usize::try_from(assignment.rank).unwrap_or(usize::MAX))
    else {
        return Err(gang_invalid(
            submission_id,
            format!("rank {} has no plan requirement", assignment.rank),
        ));
    };
    if assignment.slots != requirement.slots {
        return Err(gang_invalid(
            submission_id,
            format!(
                "rank {} requests {} slot(s), but its plan requires {}",
                assignment.rank, assignment.slots, requirement.slots
            ),
        ));
    }
    if assignment.slots > host.slots {
        return Err(gang_invalid(
            submission_id,
            format!(
                "rank {} requests {} slot(s) on host {:?} with capacity {}",
                assignment.rank, assignment.slots, host.name, host.slots
            ),
        ));
    }
    let Some(peer) = crate::gang::peer_address(host) else {
        return Err(gang_invalid(
            submission_id,
            format!("host {:?} has no target-routable peer address", host.name),
        ));
    };
    if peer.trim().is_empty()
        || peer
            .chars()
            .any(|character| character.is_control() || character.is_whitespace())
    {
        return Err(gang_invalid(
            submission_id,
            format!("host {:?} has an unsafe peer address", host.name),
        ));
    }
    let Some(port) = plan
        .worker_port_base
        .map_or(Some(u32::from(plan.coord_port)), |base| {
            u32::from(base).checked_add(assignment.local_rank)
        })
    else {
        return Err(gang_invalid(
            submission_id,
            format!(
                "rank {} on host {:?} has a worker port outside u32",
                assignment.rank, host.name
            ),
        ));
    };
    if port > u32::from(u16::MAX) {
        return Err(gang_invalid(
            submission_id,
            format!(
                "rank {} on host {:?} has a worker port {} outside 0..65535",
                assignment.rank, host.name, port
            ),
        ));
    }
    Ok((host, requirement, peer, port))
}

/// Formats the peer endpoint exactly as [`crate::gang::Admission`] does.
/// Keeping this local avoids making the gang module's display helper part of
/// the public API just for input revalidation.
fn gang_endpoint(address: &str, port: u32) -> String {
    let address = address
        .strip_prefix('[')
        .and_then(|value| value.strip_suffix(']'))
        .unwrap_or(address);
    if address.contains(':') {
        format!("[{address}]:{port}")
    } else {
        format!("{address}:{port}")
    }
}

/// Parses and authenticates the slot paths returned by the target claim.
///
/// The target emits paths derived from its own state root, but the response is
/// still untrusted input at this boundary. Only the exact indexed paths that
/// this request could have claimed are handed to the release script. A
/// malformed successful response remains indeterminate so a caller never
/// releases a path it did not prove to own. `None` is an insufficient-capacity
/// answer; `Some(SlotClaim::Existing)` means another caller owns this id gate.
fn parse_slot_claim(
    stdout: &str,
    state_root: &StateRoot,
    wanted: u32,
    capacity: u32,
) -> Result<Option<SlotClaim>, &'static str> {
    let mut result = None;
    let mut slots = Vec::new();
    let mut held = None;
    for line in stdout.lines() {
        let line = line.trim();
        if let Some(value) = line.strip_prefix("result=") {
            if result.replace(value).is_some() {
                return Err("duplicate result field");
            }
        } else if let Some(value) = line.strip_prefix("slot=") {
            slots.push(value.to_owned());
        } else if let Some(value) = line.strip_prefix("held=") {
            if held.replace(value).is_some() {
                return Err("duplicate held field");
            }
        } else {
            return Err("unknown slot-claim field");
        }
    }
    match result {
        Some("insufficient") if slots.is_empty() => {
            let Some(value) = held else {
                return Err("insufficient response has no held count");
            };
            let count = value
                .parse::<u32>()
                .map_err(|_| "insufficient response has an invalid held count")?;
            if count > capacity {
                return Err("insufficient response has an out-of-range held count");
            }
            Ok(None)
        }
        Some("claimed") => {
            if held.is_some() || slots.len() != usize::try_from(wanted).unwrap_or(usize::MAX) {
                return Err("claimed response has the wrong slot count");
            }
            let prefix = format!("{}/slots/", state_root.path());
            let mut seen = std::collections::BTreeSet::new();
            for slot in &slots {
                let Some(index) = slot.strip_prefix(&prefix) else {
                    return Err("claimed response contains an invalid or duplicate slot");
                };
                let Ok(parsed) = index.parse::<u32>() else {
                    return Err("claimed response contains an invalid or duplicate slot");
                };
                if parsed.to_string() != index || parsed >= capacity || !seen.insert(slot) {
                    return Err("claimed response contains an invalid or duplicate slot");
                }
            }
            Ok(Some(SlotClaim::Claimed(slots)))
        }
        Some("existing") if slots.is_empty() && held.is_none() => Ok(Some(SlotClaim::Existing)),
        Some("insufficient") => Err("insufficient response contains slot fields"),
        Some(_) => Err("unknown slot-claim result"),
        None => Err("slot-claim response has no result"),
    }
}

/// The shared parent for zero-slot tenant reservations.
fn tenant_lease_path(state_root: &StateRoot) -> String {
    format!("{}/tenants", state_root.path())
}

/// A target-side bounded tenant reservation.
fn tenant_claim_script(state_root: &StateRoot, id: &JobId, cap: usize) -> String {
    let mut s = String::new();
    let root = tenant_lease_path(state_root);
    let _ = writeln!(s, "set -u");
    let _ = writeln!(s, "umask 077");
    let _ = writeln!(s, "SD_TROOT={}", crate::render::sh_quote(&root));
    let _ = writeln!(s, "SD_JOB={}", crate::render::sh_quote(id.as_str()));
    let _ = writeln!(s, "SD_CAP={cap}");
    let _ = writeln!(s, "SD_LOCK=\"$SD_TROOT/.lock\"");
    let _ = writeln!(s, "SD_LEASE=\"$SD_TROOT/$SD_JOB\"");
    let _ = writeln!(
        s,
        "sd_indeterminate() {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(s, "[ -L \"$SD_TROOT\" ] && sd_indeterminate || :");
    let _ = writeln!(
        s,
        "[ -e \"$SD_TROOT\" ] && [ ! -d \"$SD_TROOT\" ] && sd_indeterminate || :"
    );
    let _ = writeln!(s, "mkdir -p \"$SD_TROOT\" 2>/dev/null || sd_indeterminate");
    let _ = writeln!(s, "chmod 700 \"$SD_TROOT\" 2>/dev/null || sd_indeterminate");
    let _ = writeln!(s, "[ -L \"$SD_LEASE\" ] && sd_indeterminate || :");
    // The lock is intentionally never stolen. A stale lock needs target-side
    // reconciliation; treating its age as proof of death would let two
    // submitters exceed the cap.
    let _ = writeln!(s, "SD_TRIES=0");
    let _ = writeln!(s, "while ! mkdir \"$SD_LOCK\" 2>/dev/null; do");
    let _ = writeln!(s, "  SD_TRIES=$((SD_TRIES + 1))");
    let _ = writeln!(s, "  [ \"$SD_TRIES\" -lt 6 ] || sd_indeterminate");
    let _ = writeln!(s, "  sleep 1");
    let _ = writeln!(s, "done");
    let _ = writeln!(s, "chmod 700 \"$SD_LOCK\" 2>/dev/null || sd_indeterminate");
    let _ = writeln!(s, "trap 'rmdir \"$SD_LOCK\" 2>/dev/null || :' 0 1 2 3 15");
    // Re-submitting an already admitted id is idempotent and does not consume a
    // second tenant slot.
    let _ = writeln!(
        s,
        "if [ -d \"$SD_LEASE\" ] && [ ! -L \"$SD_LEASE\" ]; then chmod 700 \"$SD_LEASE\" 2>/dev/null || sd_indeterminate; command -v sync >/dev/null 2>&1 && sync 2>/dev/null || sd_indeterminate; printf 'result=claimed\\nrunning=existing\\n'; exit 0; fi"
    );
    let _ = writeln!(s, "SD_RUNNING=0");
    let _ = writeln!(s, "for SD_C in \"$SD_TROOT/\"*; do");
    let _ = writeln!(
        s,
        "  [ -e \"$SD_C\" ] || {{ [ -L \"$SD_C\" ] && sd_indeterminate; continue; }}"
    );
    let _ = writeln!(s, "  [ \"$SD_C\" = \"$SD_LOCK\" ] && continue");
    let _ = writeln!(
        s,
        "  [ -L \"$SD_C\" ] && sd_indeterminate; [ -d \"$SD_C\" ] || sd_indeterminate"
    );
    let _ = writeln!(s, "  SD_RUNNING=$((SD_RUNNING + 1))");
    let _ = writeln!(s, "done");
    let _ = writeln!(s, "if [ \"$SD_RUNNING\" -ge \"$SD_CAP\" ]; then");
    let _ = writeln!(s, "  printf 'result=full\\nrunning=%s\\n' \"$SD_RUNNING\"");
    let _ = writeln!(s, "  exit 0");
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "mkdir \"$SD_LEASE\" 2>/dev/null || sd_indeterminate");
    let _ = writeln!(s, "chmod 700 \"$SD_LEASE\" 2>/dev/null || sd_indeterminate");
    // A reservation is an admission fact. Require the target's durable flush
    // primitive before returning success; an absent or failed sync leaves the
    // reservation in place and reports indeterminate rather than over-admitting
    // after a crash.
    let _ = writeln!(
        s,
        "command -v sync >/dev/null 2>&1 && sync 2>/dev/null || sd_indeterminate"
    );
    let _ = writeln!(
        s,
        "printf 'result=claimed\\nrunning=%s\\n' \"$((SD_RUNNING + 1))\""
    );
    s
}

/// Parses the bounded target-side tenant answer.
fn parse_tenant_claim(
    stdout: &str,
    lease: &str,
    host: &Host,
    cap: usize,
) -> Result<TenantClaim, JobClientError> {
    let mut result: Option<&str> = None;
    let mut running: Option<&str> = None;
    for line in stdout.lines() {
        let Some((key, value)) = line.trim().split_once('=') else {
            return Err(JobClientError::TenantLeaseIndeterminate {
                host: host.name.clone(),
                cap,
            });
        };
        match key {
            "result" if result.is_none() => result = Some(value),
            "running" if running.is_none() => running = Some(value),
            _ => {
                return Err(JobClientError::TenantLeaseIndeterminate {
                    host: host.name.clone(),
                    cap,
                });
            }
        }
    }
    match result {
        Some("claimed") => {
            let Some(running) = running else {
                return Err(JobClientError::TenantLeaseIndeterminate {
                    host: host.name.clone(),
                    cap,
                });
            };
            // `existing` is the idempotent replay marker. A fresh claim must
            // carry a bounded decimal count so a malformed response cannot be
            // accepted as admission proof.
            if running == "existing" {
                return Ok(TenantClaim::Claimed {
                    lease: lease.to_owned(),
                });
            }
            let Ok(running) = running.parse::<usize>() else {
                return Err(JobClientError::TenantLeaseIndeterminate {
                    host: host.name.clone(),
                    cap,
                });
            };
            if running == 0 || running > cap {
                return Err(JobClientError::TenantLeaseIndeterminate {
                    host: host.name.clone(),
                    cap,
                });
            }
            Ok(TenantClaim::Claimed {
                lease: lease.to_owned(),
            })
        }
        Some("full") => {
            let Some(value) = running else {
                return Err(JobClientError::TenantLeaseIndeterminate {
                    host: host.name.clone(),
                    cap,
                });
            };
            let Ok(running) = value.parse::<usize>() else {
                return Err(JobClientError::TenantLeaseIndeterminate {
                    host: host.name.clone(),
                    cap,
                });
            };
            if running < cap {
                return Err(JobClientError::TenantLeaseIndeterminate {
                    host: host.name.clone(),
                    cap,
                });
            }
            Ok(TenantClaim::Full { running })
        }
        _ => Err(JobClientError::TenantLeaseIndeterminate {
            host: host.name.clone(),
            cap,
        }),
    }
}

/// Whether an error proves that a launch command was never started remotely.
///
/// Deliberately not [`TransportError::PostSpawnFailed`] nor
/// [`TransportError::TimedOut`]: both mean the command may be running, so the
/// caller takes its indeterminate path and retains leases until reconciled.
fn launch_not_started(error: &JobClientError) -> bool {
    matches!(
        error,
        JobClientError::Launch(_)
            | JobClientError::Transport(
                TransportError::Unreachable { .. }
                    | TransportError::AuthFailed { .. }
                    | TransportError::ChannelOpenFailed { .. }
                    | TransportError::ExecFailed { .. }
            )
    )
}

/// Converts a failed authority probe into the explicit outage result used by
/// token callers. The locator is still useful context when the probe itself
/// never produced a host identity.
fn authority_operation_error(error: JobClientError, locator: &str) -> JobClientError {
    match error {
        JobClientError::Transport(error) => JobClientError::TokenAuthorityUnavailable {
            host: locator.to_owned(),
            message: error.to_string(),
        },
        other => other,
    }
}

/// Requires the fresh probe field used by target-side durable publication.
/// Missing means an older probe answer and is refused just like an explicit
/// `has_python3=no`: a caller must re-probe after provisioning instead of
/// silently falling back to global `sync`.
fn require_durable_authority_capability(
    host: &Host,
    context: &HostContext,
) -> Result<(), JobClientError> {
    if context.capabilities.tools.get("python3") == Some(&true) {
        return Ok(());
    }
    Err(JobClientError::TokenAuthorityUnavailable {
        host: host.name.clone(),
        message: "target capability probe did not report has_python3=yes; refusing durable authority mutation".to_owned(),
    })
}

/// Validates a digest-only token identity supplied by a coordinated run.
///
/// Persisted run records intentionally retain the identity rather than the
/// caller's raw token. The namespace must still match the configured authority
/// before any target path is derived.
fn validate_authority_token_identity(
    authority: &TokenAuthority,
    identity: &TokenIdentity,
) -> Result<(), JobClientError> {
    authority.validate()?;
    identity.validate()?;
    if identity.namespace != authority.namespace {
        return Err(JobClientError::SubmissionRecordProtocol {
            host: authority.locator.clone(),
            message: "token identity belongs to a different authority namespace".to_owned(),
        });
    }
    Ok(())
}

/// Validates the inputs accepted by the compatibility token protocol.
///
/// The authority protocol below frames owner metadata. The legacy helper has a
/// directory-name wire format, so it must reject values that that old format
/// cannot represent safely rather than quietly retaining its path semantics.
fn validate_legacy_token_inputs(digest: &str, owner: &str) -> Result<(), JobClientError> {
    validate_legacy_digest(digest)?;
    validate_legacy_owner(owner)
}

fn validate_legacy_owner(owner: &str) -> Result<(), JobClientError> {
    if owner.is_empty()
        || owner.len() > crate::token::MAX_OWNER_BYTES
        || owner == "."
        || owner == ".."
        || !owner
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(JobClientError::Authority(
            crate::token::AuthorityError::InvalidOwner {
                reason: "legacy token owner is not a single ASCII path component",
            },
        ));
    }
    Ok(())
}

/// Validates the digest/path component accepted by the compatibility helper.
fn validate_legacy_digest(digest: &str) -> Result<(), JobClientError> {
    if digest.is_empty()
        || digest.len() > crate::token::MAX_AUTHORITY_COMPONENT_BYTES
        || digest == "."
        || digest == ".."
        || !digest
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(JobClientError::Authority(
            crate::token::AuthorityError::InvalidDigest {
                digest: digest.to_owned(),
            },
        ));
    }
    Ok(())
}

/// Parses the compatibility token response without trusting its owner field.
///
/// The stable authority protocol below has its own complete parser. Legacy
/// responses still reach scheduling callers, so a target supplied owner must
/// satisfy the old path-component grammar before it is returned to any face.
fn parse_legacy_token_claim(
    stdout: &str,
    host: &Host,
) -> Result<crate::token::TokenClaim, JobClientError> {
    use crate::token::TokenClaim;

    let mut result = None;
    let mut owner = None;
    for line in stdout.lines() {
        let Some((key, value)) = line.trim().split_once('=') else {
            return Err(JobClientError::TokenProtocol {
                host: host.name.clone(),
                message: "legacy token response has a malformed line".to_owned(),
            });
        };
        match key {
            "result" if result.is_none() => result = Some(value),
            "owner" if owner.is_none() => owner = Some(value),
            _ => {
                return Err(JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: "legacy token response has a duplicate or unknown field".to_owned(),
                });
            }
        }
    }
    let Some(result) = result else {
        return Ok(TokenClaim::Pending);
    };
    match result {
        "won" if owner.is_none() => Ok(TokenClaim::Won),
        "lost" => {
            let Some(owner) = owner else {
                return Err(JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: "legacy lost response has no owner".to_owned(),
                });
            };
            validate_legacy_owner(owner)?;
            Ok(TokenClaim::Lost {
                owner: owner.to_owned(),
            })
        }
        "pending" | "absent" if owner.is_none() => Ok(TokenClaim::Pending),
        _ => Err(JobClientError::TokenProtocol {
            host: host.name.clone(),
            message: "legacy token response has an invalid result or owner".to_owned(),
        }),
    }
}

/// Frames one submission record for target-side persistence.
fn submission_record_stdin_payload(bytes: &[u8]) -> Vec<u8> {
    let mut payload = format!("SPACDECK_SUBMISSION_V1 {}\n", bytes.len()).into_bytes();
    payload.extend_from_slice(bytes);
    payload.extend_from_slice(format!("SPACDECK_SUBMISSION_END {}\n", bytes.len()).as_bytes());
    payload
}

/// Common target checks for the immutable authority owner file.
fn submission_record_owner_checks(
    s: &mut String,
    state_root: &StateRoot,
    identity: &TokenIdentity,
    owner: &TokenOwner,
) {
    let token_dir = state_root.token_dir(&identity.digest);
    let owner_file = format!("{token_dir}/owner");
    let _ = writeln!(s, "SD_T={}", crate::render::sh_quote(&token_dir));
    let _ = writeln!(s, "SD_OWNER_FILE={}", crate::render::sh_quote(&owner_file));
    let _ = writeln!(
        s,
        "SD_EXPECTED_OWNER={}",
        crate::render::sh_quote(&format!("owner={}", owner.owner))
    );
    let _ = writeln!(
        s,
        "SD_EXPECTED_PROTOCOL={}",
        crate::render::sh_quote(&format!("protocol={}", identity.protocol))
    );
    let _ = writeln!(
        s,
        "SD_EXPECTED_DIGEST_VERSION={}",
        crate::render::sh_quote(&format!("digest_version={}", identity.digest_version))
    );
    let _ = writeln!(
        s,
        "SD_EXPECTED_NAMESPACE={}",
        crate::render::sh_quote(&format!("namespace={}", identity.namespace))
    );
    let _ = writeln!(
        s,
        "SD_EXPECTED_DIGEST={}",
        crate::render::sh_quote(&format!("digest={}", identity.digest))
    );
    let _ = writeln!(
        s,
        "SD_EXPECTED_DURABILITY={}",
        crate::render::sh_quote(&format!("durability={AUTHORITY_DURABILITY_MARKER}"))
    );
    let _ = writeln!(
        s,
        "sd_unavailable() {{ printf 'result=unavailable\\nreason=%s\\n' \"$1\"; exit 0; }}"
    );
    let _ = writeln!(s, "[ -L \"$SD_T\" ] && sd_unavailable token_symlink || :");
    let _ = writeln!(s, "[ -d \"$SD_T\" ] || sd_unavailable claim_not_published");
    let _ = writeln!(
        s,
        "[ -L \"$SD_OWNER_FILE\" ] && sd_unavailable owner_symlink || :"
    );
    let _ = writeln!(
        s,
        "[ -f \"$SD_OWNER_FILE\" ] || sd_unavailable owner_not_published"
    );
    let _ = writeln!(
        s,
        "SD_OWNER_LINES=$(wc -l <\"$SD_OWNER_FILE\" 2>/dev/null | tr -d '[:space:]') || sd_unavailable owner_read"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_OWNER_LINES\" = 8 ] || sd_unavailable owner_incomplete"
    );
    let _ = writeln!(s, "exec 3<\"$SD_OWNER_FILE\"");
    let _ = writeln!(s, "IFS= read -r SD_OP <&3 || sd_unavailable owner_read");
    let _ = writeln!(s, "IFS= read -r SD_ODV <&3 || sd_unavailable owner_read");
    let _ = writeln!(s, "IFS= read -r SD_ONS <&3 || sd_unavailable owner_read");
    let _ = writeln!(s, "IFS= read -r SD_ODG <&3 || sd_unavailable owner_read");
    let _ = writeln!(s, "IFS= read -r SD_OO <&3 || sd_unavailable owner_read");
    let _ = writeln!(s, "IFS= read -r SD_OF <&3 || sd_unavailable owner_read");
    let _ = writeln!(s, "IFS= read -r SD_OC <&3 || sd_unavailable owner_read");
    let _ = writeln!(s, "IFS= read -r SD_ODU <&3 || sd_unavailable owner_read");
    let _ = writeln!(
        s,
        "SD_OWNER_EXTRA=''; if IFS= read -r SD_OWNER_EXTRA <&3 || [ -n \"$SD_OWNER_EXTRA\" ]; then sd_unavailable owner_extra; fi"
    );
    let _ = writeln!(s, "exec 3<&-");
    let _ = writeln!(
        s,
        "[ \"$SD_OP\" = \"$SD_EXPECTED_PROTOCOL\" ] || sd_unavailable owner_protocol"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_ODV\" = \"$SD_EXPECTED_DIGEST_VERSION\" ] || sd_unavailable owner_digest_version"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_ONS\" = \"$SD_EXPECTED_NAMESPACE\" ] || sd_unavailable owner_namespace"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_ODG\" = \"$SD_EXPECTED_DIGEST\" ] || sd_unavailable owner_digest"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_OO\" = \"$SD_EXPECTED_OWNER\" ] || sd_unavailable owner_mismatch"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_ODU\" = \"$SD_EXPECTED_DURABILITY\" ] || sd_unavailable owner_durability"
    );
}

/// Builds the target script that atomically publishes one submission record.
#[allow(
    clippy::too_many_lines,
    reason = "the target record frame and durability checks are one protocol"
)]
fn submission_record_store_script(
    state_root: &StateRoot,
    identity: &TokenIdentity,
    owner: &TokenOwner,
    expected_digest: Option<&str>,
) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "set -u");
    let _ = writeln!(s, "umask 077");
    submission_record_owner_checks(&mut s, state_root, identity, owner);
    let record_file = "$SD_T/submission.json";
    let helper = crate::render::sh_quote(AUTHORITY_DURABILITY_HELPER);
    let expected_digest = expected_digest.unwrap_or("absent");
    let _ = writeln!(
        s,
        "SD_EXPECTED_DIGEST={}",
        crate::render::sh_quote(expected_digest)
    );
    let _ = writeln!(s, "SD_FILE={record_file}");
    let _ = writeln!(s, "SD_TMP=''");
    let _ = writeln!(s, "SD_LOCK=\"$SD_T/.submission.lock\"");
    let _ = writeln!(
        s,
        "sd_fail() {{ rm -f \"$SD_TMP\" 2>/dev/null || :; printf 'result=unavailable\\nreason=%s\\n' \"$1\"; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "sd_cas_mismatch() {{ rm -f \"$SD_TMP\" 2>/dev/null || :; printf 'result=cas_mismatch\\nexpected=%s\\nactual=%s\\n' \"$SD_EXPECTED_DIGEST\" \"$1\"; exit 0; }}"
    );
    // The lock is stable across atomic replacement and is never stolen. A
    // killed target-side writer may leave it behind; callers must reconcile
    // that target rather than treating lock age as evidence that the record
    // was not published.
    let _ = writeln!(
        s,
        "trap 'rm -f \"$SD_TMP\" 2>/dev/null || :; rmdir \"$SD_LOCK\" 2>/dev/null || :' 0 1 2 3 15"
    );
    // A fresh capability probe is required. A target without Python 3 cannot
    // provide file and directory fsync evidence, so it must refuse before the
    // temporary record is created.
    let _ = writeln!(
        s,
        "command -v python3 >/dev/null 2>&1 || sd_fail unsupported_flush"
    );
    let _ = writeln!(
        s,
        "SD_ANCHOR=$(python3 -c {helper} probe \"$SD_T\" 2>/dev/null) || sd_fail flush_probe"
    );
    let _ = writeln!(s, "IFS= read -r SD_HEADER || sd_fail frame_header");
    let _ = writeln!(
        s,
        "case \"$SD_HEADER\" in 'SPACDECK_SUBMISSION_V1 '*) ;; *) sd_fail frame_header ;; esac"
    );
    let _ = writeln!(s, "SD_LEN=${{SD_HEADER#SPACDECK_SUBMISSION_V1 }}");
    let _ = writeln!(
        s,
        "case \"$SD_LEN\" in ''|*[!0-9]*) sd_fail frame_length ;; esac"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_LEN\" -le {} ] 2>/dev/null || sd_fail frame_length",
        crate::token::MAX_SUBMISSION_RECORD_BYTES
    );
    let _ = writeln!(s, "SD_TMP=\"$SD_T/.submission.json.tmp.$$\"");
    let _ = writeln!(
        s,
        "(set -C; : >\"$SD_TMP\") 2>/dev/null || sd_fail temp_exists"
    );
    let _ = writeln!(
        s,
        "dd bs=1 count=\"$SD_LEN\" 2>/dev/null >\"$SD_TMP\" || sd_fail frame_body"
    );
    let _ = writeln!(s, "SD_GOT=$(wc -c <\"$SD_TMP\" | tr -d '[:space:]')");
    let _ = writeln!(s, "[ \"$SD_GOT\" = \"$SD_LEN\" ] || sd_fail frame_short");
    let _ = writeln!(s, "IFS= read -r SD_END || sd_fail frame_end");
    let _ = writeln!(
        s,
        "[ \"$SD_END\" = \"SPACDECK_SUBMISSION_END $SD_LEN\" ] || sd_fail frame_end"
    );
    let _ = writeln!(s, "SD_EXTRA=''");
    let _ = writeln!(
        s,
        "if IFS= read -r SD_EXTRA || [ -n \"$SD_EXTRA\" ]; then sd_fail frame_extra; fi"
    );
    let _ = writeln!(s, "SD_TRIES=0");
    let _ = writeln!(s, "while ! mkdir \"$SD_LOCK\" 2>/dev/null; do");
    let _ = writeln!(s, "  SD_TRIES=$((SD_TRIES + 1))");
    let _ = writeln!(s, "  [ \"$SD_TRIES\" -lt 6 ] || sd_fail lock_timeout");
    let _ = writeln!(s, "  sleep 1");
    let _ = writeln!(s, "done");
    let _ = writeln!(s, "chmod 700 \"$SD_LOCK\" 2>/dev/null || sd_fail lock_mode");
    let _ = writeln!(s, "chmod 600 \"$SD_TMP\" 2>/dev/null || sd_fail temp_mode");
    let _ = writeln!(s, "[ -L \"$SD_FILE\" ] && sd_fail record_symlink || :");
    let _ = writeln!(
        s,
        "[ -e \"$SD_FILE\" ] && [ ! -f \"$SD_FILE\" ] && sd_fail record_type || :"
    );
    let _ = writeln!(s, "if [ -e \"$SD_FILE\" ]; then");
    let _ = writeln!(
        s,
        "  SD_CURRENT_SIZE=$(wc -c <\"$SD_FILE\" 2>/dev/null | tr -d '[:space:]') || sd_fail current_size"
    );
    let _ = writeln!(
        s,
        "  case \"$SD_CURRENT_SIZE\" in ''|*[!0-9]*) sd_fail current_size ;; esac"
    );
    let _ = writeln!(
        s,
        "  [ \"$SD_CURRENT_SIZE\" -le {} ] 2>/dev/null || sd_fail current_size",
        crate::token::MAX_SUBMISSION_RECORD_BYTES
    );
    let _ = writeln!(s, "fi");
    let _ = writeln!(s, "if [ \"$SD_EXPECTED_DIGEST\" = absent ]; then");
    let _ = writeln!(s, "  [ -e \"$SD_FILE\" ] || :");
    let _ = writeln!(s, "  if [ -e \"$SD_FILE\" ]; then");
    let _ = writeln!(
        s,
        "    SD_CURRENT=$(python3 -c {helper} digest \"$SD_FILE\" 2>/dev/null) || sd_fail current_digest"
    );
    let _ = writeln!(s, "    sd_cas_mismatch \"$SD_CURRENT\"");
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "else");
    let _ = writeln!(
        s,
        "  if [ ! -e \"$SD_FILE\" ]; then sd_cas_mismatch absent; fi"
    );
    let _ = writeln!(
        s,
        "  SD_CURRENT=$(python3 -c {helper} digest \"$SD_FILE\" 2>/dev/null) || sd_fail current_digest"
    );
    let _ = writeln!(
        s,
        "  case \"$SD_CURRENT\" in ''|*[!0-9a-f]*) sd_fail current_digest ;; esac"
    );
    let _ = writeln!(
        s,
        "  [ \"${{#SD_CURRENT}}\" -eq 64 ] || sd_fail current_digest"
    );
    let _ = writeln!(
        s,
        "  [ \"$SD_CURRENT\" = \"$SD_EXPECTED_DIGEST\" ] || sd_cas_mismatch \"$SD_CURRENT\""
    );
    let _ = writeln!(s, "fi");
    let _ = writeln!(
        s,
        "python3 -c {helper} publish \"$SD_TMP\" \"$SD_FILE\" \"$SD_ANCHOR\" >/dev/null 2>&1 || sd_fail record_durability"
    );
    let _ = writeln!(s, "SD_TMP=''");
    let _ = writeln!(s, "printf 'result=stored\\n'");
    s
}

/// Builds the target script that reads one submission record.
fn submission_record_read_script(
    state_root: &StateRoot,
    identity: &TokenIdentity,
    owner: &TokenOwner,
) -> String {
    let mut s = String::new();
    let _ = writeln!(s, "set -u");
    let _ = writeln!(s, "umask 077");
    let token_dir = state_root.token_dir(&identity.digest);
    let record_file = format!("{token_dir}/submission.json");
    // Read-only absence is a valid reconciliation result. Once the claim
    // directory exists, however, owner mismatch is an authority failure.
    let _ = writeln!(
        s,
        "SD_T={}; if [ ! -e \"$SD_T\" ]; then printf 'result=absent\\n'; exit 0; fi",
        crate::render::sh_quote(&token_dir)
    );
    submission_record_owner_checks(&mut s, state_root, identity, owner);
    let _ = writeln!(s, "SD_FILE={}", crate::render::sh_quote(&record_file));
    let _ = writeln!(
        s,
        "[ -L \"$SD_FILE\" ] && sd_unavailable record_symlink || :"
    );
    let _ = writeln!(
        s,
        "[ -e \"$SD_FILE\" ] || {{ printf 'result=absent\\n'; exit 0; }}"
    );
    let _ = writeln!(s, "[ -f \"$SD_FILE\" ] || sd_unavailable record_type");
    let _ = writeln!(s, "printf 'result=stored\\nrecord='");
    let _ = writeln!(s, "cat \"$SD_FILE\" || sd_unavailable record_read");
    let _ = writeln!(s, "printf '\\n'");
    s
}

fn parse_submission_record_store_response(
    stdout: &str,
    host: &Host,
    expected: &str,
) -> Result<(), JobClientError> {
    let mut fields = std::collections::BTreeMap::<&str, &str>::new();
    for line in stdout.lines() {
        let Some((key, value)) = line.split_once('=') else {
            return Err(JobClientError::SubmissionRecordProtocol {
                host: host.name.clone(),
                message: "record store response had a malformed line".to_owned(),
            });
        };
        if !matches!(key, "result" | "reason" | "expected" | "actual")
            || fields.insert(key, value).is_some()
        {
            return Err(JobClientError::SubmissionRecordProtocol {
                host: host.name.clone(),
                message: "record store response had a duplicate or unknown field".to_owned(),
            });
        }
    }
    let Some(result) = fields.get("result").copied() else {
        return Err(JobClientError::SubmissionRecordProtocol {
            host: host.name.clone(),
            message: "record store response had no result".to_owned(),
        });
    };
    match result {
        "stored" if fields.len() == 1 => Ok(()),
        "unavailable"
            if fields.len() == 2
                && fields
                    .get("reason")
                    .is_some_and(|reason| !reason.is_empty()) =>
        {
            Err(JobClientError::SubmissionRecordUnavailable {
                host: host.name.clone(),
                message: fields["reason"].to_owned(),
            })
        }
        "cas_mismatch" if fields.len() == 3 => {
            let Some(found_expected) = fields.get("expected").copied() else {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "record CAS response had no expected digest".to_owned(),
                });
            };
            let Some(actual) = fields.get("actual").copied() else {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "record CAS response had no actual digest".to_owned(),
                });
            };
            if found_expected != expected
                || actual != "absent"
                    && (actual.len() != 64 || !actual.bytes().all(|byte| byte.is_ascii_hexdigit()))
            {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "record CAS response carried an invalid digest".to_owned(),
                });
            }
            Err(JobClientError::SubmissionRecordConflict {
                host: host.name.clone(),
                expected: found_expected.to_owned(),
                actual: actual.to_owned(),
            })
        }
        _ => Err(JobClientError::SubmissionRecordProtocol {
            host: host.name.clone(),
            message: "record store response was malformed or incomplete".to_owned(),
        }),
    }
}

fn parse_submission_record_read_response(
    stdout: &str,
    host: &Host,
) -> Result<Option<SubmissionRecord>, JobClientError> {
    let mut lines = stdout.lines();
    match lines.next() {
        Some("result=absent") => {
            if lines.next().is_some() {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "absent record response carried extra fields".to_owned(),
                });
            }
            Ok(None)
        }
        Some("result=stored") => {
            let Some(record_line) = lines.next() else {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "stored record response had no record".to_owned(),
                });
            };
            let Some(encoded) = record_line.strip_prefix("record=") else {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "stored record response had a malformed record field".to_owned(),
                });
            };
            if lines.next().is_some() || encoded.is_empty() {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "stored record response had trailing or empty data".to_owned(),
                });
            }
            SubmissionRecord::decode(encoded.as_bytes())
                .map(Some)
                .map_err(|error| JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: error.to_string(),
                })
        }
        Some("result=unavailable") => {
            let Some(reason) = lines.next().and_then(|line| line.strip_prefix("reason=")) else {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "unavailable record response had no reason".to_owned(),
                });
            };
            if lines.next().is_some() || reason.is_empty() {
                return Err(JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "unavailable record response was malformed".to_owned(),
                });
            }
            Err(JobClientError::SubmissionRecordUnavailable {
                host: host.name.clone(),
                message: reason.to_owned(),
            })
        }
        _ => Err(JobClientError::SubmissionRecordProtocol {
            host: host.name.clone(),
            message: "record read response was malformed or incomplete".to_owned(),
        }),
    }
}

/// Builds the framed authority request carried on stdin.
fn authority_token_stdin_payload(identity: &TokenIdentity, owner: &TokenOwner) -> Vec<u8> {
    let fingerprint = owner.fingerprint.as_deref().unwrap_or_default();
    let created_at_ms = owner
        .created_at_ms
        .map_or(String::new(), |value| value.to_string());
    format!(
        "SPACDECK_TOKEN_V3\nprotocol={}\ndigest_version={}\nnamespace={}\ndigest={}\nowner={}\nfingerprint={}\ncreated_at_ms={}\nSPACDECK_TOKEN_END\n",
        identity.protocol,
        identity.digest_version,
        identity.namespace,
        identity.digest,
        owner.owner,
        fingerprint,
        created_at_ms,
    )
    .into_bytes()
}

/// Generates the target-side token claim or lookup script.
// The shell protocol is intentionally emitted in one place so claim and lookup
// share every validation and publication guard; splitting it would risk the
// two modes accepting different record shapes.
#[allow(
    clippy::too_many_lines,
    reason = "claim and lookup must share one target-side validation/publication protocol"
)]
fn authority_token_script(state_root: &StateRoot, identity: &TokenIdentity, claim: bool) -> String {
    let mut s = String::new();
    let helper = crate::render::sh_quote(AUTHORITY_DURABILITY_HELPER);
    let token_dir = state_root.token_dir(&identity.digest);
    let token_parent = format!("{}/tokens", state_root.path());
    let _ = writeln!(s, "set -u");
    let _ = writeln!(s, "umask 077");
    let _ = writeln!(s, "SD_TROOT={}", crate::render::sh_quote(&token_parent));
    let _ = writeln!(s, "SD_T={}", crate::render::sh_quote(&token_dir));
    let _ = writeln!(s, "SD_OWNER_FILE=\"$SD_T/owner\"");
    let _ = writeln!(s, "SD_IN_OWNER=''");
    let _ = writeln!(s, "SD_IN_FP=''");
    let _ = writeln!(s, "SD_IN_CREATED_AT=''");
    let _ = writeln!(s, "SD_TMP=''");
    let _ = writeln!(s, "SD_CLAIM={}", usize::from(claim));
    let _ = writeln!(
        s,
        "SD_PROTOCOL={}",
        crate::render::sh_quote(&identity.protocol)
    );
    let _ = writeln!(
        s,
        "SD_DIGEST_VERSION={}",
        crate::render::sh_quote(&identity.digest_version)
    );
    let _ = writeln!(
        s,
        "SD_NAMESPACE={}",
        crate::render::sh_quote(&identity.namespace)
    );
    let _ = writeln!(s, "SD_DIGEST={}", crate::render::sh_quote(&identity.digest));
    let _ = writeln!(
        s,
        "sd_base() {{ printf 'protocol=%s\\ndigest_version=%s\\nnamespace=%s\\ndigest=%s\\n' \"$SD_PROTOCOL\" \"$SD_DIGEST_VERSION\" \"$SD_NAMESPACE\" \"$SD_DIGEST\"; }}"
    );
    let _ = writeln!(
        s,
        "sd_fail() {{ sd_base; printf 'result=unavailable\\nreason=%s\\n' \"$1\"; exit 0; }}"
    );
    if claim {
        // A target that cannot run the measured file and directory fsync
        // helper must refuse a new claim before creating its token directory.
        // Existing records are still read below, where the durability marker
        // is checked. Lookup remains read-only and does not need Python.
        let _ = writeln!(
            s,
            "command -v python3 >/dev/null 2>&1 || sd_fail unsupported_flush"
        );
        let _ = writeln!(
            s,
            "SD_ANCHOR=$(python3 -c {helper} probe \"$SD_TROOT\" 2>/dev/null) || sd_fail flush_probe"
        );
    }
    let _ = writeln!(s, "sd_validate_owner() {{");
    let _ = writeln!(s, "  case \"$1\" in owner-v1.*.*) ;; *) return 1 ;; esac");
    let _ = writeln!(s, "  SD_OR=${{1#owner-v1.}}");
    let _ = writeln!(s, "  SD_OL=${{SD_OR%%.*}}");
    let _ = writeln!(s, "  SD_OP=${{SD_OR#*.}}");
    let _ = writeln!(s, "  [ \"$SD_OP\" != \"$SD_OR\" ] || return 1");
    let _ = writeln!(s, "  case \"$SD_OL\" in ''|*[!0-9]*) return 1 ;; esac");
    let _ = writeln!(s, "  [ \"$SD_OL\" -gt 0 ] 2>/dev/null || return 1");
    let _ = writeln!(
        s,
        "  [ \"$SD_OL\" -le {} ] 2>/dev/null || return 1",
        crate::token::MAX_OWNER_BYTES
    );
    let _ = writeln!(
        s,
        "  case \"$SD_OP\" in ''|*[!A-Za-z0-9_-]*) return 1 ;; esac"
    );
    let _ = writeln!(
        s,
        "  SD_OP_LEN=$(printf '%s' \"$SD_OP\" | wc -c | tr -d '[:space:]')"
    );
    let _ = writeln!(s, "  SD_REM=$((SD_OL % 3))");
    let _ = writeln!(s, "  case \"$SD_REM\" in");
    let _ = writeln!(s, "    0) SD_EXPECTED=$((SD_OL / 3 * 4)) ;;");
    let _ = writeln!(s, "    1) SD_EXPECTED=$((SD_OL / 3 * 4 + 2)) ;;");
    let _ = writeln!(s, "    2) SD_EXPECTED=$((SD_OL / 3 * 4 + 3)) ;;");
    let _ = writeln!(s, "  esac");
    let _ = writeln!(s, "  [ \"$SD_OP_LEN\" = \"$SD_EXPECTED\" ] || return 1");
    let _ = writeln!(s, "}}");
    let _ = writeln!(s, "sd_validate_fp() {{");
    let _ = writeln!(s, "  [ \"${{#1}}\" -eq 64 ] 2>/dev/null || return 1");
    let _ = writeln!(s, "  case \"$1\" in *[!A-Fa-f0-9]*|'') return 1 ;; esac");
    let _ = writeln!(s, "}}");
    let _ = writeln!(
        s,
        "sd_publish() {{ SD_TMP=\"$SD_OWNER_FILE.tmp.$$\"; (set -C; : >\"$SD_TMP\") 2>/dev/null || return 1; {{ printf 'protocol=%s\\n' \"$SD_PROTOCOL\"; printf 'digest_version=%s\\n' \"$SD_DIGEST_VERSION\"; printf 'namespace=%s\\n' \"$SD_NAMESPACE\"; printf 'digest=%s\\n' \"$SD_DIGEST\"; printf 'owner=%s\\n' \"$SD_IN_OWNER\"; printf 'fingerprint=%s\\n' \"$SD_IN_FP\"; printf 'created_at_ms=%s\\n' \"$SD_RC\"; printf 'durability=%s\\n' {marker}; }} >\"$SD_TMP\" 2>/dev/null || {{ rm -f \"$SD_TMP\"; return 1; }}; chmod 600 \"$SD_TMP\" 2>/dev/null || {{ rm -f \"$SD_TMP\"; return 1; }}; python3 -c {helper} publish \"$SD_TMP\" \"$SD_OWNER_FILE\" \"$SD_ANCHOR\" >/dev/null 2>&1 || return 1; SD_TMP=''; }}",
        marker = crate::render::sh_quote(AUTHORITY_DURABILITY_MARKER),
    );
    if claim {
        let _ = writeln!(
            s,
            "[ -L \"$SD_TROOT\" ] && sd_fail token_parent_symlink || :"
        );
        let _ = writeln!(
            s,
            "[ -e \"$SD_TROOT\" ] && [ ! -d \"$SD_TROOT\" ] && sd_fail token_parent_type || :"
        );
        let _ = writeln!(
            s,
            "mkdir -p \"$SD_TROOT\" 2>/dev/null || sd_fail token_parent_unavailable"
        );
        let _ = writeln!(
            s,
            "chmod 700 \"$SD_TROOT\" 2>/dev/null || sd_fail token_parent_mode"
        );
    } else {
        let _ = writeln!(
            s,
            "if [ ! -e \"$SD_TROOT\" ]; then sd_base; printf 'result=absent\\n'; exit 0; fi"
        );
        let _ = writeln!(
            s,
            "[ -L \"$SD_TROOT\" ] && sd_fail token_parent_symlink || :"
        );
        let _ = writeln!(s, "[ -d \"$SD_TROOT\" ] || sd_fail token_parent_type");
    }
    let _ = writeln!(s, "[ -L \"$SD_T\" ] && sd_fail token_symlink || :");

    if claim {
        let _ = writeln!(s, "IFS= read -r SD_HEADER || sd_fail request_header");
        let _ = writeln!(s, "IFS= read -r SD_P || sd_fail request_protocol");
        let _ = writeln!(s, "IFS= read -r SD_DV || sd_fail request_digest");
        let _ = writeln!(s, "IFS= read -r SD_NS || sd_fail request_namespace");
        let _ = writeln!(s, "IFS= read -r SD_DG || sd_fail request_identity");
        let _ = writeln!(s, "IFS= read -r SD_OWNER_LINE || sd_fail request_owner");
        let _ = writeln!(s, "IFS= read -r SD_FP_LINE || sd_fail request_fingerprint");
        let _ = writeln!(
            s,
            "IFS= read -r SD_CREATED_LINE || sd_fail request_created_at"
        );
        let _ = writeln!(s, "IFS= read -r SD_END || sd_fail request_end");
        let _ = writeln!(
            s,
            "[ \"$SD_HEADER\" = SPACDECK_TOKEN_V3 ] || sd_fail request_header"
        );
        let _ = writeln!(
            s,
            "[ \"$SD_P\" = protocol=$SD_PROTOCOL ] || sd_fail request_protocol"
        );
        let _ = writeln!(
            s,
            "[ \"$SD_DV\" = digest_version=$SD_DIGEST_VERSION ] || sd_fail request_digest"
        );
        let _ = writeln!(
            s,
            "[ \"$SD_NS\" = namespace=$SD_NAMESPACE ] || sd_fail request_namespace"
        );
        let _ = writeln!(
            s,
            "[ \"$SD_DG\" = digest=$SD_DIGEST ] || sd_fail request_identity"
        );
        let _ = writeln!(
            s,
            "case \"$SD_OWNER_LINE\" in owner=*) SD_IN_OWNER=${{SD_OWNER_LINE#owner=}} ;; *) sd_fail request_owner ;; esac"
        );
        let _ = writeln!(
            s,
            "case \"$SD_FP_LINE\" in fingerprint=*) SD_IN_FP=${{SD_FP_LINE#fingerprint=}} ;; *) sd_fail request_fingerprint ;; esac"
        );
        let _ = writeln!(
            s,
            "case \"$SD_CREATED_LINE\" in created_at_ms=*) SD_IN_CREATED_AT=${{SD_CREATED_LINE#created_at_ms=}} ;; *) sd_fail request_created_at ;; esac"
        );
        let _ = writeln!(
            s,
            "case \"$SD_IN_CREATED_AT\" in '' ) ;; *[!0-9]*) sd_fail request_created_at ;; esac"
        );
        let _ = writeln!(
            s,
            "[ -z \"$SD_IN_CREATED_AT\" ] || ( [ \"$SD_IN_CREATED_AT\" -gt 0 ] 2>/dev/null && [ \"$SD_IN_CREATED_AT\" -le {} ] 2>/dev/null ) || sd_fail request_created_at",
            crate::token::MAX_ULID_TIMESTAMP_MS
        );
        let _ = writeln!(
            s,
            "[ \"$SD_END\" = SPACDECK_TOKEN_END ] || sd_fail request_end"
        );
        let _ = writeln!(
            s,
            "if IFS= read -r SD_EXTRA; then sd_fail request_extra; fi"
        );
        let _ = writeln!(
            s,
            "sd_validate_owner \"$SD_IN_OWNER\" || sd_fail owner_frame"
        );
        let _ = writeln!(s, "sd_validate_fp \"$SD_IN_FP\" || sd_fail fingerprint");
    }

    // Existing records are parsed as eight fixed lines. A duplicate or an extra
    // field therefore fails the identity checks instead of being silently
    // ignored by a first-match parser.
    let _ = writeln!(s, "if [ -e \"$SD_T\" ]; then");
    let _ = writeln!(s, "  [ -d \"$SD_T\" ] || sd_fail token_type");
    if claim {
        let _ = writeln!(s, "  chmod 700 \"$SD_T\" 2>/dev/null || sd_fail token_mode");
    }
    let _ = writeln!(
        s,
        "  [ -L \"$SD_OWNER_FILE\" ] && sd_fail owner_symlink || :"
    );
    let _ = writeln!(
        s,
        "  [ -e \"$SD_OWNER_FILE\" ] || {{ sd_base; printf 'result=pending\\n'; exit 0; }}"
    );
    let _ = writeln!(s, "  [ -f \"$SD_OWNER_FILE\" ] || sd_fail owner_type");
    if claim {
        let _ = writeln!(
            s,
            "  chmod 600 \"$SD_OWNER_FILE\" 2>/dev/null || sd_fail owner_mode"
        );
    }
    let _ = writeln!(
        s,
        "  SD_LINES=$(wc -l <\"$SD_OWNER_FILE\" 2>/dev/null | tr -d '[:space:]' || echo 0)"
    );
    let _ = writeln!(s, "  [ \"$SD_LINES\" = 8 ] || sd_fail owner_incomplete");
    let _ = writeln!(s, "  exec 3<\"$SD_OWNER_FILE\"");
    let _ = writeln!(s, "  IFS= read -r SD_RP <&3 || sd_fail owner_read");
    let _ = writeln!(s, "  IFS= read -r SD_RDV <&3 || sd_fail owner_read");
    let _ = writeln!(s, "  IFS= read -r SD_RNS <&3 || sd_fail owner_read");
    let _ = writeln!(s, "  IFS= read -r SD_RDG <&3 || sd_fail owner_read");
    let _ = writeln!(s, "  IFS= read -r SD_RO <&3 || sd_fail owner_read");
    let _ = writeln!(s, "  IFS= read -r SD_RF <&3 || sd_fail owner_read");
    let _ = writeln!(s, "  IFS= read -r SD_RC <&3 || sd_fail owner_read");
    let _ = writeln!(s, "  IFS= read -r SD_RDU <&3 || sd_fail owner_read");
    let _ = writeln!(s, "  exec 3<&-");
    let _ = writeln!(
        s,
        "  [ \"$SD_RP\" = protocol=$SD_PROTOCOL ] || sd_fail owner_protocol"
    );
    let _ = writeln!(
        s,
        "  [ \"$SD_RDV\" = digest_version=$SD_DIGEST_VERSION ] || sd_fail owner_digest"
    );
    let _ = writeln!(
        s,
        "  [ \"$SD_RNS\" = namespace=$SD_NAMESPACE ] || sd_fail owner_namespace"
    );
    let _ = writeln!(
        s,
        "  [ \"$SD_RDG\" = digest=$SD_DIGEST ] || sd_fail owner_identity"
    );
    let _ = writeln!(
        s,
        "  case \"$SD_RO\" in owner=*) SD_RO=${{SD_RO#owner=}} ;; *) sd_fail owner_owner ;; esac"
    );
    let _ = writeln!(
        s,
        "  case \"$SD_RF\" in fingerprint=*) SD_RF=${{SD_RF#fingerprint=}} ;; *) sd_fail owner_fingerprint ;; esac"
    );
    let _ = writeln!(
        s,
        "  case \"$SD_RC\" in created_at_ms=*) SD_RC=${{SD_RC#created_at_ms=}} ;; *) sd_fail owner_created_at ;; esac"
    );
    let _ = writeln!(
        s,
        "  case \"$SD_RC\" in ''|*[!0-9]*) sd_fail owner_created_at ;; esac"
    );
    let _ = writeln!(
        s,
        "  [ \"$SD_RC\" -gt 0 ] 2>/dev/null && [ \"$SD_RC\" -le {} ] 2>/dev/null || sd_fail owner_created_at",
        crate::token::MAX_ULID_TIMESTAMP_MS
    );
    let _ = writeln!(
        s,
        "  [ \"$SD_RDU\" = durability={AUTHORITY_DURABILITY_MARKER} ] || sd_fail owner_durability"
    );
    let _ = writeln!(s, "  sd_validate_owner \"$SD_RO\" || sd_fail owner_frame");
    let _ = writeln!(
        s,
        "  sd_validate_fp \"$SD_RF\" || sd_fail owner_fingerprint"
    );
    let _ = writeln!(s, "  sd_base");
    let _ = writeln!(
        s,
        "  if [ \"$SD_CLAIM\" -eq 1 ] && [ \"$SD_RO\" = \"$SD_IN_OWNER\" ] && [ \"$SD_RF\" = \"$SD_IN_FP\" ]; then"
    );
    let _ = writeln!(
        s,
        "    printf 'result=existing\\nowner=%s\\nfingerprint=%s\\ncreated_at_ms=%s\\n' \"$SD_RO\" \"$SD_RF\" \"$SD_RC\""
    );
    let _ = writeln!(s, "  elif [ \"$SD_CLAIM\" -eq 1 ]; then");
    let _ = writeln!(
        s,
        "    printf 'result=conflict\\nowner=%s\\nfingerprint=%s\\ncreated_at_ms=%s\\n' \"$SD_RO\" \"$SD_RF\" \"$SD_RC\""
    );
    let _ = writeln!(s, "  else");
    let _ = writeln!(
        s,
        "    printf 'result=existing\\nowner=%s\\nfingerprint=%s\\ncreated_at_ms=%s\\n' \"$SD_RO\" \"$SD_RF\" \"$SD_RC\""
    );
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "  exit 0");
    let _ = writeln!(s, "fi");
    if claim {
        let _ = writeln!(
            s,
            "mkdir \"$SD_T\" 2>/dev/null || {{ [ -d \"$SD_T\" ] && {{ sd_base; printf 'result=pending\\n'; exit 0; }} || sd_fail token_claim; }}"
        );
        let _ = writeln!(s, "chmod 700 \"$SD_T\" 2>/dev/null || sd_fail token_mode");
        // `%N` is a GNU extension and is absent on the BSD targets this
        // client supports. A real seconds value with zero millisecond digits
        // still preserves the true claim time and keeps the wire portable.
        let _ = writeln!(s, "SD_RC=$(date +%s 2>/dev/null)000 || sd_fail token_clock");
        let _ = writeln!(
            s,
            "case \"$SD_RC\" in ''|*[!0-9]*) sd_fail token_clock ;; esac"
        );
        let _ = writeln!(
            s,
            "[ \"$SD_RC\" -gt 0 ] 2>/dev/null && [ \"$SD_RC\" -le {} ] 2>/dev/null || sd_fail token_clock",
            crate::token::MAX_ULID_TIMESTAMP_MS
        );
        let _ = writeln!(s, "sd_publish || sd_fail owner_publish");
        let _ = writeln!(
            s,
            "sd_base; printf 'result=won\\nowner=%s\\nfingerprint=%s\\ncreated_at_ms=%s\\n' \"$SD_IN_OWNER\" \"$SD_IN_FP\" \"$SD_RC\""
        );
    } else {
        let _ = writeln!(s, "sd_base; printf 'result=absent\\n'");
    }
    s
}

fn authority_token_claim_script(state_root: &StateRoot, identity: &TokenIdentity) -> String {
    authority_token_script(state_root, identity, true)
}

fn authority_token_lookup_script(state_root: &StateRoot, identity: &TokenIdentity) -> String {
    authority_token_script(state_root, identity, false)
}

/// Parses a complete, versioned authority response.
// Keep the field grammar and result-state checks together: a parser split by
// result would make duplicate/unknown fields easy to handle inconsistently.
#[allow(
    clippy::too_many_lines,
    reason = "field grammar and result-state checks must remain one strict parser"
)]
fn parse_authority_claim(
    stdout: &str,
    identity: &TokenIdentity,
    requested: &TokenOwner,
    host: &Host,
) -> Result<AuthorityClaim, JobClientError> {
    let mut fields = std::collections::BTreeMap::<&str, &str>::new();
    for line in stdout.lines() {
        let Some((key, value)) = line.trim().split_once('=') else {
            return Err(JobClientError::TokenProtocol {
                host: host.name.clone(),
                message: "a response line has no field separator".to_owned(),
            });
        };
        if !matches!(
            key,
            "protocol"
                | "digest_version"
                | "namespace"
                | "digest"
                | "result"
                | "owner"
                | "fingerprint"
                | "created_at_ms"
                | "reason"
        ) {
            return Err(JobClientError::TokenProtocol {
                host: host.name.clone(),
                message: format!("unknown response field {key:?}"),
            });
        }
        if fields.insert(key, value).is_some() {
            return Err(JobClientError::TokenProtocol {
                host: host.name.clone(),
                message: format!("duplicate response field {key:?}"),
            });
        }
    }
    let required = |key: &'static str| {
        fields
            .get(key)
            .copied()
            .ok_or_else(|| JobClientError::TokenProtocol {
                host: host.name.clone(),
                message: format!("response is missing {key:?}"),
            })
    };
    if required("protocol")? != identity.protocol
        || required("digest_version")? != identity.digest_version
        || required("namespace")? != identity.namespace
        || required("digest")? != identity.digest
    {
        return Err(JobClientError::TokenProtocol {
            host: host.name.clone(),
            message: "response identity does not match the requested authority token".to_owned(),
        });
    }
    let result = required("result")?;
    let fields_exact = |keys: &[&str]| {
        fields.len() == keys.len() && keys.iter().all(|key| fields.contains_key(key))
    };
    match result {
        "pending" => {
            if !fields_exact(&[
                "protocol",
                "digest_version",
                "namespace",
                "digest",
                "result",
            ]) {
                return Err(JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: "pending response has an unexpected field".to_owned(),
                });
            }
            Ok(AuthorityClaim::Pending)
        }
        "absent" => {
            if !fields_exact(&[
                "protocol",
                "digest_version",
                "namespace",
                "digest",
                "result",
            ]) {
                return Err(JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: "absent response has an unexpected field".to_owned(),
                });
            }
            Ok(AuthorityClaim::Absent)
        }
        "unavailable" => {
            if !fields_exact(&[
                "protocol",
                "digest_version",
                "namespace",
                "digest",
                "result",
                "reason",
            ]) {
                return Err(JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: "unavailable response has an unexpected field".to_owned(),
                });
            }
            let reason = required("reason")?;
            if reason.is_empty() {
                return Err(JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: "unavailable response has an empty reason".to_owned(),
                });
            }
            Err(JobClientError::TokenAuthorityUnavailable {
                host: host.name.clone(),
                message: reason.to_owned(),
            })
        }
        "won" | "existing" | "conflict" => {
            if !fields_exact(&[
                "protocol",
                "digest_version",
                "namespace",
                "digest",
                "result",
                "owner",
                "fingerprint",
                "created_at_ms",
            ]) {
                return Err(JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: "owner response has an unexpected field".to_owned(),
                });
            }
            let owner = required("owner")?;
            let fingerprint = required("fingerprint")?;
            let created_at_ms = required("created_at_ms")?.parse::<u64>().map_err(|_| {
                JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: "owner response creation time is invalid".to_owned(),
                }
            })?;
            let record = TokenOwner::from_frame_at(owner, Some(fingerprint), Some(created_at_ms))
                .map_err(|error| JobClientError::TokenProtocol {
                host: host.name.clone(),
                message: error.to_string(),
            })?;
            match result {
                "won" => {
                    if record.owner != requested.owner
                        || record.fingerprint != requested.fingerprint
                    {
                        return Err(JobClientError::TokenProtocol {
                            host: host.name.clone(),
                            message: "won response owner does not match the request".to_owned(),
                        });
                    }
                    Ok(AuthorityClaim::Won(record))
                }
                "existing" => Ok(AuthorityClaim::for_existing(
                    record,
                    requested.fingerprint.as_deref().unwrap_or_default(),
                )),
                "conflict" => {
                    let classified = AuthorityClaim::for_existing(
                        record,
                        requested.fingerprint.as_deref().unwrap_or_default(),
                    );
                    if matches!(&classified, AuthorityClaim::Existing(_)) {
                        return Err(JobClientError::TokenProtocol {
                            host: host.name.clone(),
                            message: "conflict response owner matches the request".to_owned(),
                        });
                    }
                    Ok(classified)
                }
                other => Err(JobClientError::TokenProtocol {
                    host: host.name.clone(),
                    message: format!("unknown owner result {other:?}"),
                }),
            }
        }
        other => Err(JobClientError::TokenProtocol {
            host: host.name.clone(),
            message: format!("unknown result {other:?}"),
        }),
    }
}

/// The one line [`meta_read_script`] writes to stderr, alongside
/// [`META_ABSENT_EXIT`], when a job has no `meta.json`.
///
/// It used to be the whole answer, on stdout with exit 0, which is also where
/// `cat` puts the record: a damaged `meta.json` whose content was this line
/// read as "no such job". Stdout is now only ever file content, and absence
/// needs both the exit status and this line, so neither a record nor a stray
/// exit 72 from something else can stand in for it.
const META_ABSENT_MARKER: &str = "spacedeck-meta=absent";

/// The exit [`meta_read_script`] uses for a job with no `meta.json`, reached
/// only after the walk from the state root proved the path searchable. The
/// success path exits 0 straight after `cat`, so no file content selects it.
const META_ABSENT_EXIT: i32 = 72;

/// The exit [`meta_read_script`] uses for a record that is there and cannot be
/// read: the file itself, or a directory on its path that cannot be searched.
const META_UNREADABLE_EXIT: i32 = 71;

/// Every directory from `/` down to `state_root`'s `jobs` directory, in the
/// order a path lookup traverses them.
///
/// `[ -e ]` is false for anything under a directory the reader may not
/// search, so an existence test proves absence only once every directory
/// above it is known to be searchable, including those above the state root:
/// a home or scratch directory that lost its search bit hides the whole state
/// root exactly as deleting it would.
///
/// A state root that is not absolute (a configured relative `state_root`)
/// resolves against the target shell's working directory, which the client
/// does not know, so its ancestors cannot be named from `/`. Its walk starts
/// at `.` and descends through each of its own components instead: a working directory that cannot be searched hides the
/// relative root just as an unsearchable ancestor hides an absolute one.
fn state_root_walk(state_root: &StateRoot) -> Vec<String> {
    let root = state_root.path();
    let absolute = root.starts_with('/');
    let mut walk = vec![if absolute { "/" } else { "." }.to_owned()];
    let mut prefix = String::new();
    for component in root.split('/').filter(|component| !component.is_empty()) {
        if absolute || !prefix.is_empty() {
            prefix.push('/');
        }
        prefix.push_str(component);
        walk.push(prefix.clone());
    }
    walk.push(format!("{root}/jobs"));
    walk
}

/// A POSIX sh function, `sd_walk`, that walks [`state_root_walk`] and then
/// any further paths given as arguments, stopping at the first that is not a
/// searchable directory.
///
/// It returns 0 when every component is a searchable directory, 1 at a
/// component that does not exist (whose parent was searchable, so nothing
/// under it can exist either), 2 at a directory that cannot be searched and 3
/// at a component that exists and is not a directory, including a dangling
/// symlink. `SD_P` names the component it stopped at.
fn state_root_walk_function(state_root: &StateRoot) -> String {
    use crate::render::sh_quote;
    let walk = state_root_walk(state_root)
        .iter()
        .map(|path| sh_quote(path))
        .collect::<Vec<_>>()
        .join(" ");
    format!(
        "sd_walk() {{\n  \
           for SD_P in {walk} \"$@\"; do\n    \
             if [ -d \"$SD_P\" ]; then\n      \
               [ -x \"$SD_P\" ] && continue\n      \
               return 2\n    \
             fi\n    \
             if [ -e \"$SD_P\" ] || [ -L \"$SD_P\" ]; then return 3; fi\n    \
             return 1\n  \
           done\n  \
           return 0\n\
         }}\n"
    )
}

/// The deterministic-retry probe behind [`JobClient::existing_job_state`].
///
/// `[ -e ]` is false both for a path that is not there and for one under a
/// directory that cannot be searched, and only the first means the job never
/// launched: a partial gang retry reads `absent` as "launch this rank again".
/// So every directory from `/` to the `jobs` directory is walked first, as
/// [`meta_read_script`] does; a component that exists but cannot be searched,
/// or is not a directory, is indeterminate. A genuinely missing component is
/// absent, because nothing under it can exist.
fn existing_job_probe_script(state_root: &StateRoot, id: &JobId) -> String {
    use crate::render::sh_quote;
    format!(
        "{walk}\
         sd_walk && SD_W=0 || SD_W=$?\n\
         case $SD_W in\n  \
           0) ;;\n  \
           1) printf 'result=absent\\n'; exit 0 ;;\n  \
           *) printf 'result=indeterminate\\n'; exit 0 ;;\n\
         esac\n\
         SD_D={dir}; if [ -L \"$SD_D\" ]; then printf 'result=indeterminate\\n'; \
         elif [ -d \"$SD_D\" ]; then printf 'result=present\\n'; \
         elif [ -e \"$SD_D\" ]; then printf 'result=indeterminate\\n'; \
         else printf 'result=absent\\n'; fi\n",
        walk = state_root_walk_function(state_root),
        dir = sh_quote(&state_root.job_dir(id)),
    )
}

/// Reads one job's `meta.json`, or says affirmatively that there is none.
///
/// `[ -e ]` is false for a file behind a directory the reader may not search,
/// or behind a path component that is not a directory at all, exactly as for
/// a file that does not exist. So absence is reported only when the walk from
/// `/` down ([`state_root_walk`]) reaches a component that is missing, or
/// reaches the job directory itself, through searchable directories only.
///
/// A record that is there but is not a regular file — a FIFO, a symbolic
/// link — is unreadable and never opened: reading a FIFO would block.
fn meta_read_script(state_root: &StateRoot, id: &JobId) -> String {
    use crate::render::sh_quote;
    let job_dir = state_root.job_dir(id);
    format!(
        "SD_F={file}\n\
         if [ -e \"$SD_F\" ] || [ -L \"$SD_F\" ]; then\n  \
           if [ -L \"$SD_F\" ] || [ ! -f \"$SD_F\" ]; then\n    \
             printf '%s is not a regular file\\n' \"$SD_F\" >&2; exit {unreadable}\n  \
           fi\n  \
           cat -- \"$SD_F\" || exit {unreadable}\n  \
           exit 0\n\
         fi\n\
         {walk}\
         sd_walk {dir} && SD_W=0 || SD_W=$?\n\
         case $SD_W in\n  \
           2) printf '%s exists but cannot be searched\\n' \"$SD_P\" >&2; exit {unreadable} ;;\n  \
           3) printf '%s exists but is not a directory\\n' \"$SD_P\" >&2; exit {unreadable} ;;\n\
         esac\n\
         printf '%s\\n' {marker} >&2\n\
         exit {absent}\n",
        file = sh_quote(&format!("{job_dir}/meta.json")),
        walk = state_root_walk_function(state_root),
        dir = sh_quote(&job_dir),
        unreadable = META_UNREADABLE_EXIT,
        absent = META_ABSENT_EXIT,
        marker = sh_quote(META_ABSENT_MARKER),
    )
}

/// Whether a polled job may come from the manifest whose poll label is
/// `label`.
///
/// A job whose own poll line names another manifest is not the caller's
/// business and not worth a metadata read. A label equal to this one may
/// still be another manifest (`"sweep "` and `"sweep"` share one), and a job
/// with no label predates the field or stopped before writing it; the
/// metadata read settles both.
fn may_be_of_manifest(observation: &crate::job::JobObservation, label: Option<&String>) -> bool {
    observation
        .manifest
        .as_ref()
        .is_none_or(|manifest| Some(manifest) == label)
}

/// Parses one `meta.json` as [`JobClient::meta`] reads it.
///
/// Shared by the single read and the batched one, so the two can never
/// disagree about what a damaged or foreign record is.
fn parse_meta_record(host: &Host, id: &JobId, out: &str) -> Result<JobMeta, JobClientError> {
    let meta: JobMeta = serde_json::from_str(out).map_err(|e| JobClientError::CorruptMetadata {
        id: id.to_string(),
        host: host.name.clone(),
        message: if out.trim().is_empty() {
            "the target returned no record and did not report it absent".to_owned()
        } else {
            e.to_string()
        },
    })?;
    // The field exists "so an older client can refuse a newer layout"
    // (`JobMeta::schema`), and until now nothing read it — a promise of
    // forward compatibility that would have been discovered as a
    // misinterpretation instead of a refusal. Compared rather than parsed:
    // the contract is one string, and a client that does not recognise it
    // has nothing to fall back on.
    if !meta.is_supported_version() {
        return Err(JobClientError::SchemaMismatch {
            id: id.to_string(),
            host: host.name.clone(),
            found: meta.schema,
            expected: crate::contract::SCHEMA,
        });
    }
    // The directory names the job, and the record must agree: a copied or
    // misplaced record would otherwise be acted on as the job asked for.
    if meta.job_id != *id {
        return Err(JobClientError::CorruptMetadata {
            id: id.to_string(),
            host: host.name.clone(),
            message: format!("the record is for job {}, not {id}", meta.job_id),
        });
    }
    Ok(meta)
}

/// Bytes of a [`meta_batch_read_script`] answer, envelope and frames
/// together, after which it stops and leaves the rest for the next exec.
const META_BATCH_BUDGET_BYTES: usize = 2 << 20;

/// One job's answer in a [`meta_batch_read_script`] frame.
#[derive(Debug, Clone, PartialEq, Eq)]
enum MetaRecord {
    /// The file's content, decoded exactly as a single read's stdout would be.
    Present(String),
    /// Its frame could not fit in [`META_BATCH_BUDGET_BYTES`] even alone; to
    /// be read on its own, so batching never makes a record unreadable that a
    /// single read could return.
    Large,
    /// Affirmatively absent, by the same walk as [`meta_read_script`].
    Absent,
    /// There, and not readable; the reason names which part failed.
    Unreadable(&'static str),
}

/// Reads several jobs' `meta.json` in one exec, in the order given.
///
/// Each record is base64 on one line, so no file content can forge a frame,
/// and absence and unreadability are frame fields rather than stdout text.
/// The walk per job is [`meta_read_script`]'s.
///
/// The whole answer stays within [`META_BATCH_BUDGET_BYTES`]. The envelope is
/// reserved up front, and each frame is written only if it fits in what is
/// left; otherwise the answer ends there, after at least one record, and the
/// count line says how many came back. A record's encoded size is known from
/// its raw size (`wc -c`) before it is encoded, so a record whose frame
/// could not fit even alone is answered `large` without being read into the
/// target shell. A file that grew between the two reads is `large` as well.
/// POSIX sh, no `pipefail`: the only pipeline strips the line breaks GNU
/// `base64` inserts, and it reads a variable.
fn meta_batch_read_script(state_root: &StateRoot, ids: &[JobId]) -> String {
    use crate::render::sh_quote;
    let budget = META_BATCH_BUDGET_BYTES;
    // The version line, and the largest count line this answer can carry.
    let envelope = "meta-batch-v1\n".len() + format!("count\t{}\ncomplete\n", ids.len()).len();
    let mut s = String::new();
    let _ = writeln!(s, "SD_BASE={envelope}; SD_OUT=$SD_BASE; SD_N=0");
    let _ = writeln!(s, "printf 'meta-batch-v1\\n'");
    s.push_str(&state_root_walk_function(state_root));
    let _ = writeln!(
        s,
        "sd_end() {{ printf 'count\\t%s\\ncomplete\\n' \"$SD_N\"; exit 0; }}"
    );
    // Ends the answer when a frame of $1 bytes would take it over budget,
    // unless nothing has been written yet.
    let _ = writeln!(
        s,
        "sd_fit() {{ if [ \"$SD_N\" -gt 0 ] && [ $((SD_OUT + $1)) -gt {budget} ]; then sd_end; fi; }}"
    );
    // `record\t<id>\t<kind>[\t<data>]\n`, accounted before it is written.
    let _ = writeln!(s, "sd_frame() {{");
    let _ = writeln!(
        s,
        "  if [ \"$#\" -gt 2 ]; then SD_Z=$((${{#1}} + ${{#2}} + ${{#3}} + 10)); else SD_Z=$((${{#1}} + ${{#2}} + 9)); fi"
    );
    let _ = writeln!(s, "  sd_fit \"$SD_Z\"");
    let _ = writeln!(
        s,
        "  if [ \"$#\" -gt 2 ]; then printf 'record\\t%s\\t%s\\t%s\\n' \"$1\" \"$2\" \"$3\"; else printf 'record\\t%s\\t%s\\n' \"$1\" \"$2\"; fi"
    );
    let _ = writeln!(s, "  SD_OUT=$((SD_OUT + SD_Z)); SD_N=$((SD_N + 1))");
    let _ = writeln!(s, "}}");
    let _ = writeln!(s, "sd_meta() {{");
    let _ = writeln!(s, "  SD_F=\"$2/meta.json\"");
    let _ = writeln!(s, "  if [ -e \"$SD_F\" ] || [ -L \"$SD_F\" ]; then");
    // Never opened unless it is a regular file: a FIFO would block the read,
    // and the launcher only ever renames a regular file into place.
    let _ = writeln!(
        s,
        "    if [ -L \"$SD_F\" ] || [ ! -f \"$SD_F\" ]; then sd_frame \"$1\" unreadable type; return 0; fi"
    );
    let _ = writeln!(
        s,
        "    SD_S=$(wc -c 2>/dev/null <\"$SD_F\") || {{ sd_frame \"$1\" unreadable read; return 0; }}"
    );
    // BSD `wc` pads the count with blanks.
    let _ = writeln!(s, "    SD_S=${{SD_S##* }}");
    let _ = writeln!(
        s,
        "    case $SD_S in ''|*[!0-9]*) sd_frame \"$1\" unreadable read; return 0 ;; esac"
    );
    let _ = writeln!(s, "    SD_L=$(((SD_S + 2) / 3 * 4))");
    // The `present` frame: `record\t` + id + `\tpresent\t` + data + `\n`.
    let _ = writeln!(s, "    SD_Z=$((${{#1}} + SD_L + 17))");
    let _ = writeln!(
        s,
        "    if [ $((SD_BASE + SD_Z)) -gt {budget} ]; then sd_frame \"$1\" large; return 0; fi"
    );
    let _ = writeln!(s, "    sd_fit \"$SD_Z\"");
    // At most one byte past what `SD_L` characters can carry is encoded, so a
    // record that grows after `wc` costs bounded target memory: either it all
    // fits in `SD_L`, or it encodes longer and is answered `large` below. A
    // read that fails part-way leaves truncated JSON, which the client
    // rejects rather than taking as a record.
    let _ = writeln!(
        s,
        "    SD_E=$({{ head -c $((SD_L / 4 * 3 + 1)) | base64; }} 2>/dev/null <\"$SD_F\") || {{ sd_frame \"$1\" unreadable read; return 0; }}"
    );
    let _ = writeln!(s, "    SD_E=$(printf '%s' \"$SD_E\" | tr -d '\\r\\n')");
    let _ = writeln!(
        s,
        "    if [ \"${{#SD_E}}\" -gt \"$SD_L\" ]; then sd_frame \"$1\" large; return 0; fi"
    );
    let _ = writeln!(s, "    sd_frame \"$1\" present \"$SD_E\"; return 0");
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "  sd_walk \"$2\" && SD_W=0 || SD_W=$?");
    let _ = writeln!(s, "  case $SD_W in");
    let _ = writeln!(s, "    2) sd_frame \"$1\" unreadable search ;;");
    let _ = writeln!(s, "    3) sd_frame \"$1\" unreadable notdir ;;");
    let _ = writeln!(s, "    *) sd_frame \"$1\" absent ;;");
    let _ = writeln!(s, "  esac");
    let _ = writeln!(s, "}}");
    for id in ids {
        let _ = writeln!(
            s,
            "sd_meta {} {}",
            sh_quote(id.as_str()),
            sh_quote(&state_root.job_dir(id))
        );
    }
    let _ = writeln!(s, "sd_end");
    s
}

/// Parses a [`meta_batch_read_script`] answer for `ids`.
///
/// Records must name `ids` in order, at least one and no more than asked; the
/// count must match and `complete` must end the frame, so a cut-short answer
/// is an error rather than a shorter batch.
fn parse_meta_batch(stdout: &str, ids: &[JobId]) -> Result<Vec<MetaRecord>, String> {
    let mut lines = stdout.lines();
    if lines.next() != Some("meta-batch-v1") {
        return Err("missing meta batch protocol version".to_owned());
    }
    let mut records = Vec::new();
    let mut count = None;
    let mut complete = false;
    for line in lines {
        if complete {
            return Err("meta batch frame continued after completion".to_owned());
        }
        if let Some(n) = line.strip_prefix("count\t") {
            if count.is_some() {
                return Err("duplicate meta batch count".to_owned());
            }
            count = Some(
                n.parse::<usize>()
                    .map_err(|_| "invalid meta batch count".to_owned())?,
            );
            continue;
        }
        if line == "complete" {
            if count.is_none() {
                return Err("meta batch completed without a count".to_owned());
            }
            complete = true;
            continue;
        }
        if count.is_some() {
            return Err("meta batch record after the count".to_owned());
        }
        let mut fields = line.split('\t');
        if fields.next() != Some("record") {
            return Err("invalid meta batch record".to_owned());
        }
        let expected = ids
            .get(records.len())
            .ok_or_else(|| "meta batch returned more records than requested".to_owned())?;
        if fields.next() != Some(expected.as_str()) {
            return Err(format!(
                "meta batch record out of order; expected {expected}"
            ));
        }
        let record = match (fields.next(), fields.next()) {
            (Some("present"), Some(data)) => {
                let raw = base64::engine::general_purpose::STANDARD
                    .decode(data)
                    .map_err(|_| format!("meta batch record for {expected} is not base64"))?;
                // Lossy, as the transport decodes a single read's stdout, so a
                // record reads the same either way.
                MetaRecord::Present(String::from_utf8_lossy(&raw).into_owned())
            }
            (Some("large"), None) => MetaRecord::Large,
            (Some("absent"), None) => MetaRecord::Absent,
            (Some("unreadable"), Some("read")) => {
                MetaRecord::Unreadable("meta.json could not be read")
            }
            (Some("unreadable"), Some("search")) => {
                MetaRecord::Unreadable("a directory on its path cannot be searched")
            }
            (Some("unreadable"), Some("notdir")) => {
                MetaRecord::Unreadable("a component of its path is not a directory")
            }
            (Some("unreadable"), Some("type")) => {
                MetaRecord::Unreadable("meta.json is not a regular file")
            }
            _ => return Err(format!("invalid meta batch record for {expected}")),
        };
        if fields.next().is_some() {
            return Err(format!("meta batch record for {expected} had extra fields"));
        }
        records.push(record);
    }
    if !complete {
        return Err("meta batch frame is incomplete".to_owned());
    }
    if records.is_empty() || count != Some(records.len()) {
        return Err("meta batch count does not match its records".to_owned());
    }
    Ok(records)
}

/// A controller request that never carries a recorded or externally supplied
/// process-group number. The launch-owned controller resolves its own current
/// group at signal delivery.
fn controller_cancel_script(state_root: &StateRoot, id: &JobId, grace_secs: u32) -> String {
    let mut s = String::new();
    let grace = grace_secs.min(3600);
    controller_cancel_preamble(&mut s, state_root, id);
    controller_cancel_publish(&mut s, grace);
    controller_cancel_wait(&mut s, grace);
    s
}

fn controller_cancel_preamble(s: &mut String, state_root: &StateRoot, id: &JobId) {
    let dir = state_root.job_dir(id);
    let active = state_root.active_entry(id);
    let _ = writeln!(s, "set -u");
    let _ = writeln!(s, "umask 077");
    let _ = writeln!(s, "SD_D={}", crate::render::sh_quote(&dir));
    let _ = writeln!(s, "SD_JOB={}", crate::render::sh_quote(id.as_str()));
    let _ = writeln!(s, "SD_READY=\"$SD_D/controller_ready\"");
    let _ = writeln!(s, "SD_CONTROL=\"$SD_D/control\"");
    let _ = writeln!(s, "SD_ACK=\"$SD_D/control_ack\"");
    let _ = writeln!(s, "SD_STATE=\"$SD_D/controller_state\"");
    let _ = writeln!(s, "SD_DONE=\"$SD_D/payload_done\"");
    let _ = writeln!(s, "SD_ACTIVE={}", crate::render::sh_quote(&active));
    let _ = writeln!(
        s,
        "[ -L \"$SD_D\" ] && {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "[ -d \"$SD_D\" ] || {{ printf 'result=no_such_job\\n'; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "[ -L \"$SD_D/lifecycle_version\" ] && {{ printf 'result=indeterminate\\n'; exit 0; }} || :"
    );
    let _ = writeln!(
        s,
        "[ -e \"$SD_D/lifecycle_version\" ] && [ ! -f \"$SD_D/lifecycle_version\" ] && {{ printf 'result=indeterminate\\n'; exit 0; }} || :"
    );
    let _ = writeln!(
        s,
        "SD_LV=$(cat \"$SD_D/lifecycle_version\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_LV\" = {} ] || {{ printf 'result=indeterminate\\n'; exit 0; }}",
        crate::render::sh_quote(crate::job::LIFECYCLE_PROTOCOL)
    );
    controller_cancel_boot_guard(s);
    let _ = writeln!(
        s,
        "[ -f \"$SD_READY\" ] && [ ! -L \"$SD_READY\" ] || {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "[ \"$(cat \"$SD_READY\" 2>/dev/null || echo '')\" = ready ] || {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "for SD_MARK in \"$SD_ACK\" \"$SD_STATE\" \"$SD_DONE\" \"$SD_CONTROL\"; do [ -L \"$SD_MARK\" ] && {{ printf 'result=indeterminate\\n'; exit 0; }}; [ -e \"$SD_MARK\" ] && [ ! -f \"$SD_MARK\" ] && {{ printf 'result=indeterminate\\n'; exit 0; }}; done"
    );
    let _ = writeln!(
        s,
        "[ -L \"$SD_D/status\" ] && {{ printf 'result=indeterminate\\n'; exit 0; }} || :"
    );
    let _ = writeln!(
        s,
        "[ -e \"$SD_D/status\" ] && [ ! -f \"$SD_D/status\" ] && {{ printf 'result=indeterminate\\n'; exit 0; }} || :"
    );
    // A supervisor may have published a terminal status just before its
    // controller-state marker reaches `drained`. Terminal status is the
    // authoritative answer and cancellation must not turn it back into
    // `killing` merely because the retained directory is still readable.
    let _ = writeln!(
        s,
        "SD_STATUS=$(cat \"$SD_D/status\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(
        s,
        "case \"$SD_STATUS\" in exited:*|killed|unkillable|lost) printf 'result=already_gone\\n'; exit 0 ;; esac"
    );
    let _ = writeln!(
        s,
        "[ -L \"$SD_CONTROL\" ] && {{ printf 'result=indeterminate\\n'; exit 0; }} || :"
    );
    let _ = writeln!(
        s,
        "if [ -f \"$SD_DONE\" ] && [ \"$(cat \"$SD_STATE\" 2>/dev/null || echo '')\" = drained ]; then printf 'result=already_gone\\n'; exit 0; fi"
    );
}

/// Refuses damaged or stale boot identity before any control mailbox mutation.
fn controller_cancel_boot_guard(s: &mut String) {
    // Controller ownership prevents numeric-PGID reuse, but it does not waive
    // the recorded boot guard, even when a live controller still answers.
    let _ = writeln!(
        s,
        "[ -f \"$SD_D/start_key\" ] && [ ! -L \"$SD_D/start_key\" ] || {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    // Count raw bounded input before shell substitution can strip newlines or
    // NUL bytes. Both reads are capped even if the record changes between them.
    let _ = writeln!(
        s,
        "SD_KEY_BYTES=$(dd if=\"$SD_D/start_key\" bs=257 count=1 2>/dev/null | wc -c)"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_KEY_BYTES\" -le 256 ] || {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "SD_KEY=$(dd if=\"$SD_D/start_key\" bs=256 count=1 2>/dev/null) || {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(s, "SD_WAS=${{SD_KEY%% *}}");
    let _ = writeln!(
        s,
        "[ -n \"$SD_WAS\" ] && [ \"$SD_WAS\" != \"$SD_KEY\" ] || {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "SD_NOW=$(cat /proc/sys/kernel/random/boot_id 2>/dev/null || echo unknown)"
    );
    let _ = writeln!(
        s,
        "[ \"$SD_WAS\" = \"$SD_NOW\" ] || {{ printf 'result=stale_boot\\n'; exit 0; }}"
    );
}

fn controller_cancel_publish(s: &mut String, grace: u32) {
    let _ = writeln!(s, "rm -f \"$SD_ACK\" 2>/dev/null || :");
    let _ = writeln!(s, "SD_REQ=$$");
    // The supervisor is the sole terminal-status writer. A client-side
    // `status -> killing` read/rename can race the supervisor's terminal
    // publication; if the client then disconnects, the retained record can be
    // pinned at `killing` forever. The controller records accepted cancellation
    // in `controller_state`, and the supervisor derives the terminal result
    // from that marker after the payload group drains.

    let _ = writeln!(s, "SD_TMP=\"$SD_CONTROL.tmp.$$\"");
    let _ = writeln!(
        s,
        "(set -C; printf 'SPACDECK_CONTROL_V2\\nnonce=%s\\nrequest=%s\\nop=cancel\\ngrace={grace}\\n' \"$SD_JOB\" \"$SD_REQ\" >\"$SD_TMP\") 2>/dev/null || {{ printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "chmod 600 \"$SD_TMP\" 2>/dev/null || {{ rm -f \"$SD_TMP\"; printf 'result=indeterminate\\n'; exit 0; }}"
    );
    let _ = writeln!(
        s,
        "mv \"$SD_TMP\" \"$SD_CONTROL\" 2>/dev/null || {{ rm -f \"$SD_TMP\"; printf 'result=indeterminate\\n'; exit 0; }}"
    );
}

fn controller_cancel_wait(s: &mut String, grace: u32) {
    let wait_secs = grace.saturating_add(15).min(3615);
    let _ = writeln!(s, "SD_RESULT=indeterminate");
    let _ = writeln!(s, "SD_I=0");
    let _ = writeln!(s, "while [ \"$SD_I\" -lt {wait_secs} ]; do");
    let _ = writeln!(s, "  SD_REPLY=$(cat \"$SD_ACK\" 2>/dev/null || echo '')");
    let _ = writeln!(s, "  case \"$SD_REPLY\" in");
    let _ = writeln!(
        s,
        "    \"SPACDECK_CONTROL_V2 request=$SD_REQ nonce=$SD_JOB result=terminated\") SD_RESULT=terminated; break ;;"
    );
    let _ = writeln!(
        s,
        "    \"SPACDECK_CONTROL_V2 request=$SD_REQ nonce=$SD_JOB result=already_done\") SD_RESULT=already_gone; break ;;"
    );
    let _ = writeln!(
        s,
        "    \"SPACDECK_CONTROL_V2 request=$SD_REQ nonce=$SD_JOB result=rejected\") SD_RESULT=indeterminate; break ;;"
    );
    let _ = writeln!(s, "  esac");
    let _ = writeln!(s, "  SD_CS=$(cat \"$SD_STATE\" 2>/dev/null || echo '')");
    let _ = writeln!(
        s,
        "  case \"$SD_CS\" in killed) SD_RESULT=killed; break ;; unkillable) SD_RESULT=unkillable; break ;; drained) SD_RESULT=already_gone; break ;; controlblocked) SD_RESULT=indeterminate; break ;; esac"
    );
    let _ = writeln!(s, "  sleep 1");
    let _ = writeln!(s, "  SD_I=$((SD_I + 1))");
    let _ = writeln!(s, "done");
    // `active/$SD_JOB` is removed only after the supervisor has published its
    // terminal status and released the leases. Waiting for that removal keeps
    // cancellation's answer behind the supervisor's terminal publication.
    let _ = writeln!(s, "SD_FINAL_I=0");
    let _ = writeln!(s, "while [ \"$SD_FINAL_I\" -lt {wait_secs} ]; do");
    let _ = writeln!(s, "  if [ -L \"$SD_ACTIVE\" ]; then break; fi");
    let _ = writeln!(s, "  if [ ! -e \"$SD_ACTIVE\" ]; then");
    let _ = writeln!(s, "    if [ \"$SD_RESULT\" = indeterminate ]; then");
    let _ = writeln!(
        s,
        "      SD_FINAL_STATUS=$(cat \"$SD_D/status\" 2>/dev/null || echo '')"
    );
    let _ = writeln!(s, "      case \"$SD_FINAL_STATUS\" in");
    let _ = writeln!(
        s,
        "        exited:*|killed|unkillable|lost) SD_RESULT=already_gone ;;"
    );
    let _ = writeln!(s, "      esac");
    let _ = writeln!(s, "    fi");
    let _ = writeln!(s, "    break");
    let _ = writeln!(s, "  fi");
    let _ = writeln!(s, "  sleep 1");
    let _ = writeln!(s, "  SD_FINAL_I=$((SD_FINAL_I + 1))");
    let _ = writeln!(s, "done");
    // No status repair follows the fence. The launch-owned supervisor has
    // already written the authoritative terminal result before removing this
    // index entry; a cancellation client must not become a second writer.
    let _ = writeln!(s, "printf 'result=%s\\n' \"$SD_RESULT\"");
}

/// This machine's clock, in Unix seconds.
///
/// Only ever a *fallback*: a session's age is relative to the target's present,
/// so the target reports its own clock in the same round trip and this is what
/// is used when it could not.
fn now_unix() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// The current time as RFC 3339, to the second.
///
/// Hand-rolled rather than pulling a date library into the core: this is the
/// only place the client needs a timestamp, and `meta.json` pairs it with the
/// target-written `started_at` precisely so that skew between the two is
/// visible rather than authoritative.
fn now_rfc3339() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let days = secs / 86_400;
    let time = secs % 86_400;
    let (year, month, day) = civil_from_days(i64::try_from(days).unwrap_or(0));
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        time / 3600,
        (time % 3600) / 60,
        time % 60
    )
}

/// Howard Hinnant's `civil_from_days`, the standard shift-the-epoch-to-March
/// algorithm. Exact for every date this program will ever see.
#[allow(
    clippy::similar_names,
    reason = "doe/doy/yoe are the published algorithm's names"
)]
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (
        if m <= 2 { y + 1 } else { y },
        u32::try_from(m).unwrap_or(1),
        u32::try_from(d).unwrap_or(1),
    )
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

#[derive(Debug, Default)]
struct ManifestHostJobs {
    jobs: Vec<(String, JobMeta, JobStatus)>,
    unreadable: Vec<UnreadableJob>,
    liveness_errors: BTreeMap<(String, JobId), String>,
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

/// The jobs a selector names, in a stable order, and the hosts that could not
/// be asked.
///
/// A host that cannot be reached contributes no target, but it is never
/// silent: it comes back in [`CancelResolution::unreachable`] with the error
/// its poll failed with. A cancel over a fleet with one machine down should
/// still stop what it can reach, and must also say that it could not see the
/// rest — a face turns an empty resolution with an unreachable host into
/// `unreachable`, never `not_found`.
///
/// The polls are fanned out `bounds.concurrency` at a time, as
/// [`crate::listing::list_jobs`] does: a fleet with several hosts switched off
/// used to pay their connect timeouts one after another. Each poll is a read
/// and runs under `bounds.deadline`, so a host that stalls after the handshake
/// is one unreachable host rather than a cancel that never starts.
///
/// A single job id is located rather than scanned for: the polls are consumed
/// as they answer, and the first host that reports the job is the answer — the
/// polls still in flight are dropped and the unreachable list is empty, since a
/// host that did not answer cannot hold a second copy of an id already found.
/// Otherwise every host whose poll failed is listed. Waiting for a switched-off
/// host's connect timeout after the job had been found made a cancel by id pay
/// for machines it did not need.
///
/// Terminal jobs are dropped for every selector *except* a single job id: that
/// one names a specific job, and the caller asked about it deserves its real
/// answer rather than "nothing to cancel".
pub async fn resolve_cancel<'h>(
    client: &JobClient<'_>,
    hosts: &'h [Host],
    selector: &CancelSelector,
    bounds: crate::ops::ReadBounds,
) -> CancelResolution<'h> {
    if let CancelSelector::Job(id) = selector {
        return locate_job(client, hosts, id, bounds).await;
    }
    // Built in a loop rather than by `map`, for the higher-ranked-bound reason
    // `list_jobs` gives. `buffered` keeps the host order.
    let mut polls = Vec::with_capacity(hosts.len());
    for host in hosts {
        polls.push(crate::transport::within(
            &host.name,
            bounds.deadline,
            client.poll_scoped(host, &[], crate::launch::PollScope::Active),
        ));
    }
    let reports = crate::fanout::buffered(polls, bounds.concurrency).await;
    let selector_label = match selector {
        CancelSelector::Manifest(name) | CancelSelector::Gang(name) => crate::job::poll_label(name),
        CancelSelector::Job(_) | CancelSelector::AllMine => None,
    };

    let mut targets: Vec<(&Host, JobId)> = Vec::new();
    let mut unreachable: Vec<(&Host, JobClientError)> = Vec::new();
    for (host, report) in hosts.iter().zip(reports) {
        let report = match report {
            Ok(report) => report,
            Err(error) => {
                unreachable.push((host, error));
                continue;
            }
        };
        for observation in &report.jobs {
            if observation.reconcile(&report.boot_id).is_terminal() {
                continue;
            }
            let matches = match selector {
                // Every job under this state root is this operator's, because
                // the state root is their own `$HOME` on each host. There is no
                // filter to apply; another operator's jobs are not reachable
                // from here at all.
                CancelSelector::AllMine => true,
                CancelSelector::Manifest(_) => {
                    poll_label_matches(observation.manifest.as_deref(), selector_label.as_deref())
                }
                // A gang matches on its own id, falling back to the manifest
                // name it launched under: a rank from before gangs recorded a
                // gang id has only the second.
                CancelSelector::Gang(_) => {
                    poll_label_matches(observation.gang.as_deref(), selector_label.as_deref())
                        || poll_label_matches(
                            observation.manifest.as_deref(),
                            selector_label.as_deref(),
                        )
                }
                // Handled by `locate_job`: a single id is located rather than
                // matched.
                CancelSelector::Job(_) => false,
            };
            if matches {
                targets.push((host, observation.id.clone()));
            }
        }
    }
    // Sorted, so two runs against an unchanged fleet cancel in the same order
    // and print the same list.
    targets.sort_by(|a, b| (&a.0.name, &a.1).cmp(&(&b.0.name, &b.1)));
    unreachable.sort_by(|a, b| a.0.name.cmp(&b.0.name));
    CancelResolution {
        targets,
        unreachable,
    }
}

/// Compares a caller's raw label with the normalized value carried by a poll.
/// An empty normalized label never matches an absent poll field: an empty
/// selector has always named no manifest or gang.
fn poll_label_matches(observed: Option<&str>, requested: Option<&str>) -> bool {
    requested.is_some_and(|requested| observed == Some(requested))
}

/// [`resolve_cancel`] for a single job id: the first host that reports it, or
/// every host that could not be asked.
async fn locate_job<'h>(
    client: &JobClient<'_>,
    hosts: &'h [Host],
    id: &JobId,
    bounds: crate::ops::ReadBounds,
) -> CancelResolution<'h> {
    use futures::stream::StreamExt as _;

    let mut polls = Vec::with_capacity(hosts.len());
    for host in hosts {
        polls.push(async move {
            let poll = client.poll(host, std::slice::from_ref(id));
            (
                host,
                crate::transport::within(&host.name, bounds.deadline, poll).await,
            )
        });
    }
    // Unordered, so a found job is not held behind a slower host earlier in
    // the list; the stream is dropped on the first match, which drops the
    // polls still in flight.
    let mut answers = futures::stream::iter(polls).buffer_unordered(bounds.concurrency.max(1));
    let mut unreachable: Vec<(&Host, JobClientError)> = Vec::new();
    while let Some((host, report)) = answers.next().await {
        match report {
            // A job id one host reported is the whole answer. A host that did
            // not answer cannot hold a second copy of it, so listing one would
            // make a complete cancel look partial.
            Ok(report) if report.jobs.iter().any(|j| j.id == *id) => {
                return CancelResolution {
                    targets: vec![(host, id.clone())],
                    unreachable: Vec::new(),
                };
            }
            Ok(_) => {}
            Err(error) => unreachable.push((host, error)),
        }
    }
    unreachable.sort_by(|a, b| a.0.name.cmp(&b.0.name));
    CancelResolution {
        targets: Vec::new(),
        unreachable,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {

    /// Exactly one selector, on every face. Two is as much a mistake as none:
    /// a call naming both a manifest and a gang has no answer that is not a
    /// guess about which the caller meant.
    #[test]
    fn a_cancel_names_exactly_one_thing() {
        use super::{CancelError, CancelSelector};

        assert_eq!(
            CancelSelector::from_parts(None, None, None, false).unwrap_err(),
            CancelError::Selector
        );
        assert_eq!(
            CancelSelector::from_parts(None, Some("sweep"), Some("gang-1"), false).unwrap_err(),
            CancelError::Selector
        );
        assert_eq!(
            CancelSelector::from_parts(None, Some("sweep"), None, true).unwrap_err(),
            CancelError::Selector
        );

        assert_eq!(
            CancelSelector::from_parts(None, Some("sweep"), None, false).unwrap(),
            CancelSelector::Manifest("sweep".to_owned())
        );
        assert_eq!(
            CancelSelector::from_parts(None, None, Some("g"), false).unwrap(),
            CancelSelector::Gang("g".to_owned())
        );
        assert_eq!(
            CancelSelector::from_parts(None, None, None, true).unwrap(),
            CancelSelector::AllMine
        );

        // A job id is parsed here, so a face refuses "sd-oops" before it polls
        // a fleet for it.
        assert!(matches!(
            CancelSelector::from_parts(Some("not-an-id"), None, None, false).unwrap_err(),
            CancelError::Job(_)
        ));
    }

    /// Every face puts this into a sentence, so each form has to read as one.
    #[test]
    fn a_selector_describes_itself() {
        use super::CancelSelector;

        assert_eq!(
            CancelSelector::Manifest("sweep".to_owned()).describe(),
            "manifest sweep"
        );
        assert_eq!(
            CancelSelector::Gang("g-1".to_owned()).describe(),
            "gang g-1"
        );
        assert_eq!(CancelSelector::AllMine.describe(), "every job of yours");
    }

    /// A poll carries labels after the target-side writer has removed control
    /// characters and surrounding whitespace. Selector descriptions retain
    /// the caller's spelling, while matching uses the same normalized label
    /// the poll parser stores. Terminal jobs remain excluded for group
    /// selectors.
    #[tokio::test]
    async fn cancel_manifest_and_gang_selectors_match_normalized_poll_labels() {
        let live = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let terminal = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEF").unwrap();
        let transport = NormalizedSelectorTransport {
            calls: std::sync::atomic::AtomicUsize::new(0),
            live: live.clone(),
            terminal: terminal.clone(),
        };
        let client = JobClient::new(&transport);
        let host = follow_host();
        let parsed = PollReport::parse(&format!(
            "boot_id\tde87c45a-bc60-4ddd-88aa-2cd2a8a15365\njob\t{live}\tlaunching\t\tyes,yes\tde87c45a-bc60-4ddd-88aa-2cd2a8a15365 1\tmanifest \tgang \tno\t\tliveness=ok\njob\t{terminal}\texited:0\t\tno,no\t\tmanifest \tgang \tno\t\tliveness=ok\npoll_complete\t2\n"
        ))
        .unwrap();
        assert_eq!(parsed.jobs[0].manifest.as_deref(), Some("manifest"));
        assert_eq!(parsed.jobs[0].gang.as_deref(), Some("gang"));

        let manifest = CancelSelector::Manifest("manifest ".to_owned());
        assert_eq!(manifest.describe(), "manifest manifest ");
        let resolution = resolve_cancel(
            &client,
            std::slice::from_ref(&host),
            &manifest,
            crate::ops::ReadBounds::new(1, std::time::Duration::ZERO),
        )
        .await;
        assert!(resolution.unreachable.is_empty());
        assert_eq!(resolution.targets.len(), 1);
        assert_eq!(resolution.targets[0].1, live);

        let gang = CancelSelector::Gang("gang ".to_owned());
        assert_eq!(gang.describe(), "gang gang ");
        let resolution = resolve_cancel(
            &client,
            std::slice::from_ref(&host),
            &gang,
            crate::ops::ReadBounds::new(1, std::time::Duration::ZERO),
        )
        .await;
        assert!(resolution.unreachable.is_empty());
        assert_eq!(resolution.targets.len(), 1);
        assert_eq!(resolution.targets[0].1, live);
    }

    /// Answers a probe, one poll naming three jobs — this manifest's, one
    /// whose poll label names another manifest while its `meta.json` names
    /// this one, and an unlabeled one — and one metadata batch for all three.
    struct StrictManifestTransport {
        calls: std::sync::atomic::AtomicUsize,
        ids: [JobId; 3],
    }

    impl Transport for StrictManifestTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let [ours, theirs, unlabeled] = self.ids.each_ref().map(JobId::as_str);
            let record = |id: &str, manifest: Option<&str>| {
                let mut meta: serde_json::Value =
                    serde_json::from_str(&legacy_meta_json(id)).unwrap();
                if let Some(manifest) = manifest {
                    meta["manifest_id"] = serde_json::json!(manifest);
                }
                base64::engine::general_purpose::STANDARD.encode(meta.to_string())
            };
            let stdout = match call {
                0 => follow_probe().stdout,
                1 => format!(
                    "boot_id\tde87c45a-bc60-4ddd-88aa-2cd2a8a15365\n\
                     job\t{ours}\texited:0\t\tno,no\t\tsweep\t\tno\t\tliveness=ok\n\
                     job\t{theirs}\texited:0\t\tno,no\t\tother\t\tno\t\tliveness=ok\n\
                     job\t{unlabeled}\texited:0\t\tno,no\t\t\t\tno\t\tliveness=ok\n\
                     poll_complete\t3\n"
                ),
                2 => format!(
                    "meta-batch-v1\nrecord\t{ours}\tpresent\t{}\nrecord\t{theirs}\tpresent\t{}\nrecord\t{unlabeled}\tpresent\t{}\ncount\t3\ncomplete\n",
                    record(ours, Some("sweep")),
                    record(theirs, Some("sweep")),
                    record(unlabeled, None),
                ),
                _ => panic!("unexpected manifest transport request {call}"),
            };
            Box::pin(async move {
                Ok(crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout,
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    #[tokio::test]
    async fn gang_approval_reads_every_record_in_one_batch_and_trusts_only_metadata() {
        let transport = StrictManifestTransport {
            calls: std::sync::atomic::AtomicUsize::new(0),
            ids: [
                JobId::parse("sd-01JTESTTESTTESTTESTTESTTEA").unwrap(),
                JobId::parse("sd-01JTESTTESTTESTTESTTESTTEB").unwrap(),
                JobId::parse("sd-01JTESTTESTTESTTESTTESTTEC").unwrap(),
            ],
        };
        let client = JobClient::new(&transport);
        let jobs = client
            .jobs_of_manifest_strict(&[follow_host()], "sweep", std::time::Duration::ZERO)
            .await
            .unwrap();
        // The mislabeled job is still a member: its record says so.
        let members: Vec<_> = jobs.iter().map(|job| &job.1.job_id).collect();
        assert_eq!(members, [&transport.ids[0], &transport.ids[1]], "{jobs:?}");
        // Probe, poll, one metadata batch: no read per job.
        assert_eq!(transport.calls.load(std::sync::atomic::Ordering::SeqCst), 3);
    }

    /// Answers a probe, a poll naming one job, a metadata batch calling that
    /// job's record unreadable, and the single read that follows it.
    struct UnreadableManifestTransport {
        calls: std::sync::atomic::AtomicUsize,
        id: JobId,
    }

    impl Transport for UnreadableManifestTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let id = self.id.as_str();
            let (exit, stdout, stderr) = match call {
                0 => (Some(0), follow_probe().stdout, String::new()),
                1 => (
                    Some(0),
                    format!(
                        "boot_id\tde87c45a-bc60-4ddd-88aa-2cd2a8a15365\n\
                         job\t{id}\texited:0\t\tno,no\t\tsweep\t\tno\t\tliveness=ok\n\
                         poll_complete\t1\n"
                    ),
                    String::new(),
                ),
                2 => (
                    Some(0),
                    format!("meta-batch-v1\nrecord\t{id}\tunreadable\ttype\ncount\t1\ncomplete\n"),
                    String::new(),
                ),
                3 => (
                    Some(META_UNREADABLE_EXIT),
                    String::new(),
                    format!("/state/jobs/{id}/meta.json is not a regular file"),
                ),
                _ => panic!("unexpected manifest transport request {call}"),
            };
            Box::pin(async move {
                Ok(crate::transport::ExecOutcome {
                    exit,
                    stdout,
                    stderr,
                    truncated: false,
                })
            })
        }
    }

    /// The batch only classifies an unreadable record; the failure gang
    /// approval reports is the single read's, naming what the target saw, as
    /// it was when every record was read on its own.
    #[tokio::test]
    async fn gang_approval_reports_an_unreadable_record_as_its_own_read_does() {
        let transport = UnreadableManifestTransport {
            calls: std::sync::atomic::AtomicUsize::new(0),
            id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTEA").unwrap(),
        };
        let client = JobClient::new(&transport);
        let error = client
            .jobs_of_manifest_strict(&[follow_host()], "sweep", std::time::Duration::ZERO)
            .await
            .unwrap_err();
        let JobClientError::CorruptMetadata { id, message, .. } = &error else {
            panic!("expected corrupt metadata, got {error:?}");
        };
        assert_eq!(id, transport.id.as_str());
        assert_eq!(
            message,
            &format!(
                "the record exists but could not be read: /state/jobs/{}/meta.json is not a \
                 regular file",
                transport.id
            )
        );
        assert_eq!(transport.calls.load(std::sync::atomic::Ordering::SeqCst), 4);
    }

    struct NormalizedSelectorTransport {
        calls: std::sync::atomic::AtomicUsize,
        live: JobId,
        terminal: JobId,
    }

    struct UnknownBootMissingMetaTransport {
        calls: std::sync::atomic::AtomicUsize,
        id: JobId,
    }

    impl Transport for UnknownBootMissingMetaTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let id = self.id.clone();
            Box::pin(async move {
                if call == 0 {
                    return Ok(crate::transport::ExecOutcome {
                        exit: Some(0),
                        stdout: follow_probe().stdout,
                        stderr: String::new(),
                        truncated: false,
                    });
                }
                if call == 2 {
                    // The batched metadata read: the target reports the record
                    // absent in its frame rather than merely answering nothing.
                    return Ok(crate::transport::ExecOutcome {
                        exit: Some(0),
                        stdout: format!(
                            "meta-batch-v1\nrecord\t{id}\tabsent\ncount\t1\ncomplete\n"
                        ),
                        stderr: String::new(),
                        truncated: false,
                    });
                }
                if call != 1 && call != 3 {
                    return Ok(crate::transport::ExecOutcome {
                        exit: Some(0),
                        stdout: String::new(),
                        stderr: String::new(),
                        truncated: false,
                    });
                }
                Ok(crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout: format!(
                        "boot_id\tunknown\njob\t{id}\tlaunching\t\tno,no\tknown-boot 1234\tresume-gap\t\tno\t\tliveness=ok\npoll_complete\t1\n"
                    ),
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    #[tokio::test]
    async fn unknown_poll_boot_keeps_missing_launch_metadata_unreadable() {
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let transport = UnknownBootMissingMetaTransport {
            calls: std::sync::atomic::AtomicUsize::new(0),
            id: id.clone(),
        };
        let client = JobClient::new(&transport);
        let host = follow_host();

        let read = client
            .jobs_of_manifest_counted(std::slice::from_ref(&host), "resume-gap", 1)
            .await;
        assert!(read.unreachable.is_empty(), "{:?}", read.unreachable);
        assert!(read.jobs.is_empty(), "{:?}", read.jobs);
        assert_eq!(read.unreadable.len(), 1, "{:?}", read.unreadable);
        assert_eq!(read.unreadable[0].job_id, id);
        assert!(matches!(
            &read.unreadable[0].error,
            JobClientError::NoSuchJob { .. }
        ));
    }

    impl Transport for NormalizedSelectorTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            let call = self
                .calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let live = self.live.clone();
            let terminal = self.terminal.clone();
            Box::pin(async move {
                if call == 0 {
                    return Ok(follow_probe());
                }
                Ok(crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout: format!(
                        "boot_id\tde87c45a-bc60-4ddd-88aa-2cd2a8a15365\njob\t{live}\tlaunching\t\tyes,yes\tde87c45a-bc60-4ddd-88aa-2cd2a8a15365 1\tmanifest \tgang \tno\t\tliveness=ok\njob\t{terminal}\texited:0\t\tno,no\t\tmanifest \tgang \tno\t\tliveness=ok\npoll_complete\t2\n"
                    ),
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    use super::*;

    /// Only a failure raised before the command was started proves a
    /// non-launch. A failure after the child exists must take the
    /// indeterminate path that retains leases until reconciled.
    #[test]
    fn only_a_pre_spawn_failure_proves_the_launch_never_started() {
        let host = "h".to_owned();
        let message = "boom".to_owned();
        assert!(launch_not_started(&JobClientError::Transport(
            TransportError::ExecFailed {
                host: host.clone(),
                message: message.clone(),
            }
        )));
        assert!(launch_not_started(&JobClientError::Transport(
            TransportError::ChannelOpenFailed {
                host: host.clone(),
                message: message.clone(),
            }
        )));
        assert!(!launch_not_started(&JobClientError::Transport(
            TransportError::PostSpawnFailed {
                host: host.clone(),
                message: message.clone(),
            }
        )));
        assert!(!launch_not_started(&JobClientError::Transport(
            TransportError::TimedOut {
                host,
                timeout_ms: 1,
            }
        )));
    }

    /// A transport that answers every probe with a host that has no machine id.
    struct NoIdentity {
        calls: std::sync::atomic::AtomicUsize,
    }

    impl Transport for NoIdentity {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            self.calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Box::pin(async move {
                Ok(crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout: "\
uname=Linux x86_64
host=nameless
sh=yes
setsid=yes
setsid_wait=yes
base64=-d
sha256=sha256sum
proc=yes
machine_id=
boot_id=
home_fstype=nfs
home_dev=server:/exports/home
linger=no
kill_user_processes=false
kill_user_conf=
gpu=none
nproc=8
path=/usr/bin:/bin
home=/home/user
"
                    .to_owned(),
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    /// A transport that answers a probe and counts how often it was asked.
    struct CountingProbe {
        calls: std::sync::atomic::AtomicUsize,
    }

    impl Transport for CountingProbe {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            self.calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Box::pin(async move {
                Ok(crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout: "\
uname=Linux x86_64
host=edge
sh=yes
setsid=yes
setsid_wait=yes
base64=-d
sha256=sha256sum
proc=yes
machine_id=0ba87995b8474f18aa3247f3398085f8
boot_id=de87c45a-bc60-4ddd-88aa-2cd2a8a15365
home_fstype=ext2/ext3
home_dev=/dev/nvme0n1p2
linger=no
kill_user_processes=false
kill_user_conf=
gpu=none
nproc=32
path=/usr/bin:/bin
home=/home/user
"
                    .to_owned(),
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    /// A probe fixture with the optional liveness tool explicitly absent.
    /// Keeping the mutation at the transport boundary exercises the same
    /// capability path a real submit uses, instead of only checking a warning
    /// string on a hand-built capability record.
    struct MissingPython3Probe {
        inner: CountingProbe,
    }

    impl Transport for MissingPython3Probe {
        fn exec<'a>(
            &'a self,
            host: &'a Host,
            command: &'a str,
            stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            let probe = self.inner.exec(host, command, stdin);
            Box::pin(async move {
                let mut outcome = probe.await?;
                outcome.stdout.push_str("has_python3=no\n");
                Ok(outcome)
            })
        }
    }

    #[tokio::test]
    async fn a_second_client_over_a_shared_cache_probes_nothing() {
        // What `serve` needs and did not have: a `JobClient` borrows its
        // transport, so a long-lived process builds one per request — and with
        // a cache per client, every request re-probed every host. The cache is
        // the thing that outlives the client.
        let transport = CountingProbe {
            calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let host = Host {
            name: "edge".to_owned(),
            addr: "edge".to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
        };

        let first = JobClient::new(&transport);
        first.context(&host).await.unwrap();
        let after_first = transport.calls.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(after_first, 1, "the first request has to probe");

        let second = JobClient::with_contexts(&transport, first.contexts());
        second.context(&host).await.unwrap();
        assert_eq!(
            transport.calls.load(std::sync::atomic::Ordering::Relaxed),
            after_first,
            "the second request re-probed a host the first had already probed"
        );

        // And a host the cache has been told to forget is probed again, which
        // is what a changed `boot_id` triggers.
        second.forget("edge").await;
        second.context(&host).await.unwrap();
        assert_eq!(
            transport.calls.load(std::sync::atomic::Ordering::Relaxed),
            after_first + 1
        );
    }

    #[tokio::test]
    async fn a_host_with_no_machine_id_is_refused_rather_than_given_the_unknown_root() {
        // The case the design introduced the host-scoped root to prevent: this host
        // has a network `$HOME`, so a constant fallback would have put it and
        // every other id-less host on the same shared filesystem into one slot
        // tree — and each would then declare the others' jobs `lost`.
        let transport = NoIdentity {
            calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let client = JobClient::new(&transport);
        let host = Host {
            name: "nameless".to_owned(),
            addr: "nameless".to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
        };
        let error = client
            .context(&host)
            .await
            .expect_err("a host with no machine id was given a state root anyway");
        assert!(
            matches!(&error, JobClientError::NoMachineId { host } if host == "nameless"),
            "{error:?}"
        );
        // And the message says what still works, because most of the tool does.
        let text = error.to_string();
        assert!(
            text.contains("Run, ping, status and sync still work"),
            "{text}"
        );
        let capabilities = client
            .capabilities(&host)
            .await
            .expect("the successful unsupported probe is cached");
        assert_eq!(capabilities.job_support(), JobSupport::Unsupported);
        assert_eq!(
            transport.calls.load(std::sync::atomic::Ordering::Relaxed),
            1
        );
    }

    #[test]
    fn a_cancel_result_parses() {
        assert_eq!(
            CancelOutcome::parse("result=terminated\n"),
            CancelOutcome::Terminated
        );
        assert_eq!(
            CancelOutcome::parse("result=stale_boot\n"),
            CancelOutcome::StaleBoot
        );
        assert_eq!(CancelOutcome::parse(""), CancelOutcome::NoSuchJob);
        assert_eq!(
            CancelOutcome::parse("result=control_indeterminate\n"),
            CancelOutcome::Indeterminate
        );
        assert_eq!(
            CancelOutcome::parse("result=terminated\nresult=killed\n"),
            CancelOutcome::Indeterminate
        );
    }

    fn workflow_test_context(host: &str) -> crate::workflow::Context {
        crate::workflow::Context {
            host: host.to_owned(),
            state_base: None,
            machine_id: "machine".to_owned(),
            boot_id: "boot".to_owned(),
            lease_id: "lease".to_owned(),
            owner: "owner".to_owned(),
            operation_id: "operation".to_owned(),
            attempt_id: "attempt".to_owned(),
            source_digest: "a".repeat(64),
            parameters_digest: "b".repeat(64),
            generation: 1,
        }
    }

    fn workflow_test_host() -> Host {
        Host {
            name: "edge".to_owned(),
            addr: "edge".to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 4,
            slots: 4,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
        }
    }

    #[tokio::test]
    async fn invalid_workflow_context_is_refused_before_transport() {
        let transport = CountingProbe {
            calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let client = JobClient::new(&transport);
        let request = SubmitRequest {
            command: RenderedCommand::Argv(vec!["true".to_owned()]),
            slots: 0,
            workflow: Some(workflow_test_context("other-host")),
            workflow_stage: Some("stage".to_owned()),
            ..SubmitRequest::default()
        };

        let error = client
            .submit(&workflow_test_host(), &request)
            .await
            .expect_err("a context for another inventory host was accepted");
        assert!(matches!(error, JobClientError::WorkflowInvalid { .. }));
        assert_eq!(
            transport.calls.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "invalid workflow context reached the capability transport"
        );
    }

    #[tokio::test]
    async fn submit_refuses_missing_python3_with_a_named_degradation() {
        let transport = MissingPython3Probe {
            inner: CountingProbe {
                calls: std::sync::atomic::AtomicUsize::new(0),
            },
        };
        let client = JobClient::new(&transport);
        let request = SubmitRequest {
            command: RenderedCommand::Argv(vec!["true".to_owned()]),
            ..SubmitRequest::default()
        };
        let error = client
            .submit(&workflow_test_host(), &request)
            .await
            .expect_err("a host without python3 needs explicit degraded consent");
        let JobClientError::JobsDegraded { reason, .. } = &error else {
            panic!("expected JobsDegraded, got {error:?}");
        };
        assert!(reason.contains("no python3"), "{reason}");
        assert!(
            error.to_string().contains("pass --allow-degraded"),
            "{error}"
        );
        assert_eq!(
            transport
                .inner
                .calls
                .load(std::sync::atomic::Ordering::Relaxed),
            1,
            "degraded refusal must happen after the probe and before launch"
        );
    }

    #[tokio::test]
    async fn external_work_without_workflow_context_is_refused_before_transport() {
        let transport = CountingProbe {
            calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let client = JobClient::new(&transport);
        let request = SubmitRequest {
            command: RenderedCommand::Argv(vec!["true".to_owned()]),
            workflow_external_work: true,
            ..SubmitRequest::default()
        };

        let error = client
            .submit(&workflow_test_host(), &request)
            .await
            .expect_err("external work was accepted without workflow ownership");
        assert!(matches!(
            error,
            JobClientError::WorkflowInvalid { ref reason, .. }
                if reason == "external-work policy requires a workflow context"
        ));
        assert_eq!(
            transport.calls.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "invalid external-work request reached the capability transport"
        );
    }

    /// The unsupported reason is the finding that decided the verdict.
    ///
    /// `warnings()` lists findings in the order an operator reads them — the
    /// GPU tool first — not in the order `job_support()` decides, so taking
    /// its first entry named an unreadable `rocm` tool as the reason a host
    /// without `setsid` could not carry jobs. The outer message already says
    /// ping, status and sync still work, so the reason must not repeat it.
    #[test]
    fn the_unsupported_reason_names_the_deciding_finding_not_the_first_warning() {
        let context = HostContext {
            capabilities: crate::capability::Capabilities {
                has_setsid: false,
                has_proc: true,
                gpu_tool: Some("rocm".to_owned()),
                base64_decode_flag: Some("-d".to_owned()),
                ..crate::capability::Capabilities::default()
            },
            state_root: StateRoot::new("/state", "machine"),
            wire: WireCommand::default(),
        };
        assert!(
            context.capabilities.warnings()[0].contains("rocm"),
            "the fixture must put the GPU warning first to prove anything"
        );
        let error = JobClient::check_job_support(
            &workflow_test_host(),
            &context,
            &SubmitRequest::default(),
        )
        .expect_err("a host without setsid cannot carry jobs");
        let JobClientError::JobsUnsupported { reason, .. } = &error else {
            panic!("expected JobsUnsupported, got {error:?}");
        };
        assert!(reason.contains("setsid"), "{reason}");
        assert!(!reason.contains("rocm"), "{reason}");
        let message = error.to_string();
        assert_eq!(
            message.matches("ping, status and sync still work").count(),
            1,
            "{message}"
        );
    }

    #[test]
    fn degraded_reason_names_setsid_wait_and_python3_together() {
        let mut capabilities = crate::capability::Capabilities {
            has_setsid: true,
            has_proc: true,
            setsid_wait: false,
            machine_id: Some("machine".to_owned()),
            base64_decode_flag: Some("-d".to_owned()),
            ..crate::capability::Capabilities::default()
        };
        capabilities.tools.insert("python3".to_owned(), false);
        let context = HostContext {
            capabilities,
            state_root: StateRoot::new("/state", "machine"),
            wire: WireCommand::default(),
        };
        let error = JobClient::check_job_support(
            &workflow_test_host(),
            &context,
            &SubmitRequest::default(),
        )
        .expect_err("both degraded findings need explicit consent");
        let JobClientError::JobsDegraded { reason, .. } = error else {
            panic!("expected JobsDegraded");
        };
        assert!(reason.contains("setsid cannot wait"), "{reason}");
        assert!(reason.contains("no python3"), "{reason}");
    }

    fn workflow_test_meta(external_work: Option<bool>) -> JobMeta {
        JobMeta {
            schema: crate::contract::SCHEMA.to_owned(),
            job_id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
            manifest_id: None,
            run_id: None,
            gang_id: None,
            rank: None,
            tag: Some("workflow:stage".to_owned()),
            host: "edge".to_owned(),
            owner: "owner".to_owned(),
            submitted_at: "2026-08-19T10:00:00Z".to_owned(),
            slots: Vec::new(),
            log_cap_bytes: 0,
            axes: std::collections::BTreeMap::new(),
            workflow: Some(workflow_test_context("edge")),
            workflow_stage: Some("stage".to_owned()),
            workflow_external_work: external_work,
        }
    }

    #[test]
    fn external_work_policy_is_retained_in_job_metadata() {
        let context = HostContext {
            capabilities: crate::capability::Capabilities {
                setsid_wait: true,
                base64_decode_flag: Some("-d".to_owned()),
                ..crate::capability::Capabilities::default()
            },
            state_root: StateRoot::new("/state", "machine"),
            wire: WireCommand::default(),
        };
        let host = workflow_test_host();
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let request = SubmitRequest {
            command: RenderedCommand::Argv(vec!["true".to_owned()]),
            slots: 0,
            workflow: Some(workflow_test_context("edge")),
            workflow_stage: Some("stage".to_owned()),
            workflow_external_work: true,
            ..SubmitRequest::default()
        };

        let spec = JobClient::launch_spec(&context, &host, &id, &request, Vec::new());
        assert_eq!(spec.meta.workflow_external_work, Some(true));
    }

    #[test]
    fn deterministic_replay_rejects_an_external_work_policy_change() {
        let expected = workflow_test_meta(Some(true));
        let recorded = workflow_test_meta(Some(false));

        assert!(metadata_matches(&expected, &expected, 0));
        assert!(
            !metadata_matches(&recorded, &expected, 0),
            "a replay with a changed external-work policy must not reuse metadata"
        );
    }

    #[test]
    fn workflow_guard_preserves_shell_quoting_and_environment_inputs() {
        let host = workflow_test_host();
        let command = "printf '%s' \"$WF_VALUE\"".to_owned();
        let request = SubmitRequest {
            command: RenderedCommand::Shell(command.clone()),
            cwd: Some("/tmp/workflow".to_owned()),
            env: std::collections::BTreeMap::from([(
                "WF_VALUE".to_owned(),
                "$(printf escaped)\n".to_owned(),
            )]),
            workflow: Some(workflow_test_context("edge")),
            workflow_stage: Some("stage".to_owned()),
            slots: 0,
            ..SubmitRequest::default()
        };
        let guarded = prepare_workflow_command(&host, &request)
            .unwrap()
            .expect("workflow context should produce a guarded command");
        let RenderedCommand::Argv(argv) = guarded else {
            panic!("workflow shell command was not converted to argv");
        };
        assert_eq!(&argv[..2], ["python3", "-c"]);
        assert_eq!(argv[3], "guard");
        assert!(argv.ends_with(&["sh".to_owned(), "-c".to_owned(), command]));
        assert_eq!(request.env["WF_VALUE"], "$(printf escaped)\n");
    }

    #[test]
    fn guarded_workflow_launch_fits_script_and_wire_budgets() {
        let context = workflow_test_context("edge");
        let argv = crate::workflow::guarded_argv(
            &context,
            "stage",
            &[
                "python3".to_owned(),
                "-c".to_owned(),
                "print('ok')".to_owned(),
            ],
        )
        .unwrap();
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let mut spec = LaunchSpec::new(
            StateRoot::new("/home/user", "machine"),
            id,
            RenderedCommand::Argv(argv),
            JobMeta {
                schema: crate::contract::SCHEMA.to_owned(),
                job_id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
                manifest_id: None,
                run_id: None,
                gang_id: None,
                rank: None,
                tag: Some("workflow:stage".to_owned()),
                host: "edge".to_owned(),
                owner: "owner".to_owned(),
                submitted_at: "2026-08-19T10:00:00Z".to_owned(),
                slots: Vec::new(),
                log_cap_bytes: 0,
                axes: std::collections::BTreeMap::new(),
                workflow: Some(context),
                workflow_stage: Some("stage".to_owned()),
                workflow_external_work: Some(false),
            },
        );
        spec.log_cap_bytes = 0;
        let rendered = crate::launch::launch(&spec).unwrap();
        assert!(
            rendered.script.len() <= crate::render::SCRIPT_CEILING,
            "guarded launch source is {} bytes, above {}",
            rendered.script.len(),
            crate::render::SCRIPT_CEILING
        );
        let wire = crate::render::WireCommand::default()
            .render_script(&crate::render::Script::from_body(rendered.script))
            .unwrap();
        assert!(
            wire.len() <= crate::render::WIRE_ARG_CEILING,
            "guarded launch wire is {} bytes, above {}",
            wire.len(),
            crate::render::WIRE_ARG_CEILING
        );
    }

    #[test]
    fn an_uncertain_workflow_fence_has_no_positive_quiescence_proof() {
        let context = workflow_test_context("edge");
        let response = crate::workflow::Response {
            schema: crate::workflow::SCHEMA.to_owned(),
            ok: true,
            host: "edge".to_owned(),
            machine_id: "machine".to_owned(),
            boot_id: "boot".to_owned(),
            capabilities: Vec::new(),
            lease: Some(crate::workflow::Lease {
                context,
                state: "uncertain".to_owned(),
                expires_at: 0.0,
                stages: Vec::new(),
            }),
        };
        assert!(workflow_fence_confirmed(&response).is_err());
    }

    #[test]
    fn controller_cancel_has_no_numeric_process_group_fallback() {
        let root = StateRoot::under("/state", "machine-a");
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let script = controller_cancel_script(&root, &id, 10);
        assert!(script.contains("SPACDECK_CONTROL_V2"), "{script}");
        assert!(script.contains("controller_ready"), "{script}");
        assert!(!script.contains("kill -"), "{script}");
        assert!(!script.contains("pgid"), "{script}");
    }

    #[test]
    fn the_state_root_walk_names_every_directory_a_lookup_searches() {
        assert_eq!(
            state_root_walk(&StateRoot::under("/var/tmp/sd/", "m")),
            [
                "/",
                "/var",
                "/var/tmp",
                "/var/tmp/sd",
                "/var/tmp/sd/m",
                "/var/tmp/sd/m/jobs"
            ]
        );
        // A relative root resolves against the working directory, which can
        // hide it as an unsearchable ancestor would, so the walk starts there.
        assert_eq!(
            state_root_walk(&StateRoot::under("scratch/sd", "m")),
            [
                ".",
                "scratch",
                "scratch/sd",
                "scratch/sd/m",
                "scratch/sd/m/jobs"
            ]
        );
    }

    #[cfg(unix)]
    #[test]
    fn an_unsearchable_state_directory_is_not_an_absent_job() {
        use std::os::unix::fs::PermissionsExt;
        let root =
            std::env::temp_dir().join(format!("spacedeck-probe-search-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let script = existing_job_probe_script(&state_root, &id);
        let probe = || {
            let output = std::process::Command::new("sh")
                .args(["-c", &script])
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            String::from_utf8(output.stdout).unwrap()
        };
        // No state root at all: a fresh host, where nothing ever launched.
        assert_eq!(probe(), "result=absent\n");
        let jobs = std::path::PathBuf::from(state_root.path()).join("jobs");
        std::fs::create_dir_all(&jobs).unwrap();
        assert_eq!(probe(), "result=absent\n");
        std::fs::create_dir(state_root.job_dir(&id)).unwrap();
        assert_eq!(probe(), "result=present\n");
        // The job is there, but its parent can no longer be searched.
        std::fs::set_permissions(&jobs, std::fs::Permissions::from_mode(0o600)).unwrap();
        let hidden = probe();
        std::fs::set_permissions(&jobs, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(hidden, "result=indeterminate\n");
        // A directory above the state root that can no longer be searched
        // hides the state root itself from `[ -d ]` and `[ -e ]`; the walk
        // starts at `/`, so that is indeterminate rather than a fresh host.
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o600)).unwrap();
        let root_user = std::fs::metadata(state_root.path()).is_ok();
        let above = probe();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        if !root_user {
            assert_eq!(above, "result=indeterminate\n");
        }
        assert_eq!(probe(), "result=present\n");
        // A state root replaced by a file is damage, not absence.
        std::fs::remove_dir_all(state_root.path()).unwrap();
        std::fs::write(state_root.path(), "").unwrap();
        assert_eq!(probe(), "result=indeterminate\n");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn controller_cancel_refuses_damaged_start_keys_before_publishing_control() {
        let root =
            std::env::temp_dir().join(format!("spacedeck-cancel-start-key-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let dir = std::path::PathBuf::from(state_root.job_dir(&id));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("lifecycle_version"),
            crate::job::LIFECYCLE_PROTOCOL,
        )
        .unwrap();
        std::fs::write(dir.join("controller_ready"), "ready\n").unwrap();
        let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .unwrap_or_else(|_| "unknown".to_owned());
        let prefix = format!("{} 1\n", boot.trim());
        let newline_padded = format!("{prefix}{}", "\n".repeat(300)).into_bytes();
        let mut nul_padded = prefix.into_bytes();
        nul_padded.extend_from_slice(&[0; 300]);
        let script = controller_cancel_script(&state_root, &id, 0);
        for contents in [
            None,
            Some(Vec::new()),
            Some(newline_padded),
            Some(nul_padded),
        ] {
            if let Some(contents) = contents {
                std::fs::write(dir.join("start_key"), contents).unwrap();
            }
            let output = std::process::Command::new("sh")
                .args(["-c", &script])
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            assert_eq!(output.stdout, b"result=indeterminate\n");
            assert!(!dir.join("control").exists(), "control was published");
            assert!(!dir.join("status").exists(), "status was changed");
        }
        std::fs::remove_file(dir.join("start_key")).unwrap();
        std::os::unix::fs::symlink(dir.join("controller_ready"), dir.join("start_key")).unwrap();
        let output = std::process::Command::new("sh")
            .args(["-c", &script])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(output.stdout, b"result=indeterminate\n");
        assert!(!dir.join("control").exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn controller_cancel_preserves_terminal_status_before_controller_drains() {
        // The supervisor publishes the terminal status before the launch-owned
        // controller reaches `drained`. A retained job directory is still
        // cancellable by path at that point, but the terminal result is
        // authoritative and must survive the late cancel request.
        let root = std::env::temp_dir().join(format!(
            "spacedeck-cancel-terminal-status-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let dir = std::path::PathBuf::from(state_root.job_dir(&id));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("lifecycle_version"),
            crate::job::LIFECYCLE_PROTOCOL,
        )
        .unwrap();
        std::fs::write(dir.join("controller_ready"), "ready\n").unwrap();
        let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .unwrap_or_else(|_| "unknown".to_owned());
        std::fs::write(dir.join("start_key"), format!("{} 1\n", boot.trim())).unwrap();
        std::fs::write(dir.join("controller_state"), "drained\n").unwrap();
        std::fs::write(dir.join("status"), "exited:5\n").unwrap();

        let script = controller_cancel_script(&state_root, &id, 0);
        let output = std::process::Command::new("sh")
            .args(["-c", &script])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(output.stdout, b"result=already_gone\n");
        assert_eq!(
            std::fs::read_to_string(dir.join("status")).unwrap(),
            "exited:5\n",
            "a late cancel overwrote the supervisor's terminal result"
        );
        assert!(
            !dir.join("control").exists(),
            "late cancel published control"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    #[allow(clippy::too_many_lines)]
    fn controller_cancel_terminal_status_survives_disconnect_after_publish_barrier() {
        // Force the supervisor to publish and remove the active entry after
        // cancellation read the status, then stop the cancelling shell before
        // it can observe the result. A client-side status rename would leave
        // the retained record at `killing` when the client disappears here.
        let root = std::env::temp_dir().join(format!(
            "spacedeck-cancel-terminal-publish-barrier-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let dir = std::path::PathBuf::from(state_root.job_dir(&id));
        let active = std::path::PathBuf::from(state_root.active_entry(&id));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::create_dir_all(active.parent().unwrap()).unwrap();
        std::fs::write(
            dir.join("lifecycle_version"),
            crate::job::LIFECYCLE_PROTOCOL,
        )
        .unwrap();
        std::fs::write(dir.join("controller_ready"), "ready\n").unwrap();
        let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .unwrap_or_else(|_| "unknown".to_owned());
        std::fs::write(dir.join("start_key"), format!("{} 1\n", boot.trim())).unwrap();
        std::fs::write(dir.join("status"), "running\n").unwrap();
        std::fs::write(dir.join("payload_done"), "5\n").unwrap();
        std::fs::write(dir.join("controller_state"), "term_sent\n").unwrap();
        std::fs::write(&active, "\n").unwrap();

        let barrier = root.join("cancel-status-read");
        let released = root.join("supervisor-status-written");
        let post_control = root.join("cancel-control-published");
        let supervisor_done = root.join("supervisor-status-done");
        let quote = |path: &std::path::Path| crate::render::sh_quote(path.to_str().unwrap());
        let supervisor_script = format!(
            "set -eu\nwhile [ ! -e {barrier} ]; do sleep 0.01; done\nprintf 'exited:5\\n' >{status_tmp}\nmv {status_tmp} {status}\n: >{released}\nwhile [ ! -e {post_control} ]; do sleep 0.01; done\nprintf 'drained\\n' >{state_tmp}\nmv {state_tmp} {state}\nrm -f {active}\n: >{supervisor_done}\n",
            barrier = quote(&barrier),
            status_tmp = quote(&dir.join("status.supervisor.tmp")),
            status = quote(&dir.join("status")),
            released = quote(&released),
            post_control = quote(&post_control),
            state_tmp = quote(&dir.join("controller_state.supervisor.tmp")),
            state = quote(&dir.join("controller_state")),
            active = quote(&active),
            supervisor_done = quote(&supervisor_done),
        );
        let mut supervisor = std::process::Command::new("sh")
            .args(["-c", &supervisor_script])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();

        let mut script = controller_cancel_script(&state_root, &id, 0);
        let status_read = "SD_STATUS=$(cat \"$SD_D/status\" 2>/dev/null || echo '')";
        let status_offset = script
            .rfind(status_read)
            .expect("status read in cancel script");
        let status_end = status_offset + status_read.len();
        script.insert_str(
            status_end,
            &format!(
                "\n: >{barrier}\nwhile [ ! -e {released} ]; do sleep 0.01; done",
                barrier = quote(&barrier),
                released = quote(&released),
            ),
        );
        let control_marker = "mv \"$SD_TMP\" \"$SD_CONTROL\"";
        let control_offset = script
            .find(control_marker)
            .expect("control publish in cancel script");
        let control_end = script[control_offset..]
            .find('\n')
            .map_or(script.len(), |offset| control_offset + offset);
        script.insert_str(
            control_end,
            &format!(
                "\n: >{post_control}\nwhile [ ! -e {kill_gate} ]; do sleep 0.01; done",
                post_control = quote(&post_control),
                kill_gate = quote(&root.join("cancel-killed")),
            ),
        );

        let mut cancel = std::process::Command::new("sh")
            .args(["-c", &script])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let marker_seen = |marker: &std::path::Path| {
            (0..200).any(|_| {
                if marker.exists() {
                    true
                } else {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                    false
                }
            })
        };
        if !marker_seen(&barrier) {
            let _ = cancel.kill();
            let _ = cancel.wait();
            let _ = supervisor.kill();
            let _ = supervisor.wait();
            panic!("cancellation did not reach the status-read barrier");
        }
        if !marker_seen(&released) {
            let _ = cancel.kill();
            let _ = cancel.wait();
            let _ = supervisor.kill();
            let _ = supervisor.wait();
            panic!("supervisor did not publish the terminal result");
        }
        if !marker_seen(&post_control) {
            let _ = cancel.kill();
            let _ = cancel.wait();
            let _ = supervisor.kill();
            let _ = supervisor.wait();
            panic!("cancellation did not publish its control frame");
        }
        if !marker_seen(&supervisor_done) {
            let _ = cancel.kill();
            let _ = cancel.wait();
            let _ = supervisor.kill();
            let _ = supervisor.wait();
            panic!("supervisor did not remove the active entry");
        }

        cancel.kill().unwrap();
        let cancel_output = cancel.wait_with_output().unwrap();
        assert!(
            !cancel_output.status.success(),
            "cancellation unexpectedly survived"
        );
        assert!(supervisor.wait_with_output().unwrap().status.success());
        assert_eq!(
            std::fs::read_to_string(dir.join("status")).unwrap(),
            "exited:5\n",
            "a disconnected cancellation must not overwrite terminal status"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn malformed_slot_claim_cannot_supply_a_release_path() {
        let root = StateRoot::under("/state", "machine-a");
        assert!(
            parse_slot_claim(
                "result=claimed\nslot=/state/machine-a/slots/1\n",
                &root,
                1,
                2,
            )
            .is_ok()
        );
        assert!(matches!(
            parse_slot_claim("result=existing\n", &root, 1, 2),
            Ok(Some(SlotClaim::Existing))
        ));
        assert!(parse_slot_claim("result=claimed\nslot=/tmp/other\n", &root, 1, 2,).is_err());
        assert!(
            parse_slot_claim(
                "result=claimed\nslot=/state/machine-a/slots/01\n",
                &root,
                1,
                2,
            )
            .is_err()
        );
        assert!(parse_slot_claim("result=insufficient\nheld=3\n", &root, 1, 2).is_err());
    }

    #[tokio::test]
    async fn concurrent_same_id_submits_claim_one_gpu_before_launch() {
        use crate::transport::LocalTransport;

        let base = std::env::temp_dir().join(format!(
            "spacedeck-same-id-submit-race-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let host = Host {
            name: "same-id".to_owned(),
            addr: "same-id".to_owned(),
            local: false,
            peer_addr: None,
            tags: vec!["gpu".to_owned()],
            gpus: 2,
            slots: 2,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: Some(base.to_string_lossy().into_owned()),
            mac: None,
        };
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let request = SubmitRequest {
            command: RenderedCommand::Argv(vec!["sleep".to_owned(), "10".to_owned()]),
            slots: 1,
            log_cap_bytes: 0,
            id: Some(id.clone()),
            ..SubmitRequest::default()
        };
        let transport = LocalTransport::new();
        let first_client = JobClient::new(&transport);
        let second_client = JobClient::new(&transport);
        let (first, second) = tokio::join!(
            first_client.submit(&host, &request),
            second_client.submit(&host, &request),
        );
        let accepted = [&first, &second]
            .into_iter()
            .filter(|result| matches!(result.as_ref(), Ok(found) if found == &id))
            .count();
        let indeterminate = [&first, &second]
            .into_iter()
            .filter(|result| {
                matches!(
                    result.as_ref(),
                    Err(JobClientError::LaunchIndeterminate { id: found, .. }) if found == id.as_str()
                )
            })
            .count();
        assert!(accepted >= 1, "same-id results: {first:?} / {second:?}");
        assert_eq!(
            accepted + indeterminate,
            2,
            "same-id results: {first:?} / {second:?}"
        );
        assert_eq!(
            first_client.occupancy(&host).await.unwrap().held.len(),
            1,
            "the losing same-id submit acquired a second GPU lease"
        );

        let _ = first_client.cancel(&host, &id, 2).await;
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn free_capacity_never_underflows() {
        // A stale inventory can believe in fewer slots than are leased, and a
        // wrapping subtraction there would report billions of free slots on a
        // full machine.
        let occupancy = Occupancy {
            held: vec![0, 1, 2],
            capacity: 1,
            capacity_policy: None,
        };
        assert_eq!(occupancy.free(), 0);
    }

    #[test]
    fn the_timestamp_is_a_real_rfc_3339_date() {
        let stamp = now_rfc3339();
        assert_eq!(stamp.len(), 20, "{stamp}");
        assert!(stamp.ends_with('Z'), "{stamp}");
        assert!(stamp.starts_with("20"), "{stamp}");
        // A date library is a heavy dependency for one field; a wrong date is a
        // job table that sorts wrongly, so the arithmetic is checked instead.
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(19_782), (2024, 2, 29));
        assert_eq!(civil_from_days(20_673), (2026, 8, 8));
        // The two dates every hand-rolled calendar gets wrong: a leap year
        // divisible by 400, and the day after a century that is not one.
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
        assert_eq!(civil_from_days(47_541), (2100, 3, 1));
    }

    #[test]
    fn releasing_a_lease_removes_the_owner_record_first() {
        let state_root = StateRoot::under("/state", "machine-a");
        let script = release_script(
            &state_root,
            &["/state/slots/0".to_owned()],
            &JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
        );
        let owner = script.find("rmdir '/state/slots/0'/\"$SD_JOB\"").unwrap();
        let slot = script.find("rmdir '/state/slots/0' ").unwrap();
        assert!(owner < slot, "{script}");
    }

    #[test]
    fn a_delayed_same_id_metadata_keeps_the_winner_tenant_lease() {
        let root =
            std::env::temp_dir().join(format!("spacedeck-tenant-release-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let job_dir = state_root.job_dir(&id);
        let tenant = format!("{}/tenants/{id}", state_root.path());
        std::fs::create_dir_all(&job_dir).unwrap();
        std::fs::create_dir_all(&tenant).unwrap();

        // The winner has atomically claimed the job directory and tenant slot,
        // but has not published metadata yet. A losing same-id retry must not
        // remove that reservation while reconciling the incomplete record.
        let script = release_script(&state_root, &[tenant_lease_path(&state_root)], &id);
        let status = std::process::Command::new("sh")
            .arg("-c")
            .arg(script)
            .status()
            .unwrap();
        assert!(status.success(), "{status:?}");
        assert!(std::path::Path::new(&tenant).is_dir());
        std::fs::remove_dir_all(root).unwrap();
    }

    fn follow_host() -> Host {
        Host {
            name: "edge".to_owned(),
            addr: "edge".to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
        }
    }

    struct CorruptLegacyPruneTransport {
        calls: std::sync::atomic::AtomicUsize,
        id: JobId,
    }

    impl Transport for CorruptLegacyPruneTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let id = self.id.clone();
            Box::pin(async move {
                let stdout = match call {
                    0 => follow_probe().stdout,
                    1 => format!(
                        "prune-candidates-v1\ncandidate\t{id}\tlegacy\ncount\t1\ncomplete\n"
                    ),
                    // The batched metadata read: one record, whole but
                    // damaged past the first line the target's `sed` checks.
                    2 => {
                        let broken = format!(
                            "{{\"schema\":\"{}\",\"job_id\":\"{id}\",broken",
                            crate::contract::SCHEMA
                        );
                        format!(
                            "meta-batch-v1\nrecord\t{id}\tpresent\t{}\ncount\t1\ncomplete\n",
                            base64::engine::general_purpose::STANDARD.encode(broken)
                        )
                    }
                    _ => panic!("unexpected prune transport request {call}"),
                };
                Ok(crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout,
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    #[tokio::test]
    async fn prune_preserves_corrupt_legacy_json_before_selected_deletion() {
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let transport = CorruptLegacyPruneTransport {
            calls: std::sync::atomic::AtomicUsize::new(0),
            id,
        };
        let client = JobClient::new(&transport);
        let error = client.prune(&follow_host(), 7).await.unwrap_err();
        assert!(matches!(error, JobClientError::CorruptMetadata { .. }));
        assert_eq!(transport.calls.load(std::sync::atomic::Ordering::SeqCst), 3);
    }

    fn legacy_meta_json(id: &str) -> String {
        serde_json::json!({
            "schema": crate::contract::SCHEMA,
            "job_id": id,
            "host": "edge",
            "owner": "test",
            "submitted_at": "2023-11-14T22:13:20Z",
            "log_cap_bytes": 4096
        })
        .to_string()
    }

    fn meta_frame(records: &[&str]) -> String {
        let mut frame = "meta-batch-v1\n".to_owned();
        for id in records {
            let encoded = base64::engine::general_purpose::STANDARD.encode(legacy_meta_json(id));
            let _ = writeln!(frame, "record\t{id}\tpresent\t{encoded}");
        }
        let _ = write!(frame, "count\t{}\ncomplete\n", records.len());
        frame
    }

    /// Answers a legacy prune whose metadata batch stops after one record, as
    /// the target does once its byte budget is spent.
    struct PartialBatchPruneTransport {
        calls: std::sync::atomic::AtomicUsize,
        ids: [JobId; 3],
    }

    impl Transport for PartialBatchPruneTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let [a, b, c] = self.ids.each_ref().map(JobId::as_str);
            let stdout = match call {
                0 => follow_probe().stdout,
                1 => format!(
                    "prune-candidates-v1\ncandidate\t{a}\tlegacy\ncandidate\t{b}\tlegacy\ncandidate\t{c}\tlegacy\ncount\t3\ncomplete\n"
                ),
                2 => meta_frame(&[a]),
                // The client asks again from where the answer stopped: the
                // parser rejects records out of order, so a re-read of the
                // first id would fail here.
                3 => meta_frame(&[b, c]),
                4 => "pruned-v1\t3\ncomplete\n".to_owned(),
                _ => panic!("unexpected prune transport request {call}"),
            };
            Box::pin(async move {
                Ok(crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout,
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    #[tokio::test]
    async fn legacy_prune_resumes_a_metadata_batch_where_the_target_stopped() {
        let transport = PartialBatchPruneTransport {
            calls: std::sync::atomic::AtomicUsize::new(0),
            ids: [
                JobId::parse("sd-01JTESTTESTTESTTESTTESTTEA").unwrap(),
                JobId::parse("sd-01JTESTTESTTESTTESTTESTTEB").unwrap(),
                JobId::parse("sd-01JTESTTESTTESTTESTTESTTEC").unwrap(),
            ],
        };
        let client = JobClient::new(&transport);
        assert_eq!(client.prune(&follow_host(), 7).await.unwrap(), 3);
        assert_eq!(transport.calls.load(std::sync::atomic::Ordering::SeqCst), 5);
    }

    #[test]
    fn a_meta_batch_frame_must_be_complete_ordered_and_counted() {
        let a = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEA").unwrap();
        let b = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEB").unwrap();
        let ids = [a.clone(), b.clone()];
        let whole = meta_frame(&[a.as_str(), b.as_str()]);
        assert_eq!(parse_meta_batch(&whole, &ids).unwrap().len(), 2);
        let cut = whole.trim_end_matches("complete\n");
        assert!(
            parse_meta_batch(cut, &ids).is_err(),
            "a frame without completion"
        );
        let swapped = meta_frame(&[b.as_str(), a.as_str()]);
        assert!(
            parse_meta_batch(&swapped, &ids).is_err(),
            "records out of order"
        );
        let miscounted = whole.replace("count\t2", "count\t1");
        assert!(
            parse_meta_batch(&miscounted, &ids).is_err(),
            "a wrong count"
        );
        let empty = "meta-batch-v1\ncount\t0\ncomplete\n";
        assert!(parse_meta_batch(empty, &ids).is_err(), "no progress");
        let extra = meta_frame(&[a.as_str()]);
        assert!(
            parse_meta_batch(&extra, std::slice::from_ref(&b)).is_err(),
            "a record nobody asked for"
        );
    }

    #[test]
    fn a_meta_record_for_another_job_is_corrupt() {
        let asked = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEA").unwrap();
        let other = "sd-01JTESTTESTTESTTESTTESTTEB";
        let meta =
            parse_meta_record(&follow_host(), &asked, &legacy_meta_json(asked.as_str())).unwrap();
        assert_eq!(meta.job_id, asked);
        let error =
            parse_meta_record(&follow_host(), &asked, &legacy_meta_json(other)).unwrap_err();
        assert!(
            matches!(&error, JobClientError::CorruptMetadata { message, .. }
                if message.contains(other) && message.contains(asked.as_str())),
            "{error:?}"
        );
    }

    /// A FIFO at `meta.json` would block `cat` and `wc` forever, and a
    /// symbolic link would be followed: both reads answer unreadable without
    /// opening either.
    #[cfg(unix)]
    #[test]
    fn a_meta_record_that_is_not_a_regular_file_is_unreadable_unopened() {
        let root = std::env::temp_dir().join(format!("spacedeck-meta-type-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
        let fifo = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEA").unwrap();
        let link = JobId::parse("sd-01JTESTTESTTESTTESTTESTTEB").unwrap();
        let dir = |id: &JobId| std::path::PathBuf::from(state_root.job_dir(id));
        for id in [&fifo, &link] {
            std::fs::create_dir_all(dir(id)).unwrap();
        }
        let made = std::process::Command::new("mkfifo")
            .arg(dir(&fifo).join("meta.json"))
            .status()
            .unwrap();
        assert!(made.success());
        let target = root.join("elsewhere.json");
        std::fs::write(&target, legacy_meta_json(link.as_str())).unwrap();
        std::os::unix::fs::symlink(&target, dir(&link).join("meta.json")).unwrap();

        let run = |script: String| {
            let mut child = std::process::Command::new("sh")
                .args(["-c", &script])
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while child.try_wait().unwrap().is_none() {
                if std::time::Instant::now() > deadline {
                    let _ = child.kill();
                    panic!("the read blocked on a non-regular meta.json");
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            child.wait_with_output().unwrap()
        };
        for id in [&fifo, &link] {
            let single = run(meta_read_script(&state_root, id));
            assert_eq!(
                single.status.code(),
                Some(META_UNREADABLE_EXIT),
                "{single:?}"
            );
            assert!(single.stdout.is_empty(), "{single:?}");
            assert!(
                String::from_utf8_lossy(&single.stderr).contains("not a regular file"),
                "{single:?}"
            );
        }
        let ids = [fifo.clone(), link.clone()];
        let batch = run(meta_batch_read_script(&state_root, &ids));
        assert!(batch.status.success(), "{batch:?}");
        let records = parse_meta_batch(&String::from_utf8(batch.stdout).unwrap(), &ids).unwrap();
        let kind = MetaRecord::Unreadable("meta.json is not a regular file");
        assert_eq!(records, vec![kind.clone(), kind]);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// The batched read under the real `/bin/sh` classifies every record as
    /// the single read does, carries any bytes through its frame, reports a
    /// record too large to share the frame, and stops once its budget is spent.
    #[cfg(unix)]
    #[test]
    fn meta_batch_read_script_frames_each_record_like_the_single_read() {
        use std::os::unix::fs::PermissionsExt;
        let root =
            std::env::temp_dir().join(format!("spacedeck-meta-batch-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
        let id = |tail: &str| JobId::parse(&format!("sd-01JTESTTESTTESTTESTTESTTE{tail}")).unwrap();
        let (present, absent, locked, blocked) = (id("A"), id("B"), id("C"), id("D"));
        let (big1, big2, after, huge) = (id("E"), id("F"), id("G"), id("H"));
        let dir = |id: &JobId| std::path::PathBuf::from(state_root.job_dir(id));
        for id in [&present, &locked, &big1, &big2, &after, &huge] {
            std::fs::create_dir_all(dir(id)).unwrap();
        }
        // Content that would forge frames, or the old absence marker, if it
        // were carried raw; plus bytes that are not UTF-8.
        let mut tricky =
            format!("{META_ABSENT_MARKER}\ncount\t0\ncomplete\nrecord\t{absent}\tabsent\n")
                .into_bytes();
        tricky.extend_from_slice(&[0xff, 0x00, b'\n']);
        std::fs::write(dir(&present).join("meta.json"), &tricky).unwrap();
        std::fs::write(dir(&locked).join("meta.json"), "{}").unwrap();
        std::fs::set_permissions(
            dir(&locked).join("meta.json"),
            std::fs::Permissions::from_mode(0o000),
        )
        .unwrap();
        std::fs::write(dir(&blocked), "not a directory").unwrap();
        // 1.2 MiB raw is 1.6 MiB encoded: under the per-record limit, and two
        // of them are over the budget.
        let big = vec![b'x'; 1_200 * 1024];
        std::fs::write(dir(&big1).join("meta.json"), &big).unwrap();
        std::fs::write(dir(&big2).join("meta.json"), &big).unwrap();
        std::fs::write(dir(&after).join("meta.json"), "{}").unwrap();
        std::fs::write(dir(&huge).join("meta.json"), vec![b'y'; 1_700 * 1024]).unwrap();

        let run = |ids: &[JobId]| {
            let output = std::process::Command::new("sh")
                .args(["-c", &meta_batch_read_script(&state_root, ids)])
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            parse_meta_batch(&String::from_utf8(output.stdout).unwrap(), ids).unwrap()
        };
        let records = run(&[
            present.clone(),
            absent.clone(),
            locked.clone(),
            blocked.clone(),
            huge.clone(),
        ]);
        // What the single read's stdout would have been, decoded the same way.
        let single = std::process::Command::new("sh")
            .args(["-c", &meta_read_script(&state_root, &present)])
            .output()
            .unwrap();
        assert!(single.status.success(), "{single:?}");
        assert_eq!(
            records[0],
            MetaRecord::Present(String::from_utf8_lossy(&single.stdout).into_owned())
        );
        assert_eq!(records[1], MetaRecord::Absent);
        // Root reads a mode-000 file; the classification then is `present`.
        let root_user = std::fs::read(dir(&locked).join("meta.json")).is_ok();
        if !root_user {
            assert!(
                matches!(records[2], MetaRecord::Unreadable(_)),
                "{records:?}"
            );
        }
        assert!(
            matches!(records[3], MetaRecord::Unreadable(_)),
            "{records:?}"
        );
        assert_eq!(records[4], MetaRecord::Large);
        assert_eq!(records.len(), 5);

        // Two 1.6 MiB records do not share one 2 MiB answer.
        let budgeted = run(&[big1.clone(), big2.clone(), after.clone()]);
        assert_eq!(budgeted.len(), 1, "the batch did not stop at its budget");
        let rest = run(&[big2.clone(), after.clone()]);
        assert_eq!(rest.len(), 2, "{rest:?}");
        assert_eq!(rest[1], MetaRecord::Present("{}".to_owned()));

        assert_an_unsearchable_ancestor_is_not_absence(&root, &state_root, &present, &absent);
        assert_eq!(run(std::slice::from_ref(&absent)), vec![MetaRecord::Absent]);

        std::fs::set_permissions(
            dir(&locked).join("meta.json"),
            std::fs::Permissions::from_mode(0o600),
        )
        .unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A directory above the state root that cannot be searched hides every
    /// record below it from `[ -e ]`. Both reads walk from `/`, so a record
    /// that is there and one that is not are both unreadable, never absent.
    #[cfg(unix)]
    fn assert_an_unsearchable_ancestor_is_not_absence(
        ancestor: &std::path::Path,
        state_root: &StateRoot,
        present: &JobId,
        absent: &JobId,
    ) {
        use std::os::unix::fs::PermissionsExt;
        let ids = [present.clone(), absent.clone()];
        std::fs::set_permissions(ancestor, std::fs::Permissions::from_mode(0o600)).unwrap();
        let root_user = std::fs::metadata(state_root.path()).is_ok();
        let batch = std::process::Command::new("sh")
            .args(["-c", &meta_batch_read_script(state_root, &ids)])
            .output()
            .unwrap();
        let singles = ids.each_ref().map(|id| {
            std::process::Command::new("sh")
                .args(["-c", &meta_read_script(state_root, id)])
                .output()
                .unwrap()
        });
        std::fs::set_permissions(ancestor, std::fs::Permissions::from_mode(0o700)).unwrap();
        if root_user {
            return;
        }
        assert!(batch.status.success(), "{batch:?}");
        let hidden = parse_meta_batch(&String::from_utf8(batch.stdout).unwrap(), &ids).unwrap();
        let search = MetaRecord::Unreadable("a directory on its path cannot be searched");
        assert_eq!(hidden, vec![search.clone(), search], "{hidden:?}");
        for single in singles {
            assert_eq!(
                single.status.code(),
                Some(META_UNREADABLE_EXIT),
                "{single:?}"
            );
            assert!(single.stdout.is_empty(), "{single:?}");
            let stderr = String::from_utf8_lossy(&single.stderr);
            assert!(stderr.contains("cannot be searched"), "{single:?}");
            assert!(!stderr.contains(META_ABSENT_MARKER), "{single:?}");
        }
    }

    /// Base64 encodes 3 bytes as 4, with no line breaks once stripped.
    fn encoded_len(raw: usize) -> usize {
        raw.div_ceil(3) * 4
    }

    /// The bytes one `present` record adds to a batch answer.
    fn present_frame_len(id: &JobId, raw: usize) -> usize {
        "record\t".len() + id.as_str().len() + "\tpresent\t".len() + encoded_len(raw) + 1
    }

    /// The bytes every batch answer spends outside its records.
    fn batch_envelope_len(ids: usize) -> usize {
        "meta-batch-v1\n".len() + format!("count\t{ids}\ncomplete\n").len()
    }

    /// The batched read's own shell, with `base64` replaced by a shim that
    /// logs each run before handing over to the real one.
    #[cfg(unix)]
    fn run_meta_batch_counting_encodes(
        state_root: &StateRoot,
        ids: &[JobId],
        shim: &std::path::Path,
    ) -> (String, usize) {
        let bin = shim.join("bin");
        let log = shim.join("encodes");
        std::fs::create_dir_all(&bin).unwrap();
        let _ = std::fs::remove_file(&log);
        let path = std::env::var("PATH").unwrap_or_default();
        crate::test_exec::install_executable(
            bin.join("base64"),
            format!(
                "#!/bin/sh\nprintf 'x\\n' >>{log}\nPATH={path}\nexec base64 \"$@\"\n",
                log = crate::render::sh_quote(log.to_str().unwrap()),
                path = crate::render::sh_quote(&path),
            ),
        );
        let output = std::process::Command::new("sh")
            .args(["-c", &meta_batch_read_script(state_root, ids)])
            .env("PATH", format!("{}:{path}", bin.display()))
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let encodes = std::fs::read_to_string(&log)
            .map(|text| text.lines().count())
            .unwrap_or(0);
        (String::from_utf8(output.stdout).unwrap(), encodes)
    }

    /// A record too large to share an answer is reported `large` from its
    /// size alone. Encoding it first would hold the whole file, a third
    /// larger, in one target shell variable before the limit was checked.
    #[cfg(unix)]
    #[test]
    fn meta_batch_read_script_answers_an_oversized_record_without_encoding_it() {
        let root =
            std::env::temp_dir().join(format!("spacedeck-meta-large-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
        let id = |tail: &str| JobId::parse(&format!("sd-01JTESTTESTTESTTESTTESTTE{tail}")).unwrap();
        let (small, huge) = (id("A"), id("B"));
        for id in [&small, &huge] {
            std::fs::create_dir_all(state_root.job_dir(id)).unwrap();
        }
        std::fs::write(format!("{}/meta.json", state_root.job_dir(&small)), "{}").unwrap();
        // Sparse: 64 MiB on paper, nothing on disk.
        std::fs::File::create(format!("{}/meta.json", state_root.job_dir(&huge)))
            .unwrap()
            .set_len(64 << 20)
            .unwrap();
        let shim = root.join("shim");

        let ids = [huge.clone()];
        let (out, encodes) = run_meta_batch_counting_encodes(&state_root, &ids, &shim);
        assert_eq!(
            parse_meta_batch(&out, &ids).unwrap(),
            vec![MetaRecord::Large]
        );
        assert_eq!(
            encodes, 0,
            "an oversized record was encoded before its check"
        );

        let ids = [small.clone(), huge.clone()];
        let (out, encodes) = run_meta_batch_counting_encodes(&state_root, &ids, &shim);
        assert_eq!(
            parse_meta_batch(&out, &ids).unwrap(),
            vec![MetaRecord::Present("{}".to_owned()), MetaRecord::Large]
        );
        assert_eq!(encodes, 1, "only the small record is encoded");
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A record that grows between its size check and its encoding is read
    /// only as far as its measured size allows: past that it is `large`, and
    /// never a truncated copy passed off as the record.
    #[cfg(unix)]
    #[test]
    fn meta_batch_read_script_answers_a_record_that_grew_after_its_size_check() {
        let root = std::env::temp_dir().join(format!("spacedeck-meta-grew-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
        let id = |tail: &str| JobId::parse(&format!("sd-01JTESTTESTTESTTESTTESTTE{tail}")).unwrap();
        let (padded, grown) = (id("A"), id("B"));
        for id in [&padded, &grown] {
            std::fs::create_dir_all(state_root.job_dir(id)).unwrap();
        }
        // Both measured at 4 bytes, whose 8 encoded characters carry up to 6.
        std::fs::write(
            format!("{}/meta.json", state_root.job_dir(&padded)),
            "[1,2]",
        )
        .unwrap();
        std::fs::write(
            format!("{}/meta.json", state_root.job_dir(&grown)),
            "x".repeat(100),
        )
        .unwrap();
        let bin = root.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        crate::test_exec::install_executable(
            bin.join("wc"),
            "#!/bin/sh\ncat >/dev/null\nprintf '4\\n'\n",
        );
        let path = std::env::var("PATH").unwrap_or_default();
        let ids = [padded, grown];
        let output = std::process::Command::new("sh")
            .args(["-c", &meta_batch_read_script(&state_root, &ids)])
            .env("PATH", format!("{}:{path}", bin.display()))
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(
            parse_meta_batch(&String::from_utf8(output.stdout).unwrap(), &ids).unwrap(),
            vec![MetaRecord::Present("[1,2]".to_owned()), MetaRecord::Large]
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    /// The whole answer, frames and envelope, stays within
    /// [`META_BATCH_BUDGET_BYTES`]: a record is carried when its frame fits
    /// in what is left and left for the next exec when it does not, and one
    /// that cannot fit even alone is `large`.
    #[cfg(unix)]
    #[test]
    fn meta_batch_read_script_never_exceeds_its_budget() {
        let root =
            std::env::temp_dir().join(format!("spacedeck-meta-budget-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let state_root = StateRoot::under(root.to_str().unwrap(), "machine-a");
        let id = |tail: &str| JobId::parse(&format!("sd-01JTESTTESTTESTTESTTESTTE{tail}")).unwrap();
        let (first, second) = (id("A"), id("B"));
        for id in [&first, &second] {
            std::fs::create_dir_all(state_root.job_dir(id)).unwrap();
        }
        let write = |id: &JobId, raw: usize| {
            std::fs::write(
                format!("{}/meta.json", state_root.job_dir(id)),
                vec![b'z'; raw],
            )
            .unwrap();
        };
        let run = |ids: &[JobId]| {
            let output = std::process::Command::new("sh")
                .args(["-c", &meta_batch_read_script(&state_root, ids)])
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            assert!(
                output.stdout.len() <= META_BATCH_BUDGET_BYTES,
                "{} bytes over a {META_BATCH_BUDGET_BYTES}-byte budget",
                output.stdout.len()
            );
            (
                output.stdout.len(),
                parse_meta_batch(&String::from_utf8(output.stdout).unwrap(), ids).unwrap(),
            )
        };
        // The largest raw size whose frame fits in `room` bytes; one byte more
        // adds four encoded bytes and does not fit.
        let largest_fitting = |id: &JobId, room: usize| {
            let overhead = present_frame_len(id, 0);
            (room - overhead) / 4 * 3
        };

        // One record alone: present up to the last byte of the budget, then
        // large.
        let alone = [first.clone()];
        let raw = largest_fitting(&first, META_BATCH_BUDGET_BYTES - batch_envelope_len(1));
        write(&first, raw);
        let (len, records) = run(&alone);
        assert!(matches!(records[..], [MetaRecord::Present(_)]), "{len}");
        assert_eq!(len, batch_envelope_len(1) + present_frame_len(&first, raw));
        write(&first, raw + 1);
        assert_eq!(run(&alone).1, vec![MetaRecord::Large]);

        // Two records: the second is carried while its frame fits in what the
        // first left, and stopped before when it does not.
        let pair = [first.clone(), second.clone()];
        let first_raw = 900 * 1024;
        write(&first, first_raw);
        let left =
            META_BATCH_BUDGET_BYTES - batch_envelope_len(2) - present_frame_len(&first, first_raw);
        let raw = largest_fitting(&second, left);
        write(&second, raw);
        let (len, records) = run(&pair);
        assert_eq!(records.len(), 2, "a frame that fits was left out");
        assert!(len > META_BATCH_BUDGET_BYTES - 4, "{len}");
        write(&second, raw + 1);
        let (_, records) = run(&pair);
        assert_eq!(records.len(), 1, "a frame that does not fit was carried");
        let (_, rest) = run(std::slice::from_ref(&second));
        assert!(matches!(rest[..], [MetaRecord::Present(_)]), "{rest:?}");
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Answers the probe, then replays one fixed outcome for every request.
    struct FixedMetaTransport {
        calls: std::sync::atomic::AtomicUsize,
        answer: crate::transport::ExecOutcome,
    }

    impl Transport for FixedMetaTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let outcome = if call == 0 {
                follow_probe()
            } else {
                self.answer.clone()
            };
            Box::pin(async move { Ok(outcome) })
        }
    }

    /// An empty answer is not an affirmative absence. A read that failed
    /// (`cat` on a record it may not open exits 1 having written nothing), a
    /// decoder that produced no script (`eval ""` exits 0 having done nothing)
    /// and a channel that dropped all leave stdout empty; only the target
    /// saying the record is not there may become `NoSuchJob`, because callers
    /// skip, forget or stop reclaiming a job on that answer.
    #[tokio::test]
    async fn an_empty_meta_answer_is_not_a_missing_job() {
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        for (exit, stderr) in [
            (Some(1), "cat: meta.json: Permission denied"),
            (Some(0), ""),
            (None, ""),
        ] {
            let transport = FixedMetaTransport {
                calls: std::sync::atomic::AtomicUsize::new(0),
                answer: crate::transport::ExecOutcome {
                    exit,
                    stdout: String::new(),
                    stderr: stderr.to_owned(),
                    truncated: false,
                },
            };
            let client = JobClient::new(&transport);
            let error = client.meta(&follow_host(), &id).await.unwrap_err();
            assert!(
                !matches!(error, JobClientError::NoSuchJob { .. }),
                "exit {exit:?} with empty stdout became `NoSuchJob`"
            );
            let reclaim = client.reclaim_lost(&follow_host(), &id).await;
            assert!(
                reclaim.is_err(),
                "exit {exit:?} with empty stdout became a successful reclaim: {reclaim:?}"
            );
        }
    }

    /// Absence is the exit status and the stderr marker together. The marker
    /// on stdout with exit 0 is what `cat` of a record holding that line
    /// prints, and a bare exit 72 is not the read script speaking; neither
    /// may become `NoSuchJob`. Login-shell noise ahead of the marker does not
    /// hide a real absence.
    #[tokio::test]
    async fn meta_absence_is_out_of_band_and_needs_both_halves() {
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let read = |exit: i32, stdout: String, stderr: String| {
            let transport = FixedMetaTransport {
                calls: std::sync::atomic::AtomicUsize::new(0),
                answer: crate::transport::ExecOutcome {
                    exit: Some(exit),
                    stdout,
                    stderr,
                    truncated: false,
                },
            };
            let id = id.clone();
            async move { JobClient::new(&transport).meta(&follow_host(), &id).await }
        };

        let in_band = read(0, format!("{META_ABSENT_MARKER}\n"), String::new()).await;
        assert!(
            matches!(in_band, Err(JobClientError::CorruptMetadata { .. })),
            "a record reading as the marker became {in_band:?}"
        );
        let bare = read(META_ABSENT_EXIT, String::new(), String::new()).await;
        assert!(
            matches!(bare, Err(JobClientError::RemoteFailed { exit: 72, .. })),
            "an exit 72 without the marker became {bare:?}"
        );
        let absent = read(
            META_ABSENT_EXIT,
            String::new(),
            format!("stty: not a tty\n{META_ABSENT_MARKER}\n"),
        )
        .await;
        assert!(
            matches!(absent, Err(JobClientError::NoSuchJob { .. })),
            "a reported absence became {absent:?}"
        );
    }

    fn follow_probe() -> crate::transport::ExecOutcome {
        crate::transport::ExecOutcome {
            exit: Some(0),
            stdout: "\
uname=Linux x86_64
host=edge
sh=yes
setsid=yes
setsid_wait=yes
base64=-d
sha256=sha256sum
proc=yes
machine_id=0ba87995b8474f18aa3247f3398085f8
boot_id=de87c45a-bc60-4ddd-88aa-2cd2a8a15365
home_fstype=ext2/ext3
home_dev=/dev/nvme0n1p2
linger=no
kill_user_processes=false
kill_user_conf=
gpu=none
nproc=8
path=/usr/bin:/bin
home=/home/user
"
            .to_owned(),
            stderr: String::new(),
            truncated: false,
        }
    }

    struct FollowTransport {
        chunks: Vec<Chunk>,
        outcome: Result<crate::transport::ExecOutcome, TransportError>,
    }

    impl Transport for FollowTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            let probe = follow_probe();
            Box::pin(async move { Ok(probe) })
        }

        fn exec_streaming<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
            sender: tokio::sync::mpsc::Sender<Chunk>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            let chunks = self.chunks.clone();
            let outcome = self.outcome.clone();
            Box::pin(async move {
                for chunk in chunks {
                    if sender.send(chunk).await.is_err() {
                        break;
                    }
                }
                outcome
            })
        }
    }

    struct CountingFollowTransport {
        calls: std::sync::atomic::AtomicUsize,
    }

    impl Transport for CountingFollowTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move { Ok(follow_probe()) })
        }

        fn exec_streaming<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
            _sender: tokio::sync::mpsc::Sender<Chunk>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move { Ok(follow_probe()) })
        }
    }

    #[tokio::test]
    async fn zero_byte_log_follow_is_rejected_before_transport() {
        let transport = CountingFollowTransport {
            calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let client = JobClient::new(&transport);
        let (sender, _receiver) = mpsc::channel(1);
        let result = client
            .log_follow(
                &follow_host(),
                &JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
                false,
                0,
                0,
                sender,
            )
            .await;

        let error = result.expect_err("zero-byte streaming limit was accepted");
        assert!(matches!(error, JobClientError::LogFollowZeroBytes));
        assert_eq!(
            crate::contract::ErrorCode::from(&error),
            crate::contract::ErrorCode::InvalidArguments
        );
        assert_eq!(transport.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[test]
    fn finite_log_bounds_keep_zero_and_oversized_read_behavior() {
        assert_eq!(check_log_bound(0), Ok(()));
        assert_eq!(
            check_log_bound(LOG_FOLLOW_CHUNK_BYTES + 1),
            Err(JobClientError::LogReadTooLarge {
                requested: LOG_FOLLOW_CHUNK_BYTES + 1,
                ceiling: LOG_FOLLOW_CHUNK_BYTES,
            })
        );
    }

    #[tokio::test]
    async fn log_follow_decodes_split_frames_and_returns_terminal_summary() {
        let encoded = base64::engine::general_purpose::STANDARD.encode("hello");
        let frame = format!("slice\t3\t5\t0\texited:0\t{encoded}\n");
        let transport = FollowTransport {
            chunks: vec![
                Chunk {
                    stream: crate::contract::Stream::Stdout,
                    text: frame[..11].to_owned(),
                },
                Chunk {
                    stream: crate::contract::Stream::Stdout,
                    text: frame[11..].to_owned(),
                },
            ],
            outcome: Ok(crate::transport::ExecOutcome {
                exit: Some(0),
                stdout: String::new(),
                stderr: String::new(),
                truncated: false,
            }),
        };
        let client = JobClient::new(&transport);
        let (sender, mut receiver) = mpsc::channel(2);
        let report = client
            .log_follow(
                &follow_host(),
                &JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
                false,
                0,
                LOG_FOLLOW_CHUNK_BYTES,
                sender,
            )
            .await
            .unwrap();
        let record = receiver.recv().await.unwrap();
        assert_eq!(record.slice.data, b"hello");
        assert_eq!(record.slice.next_offset, 5);
        assert_eq!(record.slice.generation, 3);
        assert_eq!(record.status, JobStatus::Exited(0));
        assert_eq!(
            report,
            LogFollowReport {
                end: LogFollowEnd::Terminal(JobStatus::Exited(0)),
                next_offset: 5,
                generation: 3,
            }
        );
    }

    struct LongLivedFollowTransport {
        release: std::sync::Arc<tokio::sync::Notify>,
    }

    impl Transport for LongLivedFollowTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            Box::pin(async move { Ok(follow_probe()) })
        }

        fn exec_streaming<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
            sender: tokio::sync::mpsc::Sender<Chunk>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            let release = std::sync::Arc::clone(&self.release);
            Box::pin(async move {
                let encoded = base64::engine::general_purpose::STANDARD.encode("hello");
                sender
                    .send(Chunk {
                        stream: crate::contract::Stream::Stdout,
                        text: format!("slice\t3\t5\t0\trunning\t{encoded}\n"),
                    })
                    .await
                    .unwrap();
                release.notified().await;
                Ok(crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout: String::new(),
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    #[tokio::test]
    async fn log_follow_delivers_records_before_the_long_lived_channel_ends() {
        let release = std::sync::Arc::new(tokio::sync::Notify::new());
        let transport = LongLivedFollowTransport {
            release: std::sync::Arc::clone(&release),
        };
        let client = JobClient::new(&transport);
        let (sender, mut receiver) = mpsc::channel(1);
        let host = follow_host();
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let mut follow =
            Box::pin(client.log_follow(&host, &id, false, 0, LOG_FOLLOW_CHUNK_BYTES, sender));

        let record = tokio::select! {
            result = &mut follow => panic!("follow ended before its channel was released: {result:?}"),
            record = receiver.recv() => record.expect("long-lived follow record"),
        };
        assert_eq!(record.slice.text(), "hello");

        release.notify_waiters();
        let report = follow.await.unwrap();
        assert!(matches!(report.end, LogFollowEnd::Disconnected { .. }));
    }

    #[tokio::test]
    async fn log_follow_reports_disconnect_with_resume_cursor() {
        let encoded = base64::engine::general_purpose::STANDARD.encode("hello");
        let transport = FollowTransport {
            chunks: vec![Chunk {
                stream: crate::contract::Stream::Stdout,
                text: format!("slice\t3\t5\t0\trunning\t{encoded}\n"),
            }],
            outcome: Ok(crate::transport::ExecOutcome {
                exit: None,
                stdout: String::new(),
                stderr: String::new(),
                truncated: false,
            }),
        };
        let client = JobClient::new(&transport);
        let (sender, mut receiver) = mpsc::channel(2);
        let report = client
            .log_follow(
                &follow_host(),
                &JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
                false,
                0,
                LOG_FOLLOW_CHUNK_BYTES,
                sender,
            )
            .await
            .unwrap();
        assert_eq!(receiver.recv().await.unwrap().slice.next_offset, 5);
        assert!(matches!(
            report.end,
            LogFollowEnd::Disconnected { ref reason }
                if reason.contains("without an exit status")
        ));
        assert_eq!(report.next_offset, 5);
        assert_eq!(report.generation, 3);
    }

    #[tokio::test]
    async fn log_follow_rejects_a_truncated_final_frame() {
        let encoded = base64::engine::general_purpose::STANDARD.encode("hello");
        let transport = FollowTransport {
            chunks: vec![Chunk {
                stream: crate::contract::Stream::Stdout,
                text: format!("slice\t3\t5\t0\trunning\t{encoded}"),
            }],
            outcome: Ok(crate::transport::ExecOutcome {
                exit: Some(0),
                stdout: String::new(),
                stderr: String::new(),
                truncated: false,
            }),
        };
        let client = JobClient::new(&transport);
        let (sender, mut receiver) = mpsc::channel(2);
        let error = client
            .log_follow(
                &follow_host(),
                &JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
                false,
                0,
                LOG_FOLLOW_CHUNK_BYTES,
                sender,
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("middle of a frame"));
        assert!(receiver.try_recv().is_err());
    }

    struct ResumeTransport {
        exec_calls: std::sync::atomic::AtomicUsize,
    }

    impl Transport for ResumeTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            let call = self
                .exec_calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Box::pin(async move {
                if call == 0 {
                    return Ok(follow_probe());
                }
                let encoded = base64::engine::general_purpose::STANDARD.encode(" world");
                Ok(crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout: format!("generation=3\nsize=11\ndata={encoded}\n"),
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }

        fn exec_streaming<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
            sender: tokio::sync::mpsc::Sender<Chunk>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            Box::pin(async move {
                let encoded = base64::engine::general_purpose::STANDARD.encode("hello");
                let _ = sender
                    .send(Chunk {
                        stream: crate::contract::Stream::Stdout,
                        text: format!("slice\t3\t11\t0\trunning\t{encoded}\n"),
                    })
                    .await;
                Ok(crate::transport::ExecOutcome {
                    exit: None,
                    stdout: String::new(),
                    stderr: String::new(),
                    truncated: false,
                })
            })
        }
    }

    #[tokio::test]
    async fn log_follow_disconnect_resumes_with_the_reported_offset() {
        let transport = ResumeTransport {
            exec_calls: std::sync::atomic::AtomicUsize::new(0),
        };
        let client = JobClient::new(&transport);
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let (sender, mut receiver) = mpsc::channel(2);
        let report = client
            .log_follow(
                &follow_host(),
                &id,
                false,
                0,
                LOG_FOLLOW_CHUNK_BYTES,
                sender,
            )
            .await
            .unwrap();
        assert_eq!(receiver.recv().await.unwrap().slice.text(), "hello");
        assert_eq!(report.next_offset, 5);

        let resumed = client
            .log(
                &follow_host(),
                &id,
                false,
                report.next_offset,
                LOG_FOLLOW_CHUNK_BYTES,
            )
            .await
            .unwrap();
        assert_eq!(resumed.data, b" world");
        assert_eq!(resumed.next_offset, 11);
        assert_eq!(
            transport
                .exec_calls
                .load(std::sync::atomic::Ordering::Relaxed),
            2,
            "the cached probe plus one bounded fallback read"
        );
    }

    struct DropAwareFollowTransport {
        dropped: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }

    impl Transport for DropAwareFollowTransport {
        fn exec<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            Box::pin(async move { Ok(follow_probe()) })
        }

        fn exec_streaming<'a>(
            &'a self,
            _host: &'a Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
            sender: tokio::sync::mpsc::Sender<Chunk>,
        ) -> crate::transport::BoxFuture<'a, Result<crate::transport::ExecOutcome, TransportError>>
        {
            struct DropMarker(std::sync::Arc<std::sync::atomic::AtomicBool>);
            impl Drop for DropMarker {
                fn drop(&mut self) {
                    self.0.store(true, std::sync::atomic::Ordering::Relaxed);
                }
            }

            let dropped = std::sync::Arc::clone(&self.dropped);
            Box::pin(async move {
                let _marker = DropMarker(dropped);
                let encoded = base64::engine::general_purpose::STANDARD.encode("hello");
                let _ = sender
                    .send(Chunk {
                        stream: crate::contract::Stream::Stdout,
                        text: format!("slice\t3\t5\t0\trunning\t{encoded}\n"),
                    })
                    .await;
                std::future::pending::<Result<crate::transport::ExecOutcome, TransportError>>()
                    .await
            })
        }
    }

    #[tokio::test]
    async fn log_follow_drops_the_transport_when_the_consumer_closes() {
        let dropped = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let transport = DropAwareFollowTransport {
            dropped: std::sync::Arc::clone(&dropped),
        };
        let client = JobClient::new(&transport);
        let (sender, receiver) = mpsc::channel(1);
        drop(receiver);
        let report = client
            .log_follow(
                &follow_host(),
                &JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
                false,
                0,
                LOG_FOLLOW_CHUNK_BYTES,
                sender,
            )
            .await
            .unwrap();
        assert!(matches!(report.end, LogFollowEnd::ConsumerClosed));
        assert!(dropped.load(std::sync::atomic::Ordering::Relaxed));
    }

    #[test]
    fn log_follow_accepts_an_initial_offset_clamped_to_file_end() {
        let mut decoder =
            LogFollowDecoder::new(99, usize::try_from(LOG_FOLLOW_CHUNK_BYTES).unwrap());
        let record = decoder
            .parse_frame("slice\t7\t10\t10\texited:0\t")
            .unwrap()
            .unwrap();
        assert!(record.slice.data.is_empty());
        assert_eq!(record.slice.next_offset, 10);
        assert_eq!(decoder.next_offset(), 10);
    }

    #[test]
    fn log_follow_rejects_a_slice_that_runs_past_the_reported_size() {
        let encoded = base64::engine::general_purpose::STANDARD.encode("hello");
        let mut decoder =
            LogFollowDecoder::new(0, usize::try_from(LOG_FOLLOW_CHUNK_BYTES).unwrap());
        let error = decoder
            .parse_frame(&format!("slice\t7\t4\t0\texited:0\t{encoded}"))
            .unwrap_err();
        assert!(error.to_string().contains("past the reported log size"));
    }

    #[test]
    fn log_follow_resets_the_cursor_when_the_log_generation_changes() {
        let old = base64::engine::general_purpose::STANDARD.encode("old");
        let new = base64::engine::general_purpose::STANDARD.encode("new");
        let mut decoder =
            LogFollowDecoder::new(0, usize::try_from(LOG_FOLLOW_CHUNK_BYTES).unwrap());

        let first = decoder
            .parse_frame(&format!("slice\t1\t3\t0\trunning\t{old}"))
            .unwrap()
            .unwrap();
        assert_eq!(first.slice.data, b"old");
        assert_eq!(first.slice.next_offset, 3);

        let rotated = decoder
            .parse_frame(&format!("slice\t2\t3\t0\trunning\t{new}"))
            .unwrap()
            .unwrap();
        assert_eq!(rotated.slice.data, b"new");
        assert_eq!(rotated.slice.next_offset, 3);
        assert_eq!(rotated.slice.generation, 2);
        assert_eq!(decoder.next_offset(), 3);
    }

    #[test]
    fn log_follow_script_keeps_cursor_and_protocol_bounded() {
        let root = StateRoot::under("/state", "machine-a");
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let script = log_follow_script(&root, &id, false, 0, LOG_FOLLOW_CHUNK_BYTES);
        assert!(script.contains("while :; do"), "{script}");
        assert!(script.contains("tail -c +$((SD_O + 1))"), "{script}");
        assert!(script.contains("head -c \"$SD_R\""), "{script}");
        assert!(
            script.contains("slice\\t%s\\t%s\\t%s\\t%s\\t%s"),
            "{script}"
        );
        assert!(script.contains("LC_ALL=C sort"), "{script}");
        assert!(script.contains("trap 'rm -f"), "{script}");
    }

    /// A job that appends between the follow script's size sample and its
    /// read must not put bytes past the frame's size into it, which the
    /// decoder refuses, ending the follow.
    #[cfg(unix)]
    #[test]
    fn log_follow_frames_stop_at_the_size_they_report() {
        use std::process::Command;

        let base =
            std::env::temp_dir().join(format!("spacedeck-log-follow-grows-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let root = StateRoot::under(&base.join("state").to_string_lossy(), "machine-a");
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let directory = std::path::PathBuf::from(root.job_dir(&id));
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("stdout.log"), b"hello").unwrap();
        std::fs::write(directory.join("log_generation"), b"3\n").unwrap();
        std::fs::write(directory.join("status"), b"exited:0\n").unwrap();
        let bin = base.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        crate::test_exec::install_wc_that_grows(&bin, &directory.join("stdout.log"), "EXTRA");

        let script = log_follow_script(&root, &id, false, 0, LOG_FOLLOW_CHUNK_BYTES);
        let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
        let output = Command::new("sh")
            .arg("-c")
            .arg(&script)
            .env("PATH", path)
            .output()
            .unwrap();
        let _ = std::fs::remove_dir_all(&base);

        assert!(output.status.success(), "{output:?}");
        let stdout = std::str::from_utf8(&output.stdout).unwrap();
        assert_eq!(
            stdout.lines().next(),
            Some("slice\t3\t5\t0\texited:0\taGVsbG8="),
            "{stdout}"
        );
    }

    /// The watcher bumps the generation, then trims. A frame read across the
    /// trim must not reach the client: it would label bytes from either side
    /// with one generation, and the cursor would resume inside the new file.
    #[cfg(unix)]
    #[test]
    fn log_follow_frames_never_straddle_a_trim() {
        use std::process::Command;

        let base =
            std::env::temp_dir().join(format!("spacedeck-log-follow-trim-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let root = StateRoot::under(&base.join("state").to_string_lossy(), "machine-a");
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let directory = std::path::PathBuf::from(root.job_dir(&id));
        std::fs::create_dir_all(&directory).unwrap();
        let log = directory.join("stdout.log");
        let generation = directory.join("log_generation");
        std::fs::write(directory.join("status"), b"exited:0\n").unwrap();
        let script = log_follow_script(&root, &id, false, 0, LOG_FOLLOW_CHUNK_BYTES);

        // A trim already in progress: marked, generation bumped, bytes not yet
        // in place.
        std::fs::write(&log, b"old-head|kept").unwrap();
        std::fs::write(&generation, b"4\n").unwrap();
        std::fs::write(directory.join("log_trimming"), b"").unwrap();
        // The watcher finishes on the follower's first `sleep`, which it
        // reaches only by seeing the marker.
        let waiting = base.join("waiting");
        std::fs::create_dir_all(&waiting).unwrap();
        crate::test_exec::install_then_once(
            &waiting,
            "sleep",
            &format!(
                "printf kept >{}; rm -f {}",
                crate::render::sh_quote(&log.to_string_lossy()),
                crate::render::sh_quote(&directory.join("log_trimming").to_string_lossy()),
            ),
        );
        let path = format!("{}:{}", waiting.display(), std::env::var("PATH").unwrap());
        let waited = Command::new("sh")
            .arg("-c")
            .arg(&script)
            .env("PATH", path)
            .output()
            .unwrap();

        // A trim that starts after the marker check, during the read.
        std::fs::write(&log, b"old-head|kept").unwrap();
        std::fs::write(&generation, b"3\n").unwrap();
        let bin = base.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        crate::test_exec::install_then_once(
            &bin,
            "wc",
            &format!(
                "printf 4 >{}; printf kept >{}",
                crate::render::sh_quote(&generation.to_string_lossy()),
                crate::render::sh_quote(&log.to_string_lossy()),
            ),
        );
        let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
        let moved = Command::new("sh")
            .arg("-c")
            .arg(&script)
            .env("PATH", path)
            .output()
            .unwrap();
        let _ = std::fs::remove_dir_all(&base);

        for output in [waited, moved] {
            assert!(output.status.success(), "{output:?}");
            let stdout = std::str::from_utf8(&output.stdout).unwrap();
            assert_eq!(
                stdout.lines().collect::<Vec<_>>(),
                ["slice\t4\t4\t0\texited:0\ta2VwdA=="],
                "{stdout}"
            );
        }
    }

    /// An offset past the end of a running job's log is clamped to the end.
    /// The follow must report that clamp before any appended bytes, since the
    /// decoder adopts a lower cursor only from an empty first frame.
    #[cfg(unix)]
    #[test]
    fn a_follow_clamped_to_the_end_reports_it_before_new_bytes() {
        use std::io::BufRead as _;
        use std::process::{Command, Stdio};

        // The follow never ends while the job runs; stop it however the
        // assertions below leave.
        struct Follow(std::process::Child, std::path::PathBuf);
        impl Drop for Follow {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
                let _ = std::fs::remove_dir_all(&self.1);
            }
        }

        let base = std::env::temp_dir().join(format!(
            "spacedeck-log-follow-clamped-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let root = StateRoot::under(&base.join("state").to_string_lossy(), "machine-a");
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let directory = std::path::PathBuf::from(root.job_dir(&id));
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("stdout.log"), b"hello").unwrap();
        std::fs::write(directory.join("log_generation"), b"3\n").unwrap();
        std::fs::write(directory.join("status"), b"running\n").unwrap();
        let bin = base.join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        crate::test_exec::install_wc_that_grows(&bin, &directory.join("stdout.log"), "EXTRA");

        let script = log_follow_script(&root, &id, false, 99, LOG_FOLLOW_CHUNK_BYTES);
        let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
        let mut follow = Follow(
            Command::new("sh")
                .arg("-c")
                .arg(&script)
                .env("PATH", path)
                .stdout(Stdio::piped())
                .spawn()
                .unwrap(),
            base,
        );
        let mut lines = std::io::BufReader::new(follow.0.stdout.take().unwrap()).lines();

        let mut decoder =
            LogFollowDecoder::new(99, usize::try_from(LOG_FOLLOW_CHUNK_BYTES).unwrap());
        let first = lines.next().unwrap().unwrap();
        let caught_up = decoder.parse_frame(&first).unwrap().unwrap();
        assert!(caught_up.slice.data.is_empty(), "{first}");
        assert_eq!(decoder.next_offset(), 5);
        let second = lines.next().unwrap().unwrap();
        let appended = decoder.parse_frame(&second).unwrap().unwrap();
        assert_eq!(appended.slice.data, b"EXTRA", "{second}");
        assert_eq!(decoder.next_offset(), 10);
    }

    #[test]
    fn log_follow_script_reads_real_sizes_and_cleans_its_scratch_files() {
        use std::process::Command;

        let base = std::env::temp_dir().join(format!(
            "spacedeck-log-follow-script-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let root = StateRoot::under(&base.to_string_lossy(), "machine-a");
        let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap();
        let directory = root.job_dir(&id);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(format!("{directory}/stdout.log"), b"hello").unwrap();
        std::fs::write(format!("{directory}/log_generation"), b"3\n").unwrap();
        std::fs::write(format!("{directory}/status"), b"exited:0\n").unwrap();

        let script = log_follow_script(&root, &id, false, 0, LOG_FOLLOW_CHUNK_BYTES);
        let output = Command::new("sh").arg("-c").arg(&script).output().unwrap();
        let _ = std::fs::remove_dir_all(&base);

        assert!(output.status.success(), "{output:?}");
        let stdout = std::str::from_utf8(&output.stdout).unwrap();
        assert_eq!(
            stdout, "slice\t3\t5\t0\texited:0\taGVsbG8=\n",
            "the target script must preserve wc's padded size and payload"
        );
        assert!(output.stderr.is_empty(), "{output:?}");
    }
}
