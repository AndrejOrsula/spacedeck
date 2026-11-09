//! Error helpers for job client failures.

use super::GangRankAcknowledgement;
use super::model::GangAcknowledgementDisplay;
use crate::launch;
use crate::transport::TransportError;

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
    /// A stored-manifest read answered neither "absent" nor a decodable copy.
    #[error("manifest read on {host} returned an invalid answer: {message}")]
    ManifestReadProtocol {
        /// Inventory name of the host read.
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
    /// Shared home directories can merge host state. The probe checks
    /// `/etc/machine-id`, the D-Bus copy, then `uname -n`; read-only verbs
    /// remain available.
    #[error(
        "host {host} reports no stable machine id (/etc/machine-id, the D-Bus copy and \
         `uname -n` all came back empty), so its job state root cannot be scoped to it. \
         Run, ping, status and sync still work here"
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
    /// An admitted gang rank's host is outside its window or reserved
    /// now, so the whole gang is refused before this attempt submits
    /// any rank.
    ///
    /// The gang is all-or-nothing: no rank is skipped and none is re-placed.
    /// Run permits it already holds are kept, because a released permit is a
    /// no-relaunch tombstone; a retry with the same token once the
    /// host opens re-enters them under the same rank job IDs.
    #[error(
        "gang rank {rank} cannot start on {host}: {reason}; this attempt launched no rank, and \
         any reservation it holds is kept for a retry with the same token"
    )]
    GangHostClosed {
        /// The first admitted rank whose host is closed.
        rank: u32,
        /// Inventory name of that rank's host.
        host: String,
        /// Why the host takes no new work now.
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
                | crate::session::SessionError::EmptyName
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
            | Self::ManifestReadProtocol { host, .. }
            | Self::RunSidecarUnavailable { host, .. }
            | Self::RunSidecarProtocol { host, .. }
            | Self::RunRecordConflict { host, .. }
            | Self::JobsDegraded { host, .. }
            | Self::JobsUnsupported { host, .. }
            | Self::MemoryLimitUnavailable { host }
            | Self::NoMachineId { host }
            | Self::IdentityMismatch { host, .. }
            | Self::GangHostClosed { host, .. }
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
