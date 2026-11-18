//! Scheduling errors shared by the public API and implementation.

use crate::job::JobId;
use crate::jobs::{JobClientError, ManifestJobs, UnreachableManifestHost, UnreadableJob};
use crate::run::RunId;
use crate::transport::TransportError;
use std::mem;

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
        run_id: RunId,
        /// Refusal detail.
        detail: String,
    },
    /// The caller requested a higher cap than the immutable run cap.
    #[error(
        "coordinated run {run_id:?} has immutable max_parallel {persisted}; requested {requested}"
    )]
    CapIncrease {
        /// Run identity.
        run_id: RunId,
        /// Persisted cap.
        persisted: usize,
        /// Requested cap.
        requested: usize,
    },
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
        run_id: RunId,
        /// Persisted run cap.
        persisted: usize,
        /// New requested ceiling.
        requested: usize,
    },
    /// Durable execution progress is uncertain and must not be replayed.
    #[error("coordinated run {run_id:?} has uncertain execution progress: {detail}")]
    RunProgressUnknown {
        /// Stable run identity.
        run_id: RunId,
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
        run_ids: Vec<RunId>,
    },
    /// An explicit run selector did not match the authority catalog.
    #[error("coordinated run {run_id:?} for manifest {name:?} does not exist")]
    UnknownRun {
        /// Manifest name.
        name: String,
        /// Requested durable run identity.
        run_id: RunId,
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
        run_id: RunId,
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
    /// [`crate::schedule::Resumption::unread_excluded`]; there is no flag that makes the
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
        job_id: JobId,
        /// The first unreadable record's job directory on `host`.
        path: String,
        /// Why the first record could not be read.
        detail: String,
        /// Every unreadable record, the first included, sorted by host name
        /// and then job id. Never empty.
        records: Vec<UnreadableJob>,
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
    pub fn unreachable(name: &str, mut unanswered: Vec<UnreachableManifestHost>) -> Option<Self> {
        if unanswered.is_empty() {
            return None;
        }
        unanswered.sort_by(|a, b| a.host.cmp(&b.host));
        let hosts = unanswered.iter().map(|entry| entry.host.clone()).collect();
        let transport = |error: &JobClientError| match error {
            JobClientError::Transport(transport) => Some(transport.is_retryable()),
            _ => None,
        };
        let retryable = if unanswered
            .iter()
            .all(|entry| transport(&entry.error).is_none())
        {
            None
        } else {
            Some(
                unanswered
                    .iter()
                    .all(|entry| transport(&entry.error) == Some(true)),
            )
        };
        let source = unanswered.swap_remove(0).error;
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
    pub fn incomplete_read(name: &str, read: &mut ManifestJobs) -> Option<Self> {
        if let Some(error) = Self::unreachable(name, mem::take(&mut read.unreachable)) {
            return Some(error);
        }
        let records = mem::take(&mut read.unreadable);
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
impl From<TransportError> for ResumeError {
    fn from(error: TransportError) -> Self {
        Self::Client(JobClientError::Transport(error))
    }
}
