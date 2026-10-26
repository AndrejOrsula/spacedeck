//! Mutable state and admission seams shared by scheduling operations.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

use super::{DrainObserver, DrainReport, JobOutcome, Release};
use crate::inventory::Host;
use crate::job::{JobId, JobStatus};
use crate::jobs::{JobClient, JobClientError};
use crate::manifest::PlannedJob;

/// The moving parts of one drain, kept together so the round functions can be
/// read on their own.
pub(super) struct DrainState<'a> {
    pub(super) queue: std::collections::VecDeque<&'a PlannedJob>,
    pub(super) in_flight: BTreeMap<JobId, JobOutcome>,
    pub(super) earlier: BTreeMap<(String, JobId), EarlierJob>,
    pub(super) terminal_holds: BTreeMap<JobId, JobOutcome>,
    /// This drain's finished jobs about to release what they held; one that
    /// stops being about to moves to `terminal_holds` (see [`Release`]).
    pub(super) quiescing: BTreeMap<(String, JobId), u32>,
    pub(super) observation_hosts: Vec<Host>,
    pub(super) coordinated_admission: bool,
    pub(super) report_earlier: bool,
    pub(super) unavailable_observation_rounds: u32,
    pub(super) cursor: usize,
    pub(super) placements: usize,
    pub(super) report: DrainReport,
}

#[derive(Debug, Clone)]
pub(super) struct EarlierJob {
    pub(super) outcome: JobOutcome,
    pub(super) liveness_uncertain: bool,
    /// What it still holds once finished; see [`Release`].
    pub(super) release: Release,
}

impl EarlierJob {
    pub(super) fn holds_capacity(&self) -> bool {
        self.outcome.status.holds_slots()
            || self.liveness_uncertain
            || self.release != Release::Done
    }

    pub(super) fn needs_observation(&self) -> bool {
        self.liveness_uncertain
            || (self.outcome.status.holds_slots() && !self.outcome.status.is_terminal())
    }

    pub(super) fn update_observation(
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
pub(super) struct EarlierUpdate {
    pub(super) released: bool,
    pub(super) unavailable: bool,
}

impl DrainState<'_> {
    pub(super) fn capacity_used(&self) -> usize {
        self.in_flight.len()
            + self.terminal_holds.len()
            + self.quiescing.len()
            + self
                .earlier
                .values()
                .filter(|job| job.holds_capacity())
                .count()
    }

    pub(super) fn has_earlier_observation_work(&self) -> bool {
        ((self.coordinated_admission || !self.queue.is_empty())
            && self.earlier.values().any(EarlierJob::needs_observation))
            || self.awaits_release()
    }

    /// A finished job is watched to quiescence only while queued work waits
    /// on it: with nothing left to admit, the next drain or prune releases
    /// its permit, and a drain that stayed would outlive every job it placed.
    pub(super) fn awaits_release(&self) -> bool {
        !self.queue.is_empty()
            && (!self.quiescing.is_empty()
                || self.earlier.values().any(|job| job.release.is_watching()))
    }

    pub(super) fn has_static_capacity_hold(&self) -> bool {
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
pub(super) trait MatrixAdmission: Send {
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

pub(super) struct RunMatrixAdmission<'client, 'transport, 'record> {
    pub(super) client: &'client JobClient<'transport>,
    pub(super) authority: &'client crate::token::TokenAuthority,
    pub(super) inventory: &'client [Host],
    pub(super) record: &'record mut crate::run::RunRecord,
    pub(super) submission: Option<&'record mut crate::token::SubmissionRecord>,
    pub(super) submission_identity: Option<&'record crate::token::TokenIdentity>,
    pub(super) submission_owner: Option<&'record crate::token::TokenOwner>,
    pub(super) caller_cap: usize,
}

pub(super) struct RunGangAcknowledgementSink<'sink, 'client, 'transport, 'record> {
    pub(super) run_admission: &'sink mut RunMatrixAdmission<'client, 'transport, 'record>,
    pub(super) client: &'sink JobClient<'transport>,
    pub(super) authority: &'sink crate::token::TokenAuthority,
    pub(super) inventory: &'sink [Host],
    pub(super) identity: &'sink crate::token::TokenIdentity,
    pub(super) owner: &'sink crate::token::TokenOwner,
    pub(super) submission: &'sink mut crate::token::SubmissionRecord,
    pub(super) expected_submission: crate::token::SubmissionRecord,
    pub(super) observer: &'sink dyn DrainObserver,
    pub(super) admission: &'sink crate::gang::Admission,
    pub(super) run_id: &'sink crate::run::RunId,
}
