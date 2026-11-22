//! The durable run admission fence: member-to-host choices and gang
//! acknowledgements persisted before launch.

use std::future::Future;
use std::pin::Pin;

use crate::inventory::Host;
use crate::job::JobStatus;
use crate::jobs::{
    GangAcknowledgementSink, GangRankAcknowledgement, JobClient, JobClientError, SubmitOrigin,
};

use super::{
    JobOutcome, MatrixAdmission, RunGangAcknowledgementSink, RunMatrixAdmission,
    SubmissionRecordValidation, SubmitError, record,
};
use crate::job::{JobMeta, JobObservation};
use crate::manifest::ManifestKind;
use crate::ring;
use crate::run::{RunPermit, RunPermitState, RunRecord, RunReleaseEvidence, RunReserveResult};
use crate::token::{SubmissionRecord, TokenAuthority, TokenIdentity, TokenOwner};
use crate::transport::BoxFuture;

impl GangAcknowledgementSink for RunGangAcknowledgementSink<'_, '_, '_, '_> {
    fn acknowledged(
        &mut self,
        acknowledgement: GangRankAcknowledgement,
    ) -> BoxFuture<'_, Result<(), JobClientError>> {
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
                    placed_at_unix_ms: ring::now_unix_ms(),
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
            if let Err(error) = record::store_run_submission_progress(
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

pub(super) fn run_reservation_matches_candidate(
    result: &RunReserveResult,
    candidate: &str,
) -> bool {
    match result {
        RunReserveResult::Acquired { permit } | RunReserveResult::ExistingIdentical { permit } => {
            permit.host == candidate && permit.state != RunPermitState::Released
        }
        RunReserveResult::Full { .. } | RunReserveResult::Conflict => false,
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
        let candidate_hosts: Vec<_> = self
            .record
            .candidates
            .iter()
            .map(|candidate| candidate.name.clone())
            .collect();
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
                    *submission = reread_run_submission_record(
                        self.client,
                        self.authority,
                        self.inventory,
                        self.record,
                        (identity, owner),
                        "submission record disappeared during admission CAS",
                    )
                    .await?;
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
                    record::validate_submission_record(&SubmissionRecordValidation {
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

    pub(super) async fn reserve_gang(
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

impl RunMatrixAdmission<'_, '_, '_> {
    /// Rereads the authoritative run record once per admission after a
    /// `Full` answer, returning whether a fresh record was adopted.
    async fn refresh_once_after_full(
        &mut self,
        refreshed: &mut bool,
        expected: &RunRecord,
    ) -> bool {
        if *refreshed {
            return false;
        }
        *refreshed = true;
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
                true
            }
            Err(_) => false,
        }
    }

    /// Admits a member whose identical permit already exists, unless another
    /// writer pinned it to a different host.
    async fn admit_existing(
        &mut self,
        permit: RunPermit,
        member_id: &str,
        host: &str,
    ) -> Result<bool, JobClientError> {
        // Another writer may have won a different host while
        // this round was probing. Defer so the next round
        // observes the winning pin and rebuilds the request
        // there; never submit the stale proposal.
        if !run_reservation_matches_candidate(&RunReserveResult::ExistingIdentical { permit }, host)
        {
            return Ok(false);
        }
        self.persist_submission_admission(member_id, host).await?;
        Ok(true)
    }

    /// Publishes `next` over `expected` by CAS, returning whether it was
    /// stored; a conflict adopts the reread record instead.
    async fn store_run_cas(
        &mut self,
        expected: &RunRecord,
        next: RunRecord,
    ) -> Result<bool, JobClientError> {
        match self
            .client
            .compare_exchange_run_with_authority(
                Some(self.authority),
                self.inventory,
                &expected.manifest_id,
                &expected.run_id,
                expected,
                &next,
            )
            .await
        {
            Ok(()) => {
                *self.record = next;
                Ok(true)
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
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    /// Whether `expected` already holds this member's permit released, after
    /// requiring the permit to name the acknowledged host.
    fn permit_already_released(
        &self,
        expected: &RunRecord,
        member_id: &str,
        job_id: &str,
        host: &str,
    ) -> Result<bool, JobClientError> {
        let Some(permit) = expected
            .permits
            .iter()
            .find(|permit| permit.member_id == member_id && permit.job_id == job_id)
        else {
            return Ok(false);
        };
        if permit.host != host {
            return Err(JobClientError::RunSidecarProtocol {
                host: self.authority.locator.clone(),
                message: "run permit host differs from the acknowledged target".to_owned(),
            });
        }
        Ok(permit.state == RunPermitState::Released)
    }

    /// One reservation round of [`MatrixAdmission::admit`]: the admission
    /// answer, or `None` when the round must be retried on a fresher record.
    async fn admit_round(
        &mut self,
        member_id: &str,
        job_id: &str,
        host: &str,
        refreshed_after_full: &mut bool,
    ) -> Result<Option<bool>, JobClientError> {
        let expected = self.record.clone();
        let mut next = expected.clone();
        let reservation = next
            .reserve_member(member_id, job_id, host, self.caller_cap)
            .map_err(|error| JobClientError::RunSidecarProtocol {
                host: self.authority.locator.clone(),
                message: error.to_string(),
            })?;
        match reservation {
            RunReserveResult::Full { .. } => {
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
                let refreshed = self
                    .refresh_once_after_full(refreshed_after_full, &expected)
                    .await;
                return Ok((!refreshed).then_some(false));
            }
            RunReserveResult::Conflict => {
                return Err(JobClientError::RunSidecarProtocol {
                    host: self.authority.locator.clone(),
                    message: format!("member {member_id:?} has a conflicting run permit"),
                });
            }
            RunReserveResult::ExistingIdentical { permit } => {
                return self.admit_existing(permit, member_id, host).await.map(Some);
            }
            RunReserveResult::Acquired { .. } => {}
        }
        if self.store_run_cas(&expected, next).await? {
            self.persist_submission_admission(member_id, host).await?;
            return Ok(Some(true));
        }
        Ok(None)
    }

    /// One round of [`MatrixAdmission::submitted`], returning whether the
    /// submission was recorded or the round must be retried.
    async fn submitted_round(
        &mut self,
        member_id: &str,
        job_id: &str,
        host: &str,
    ) -> Result<bool, JobClientError> {
        let expected = self.record.clone();
        if self.permit_already_released(&expected, member_id, job_id, host)? {
            self.persist_submission_progress(member_id, host).await?;
            return Ok(true);
        }
        let mut next = expected.clone();
        next.mark_submitted(member_id, job_id).map_err(|error| {
            JobClientError::RunSidecarProtocol {
                host: self.authority.locator.clone(),
                message: error.to_string(),
            }
        })?;
        if next == expected || self.store_run_cas(&expected, next).await? {
            self.persist_submission_progress(member_id, host).await?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Records the member's admission and then its launch in the submission
    /// record.
    async fn persist_submission_progress(
        &mut self,
        member_id: &str,
        host: &str,
    ) -> Result<(), JobClientError> {
        self.persist_submission_admission(member_id, host).await?;
        self.persist_submission_launch(member_id).await
    }
}

/// Rereads and revalidates a run's submission record after a CAS conflict.
async fn reread_run_submission_record(
    client: &JobClient<'_>,
    authority: &TokenAuthority,
    inventory: &[Host],
    run: &RunRecord,
    (identity, owner): (&TokenIdentity, &TokenOwner),
    vanished: &str,
) -> Result<SubmissionRecord, JobClientError> {
    let fresh = client
        .read_submission_record_with_identity(authority, inventory, identity, owner)
        .await?
        .ok_or_else(|| JobClientError::SubmissionRecordProtocol {
            host: authority.locator.clone(),
            message: vanished.to_owned(),
        })?;
    record::validate_submission_record(&SubmissionRecordValidation {
        record: &fresh,
        submission_id: &run.run_id.to_string(),
        manifest_id: &run.manifest_id,
        kind: run.kind,
        fingerprint: &run.fingerprint,
        options: &run.options,
        members: &run.members,
        owner,
    })
    .map_err(|error| JobClientError::SubmissionRecordProtocol {
        host: authority.locator.clone(),
        message: error.to_string(),
    })?;
    Ok(fresh)
}

impl MatrixAdmission for RunMatrixAdmission<'_, '_, '_> {
    fn holds_permit(&self, job_id: &str) -> bool {
        self.record
            .permits
            .iter()
            .any(|permit| permit.job_id == job_id && permit.state != RunPermitState::Released)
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
                if let Some(admitted) = self
                    .admit_round(&member_id, &job_id, &host, &mut refreshed_after_full)
                    .await?
                {
                    return Ok(admitted);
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
                if self.submitted_round(&member_id, &job_id, &host).await? {
                    return Ok(());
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
        observation: &'a JobObservation,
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
            if permit.state == RunPermitState::Released {
                return Ok(());
            }
            let member_id = permit.member_id.clone();
            for _ in 0..5 {
                let expected = self.record.clone();
                let mut next = expected.clone();
                // A CAS conflict may have advanced the permit from Reserved
                // to Submitted. Bind the same target observation against the
                // newly read record before releasing it.
                let Ok(evidence) = RunReleaseEvidence::from_observation(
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

pub(super) async fn reconcile_submission_progress_from_run(
    client: &JobClient<'_>,
    authority: &TokenAuthority,
    inventory: &[Host],
    run: &mut RunRecord,
    submission: &mut SubmissionRecord,
    identity: &TokenIdentity,
    owner: &TokenOwner,
) -> Result<(), JobClientError> {
    if run.kind != ManifestKind::Matrix {
        return Ok(());
    }
    let launched: Vec<_> = run
        .permits
        .iter()
        .filter(|permit| {
            matches!(
                permit.state,
                RunPermitState::Submitted | RunPermitState::Released
            )
        })
        .map(|permit| (permit.member_id.clone(), permit.host.clone()))
        .collect();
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

pub(super) async fn reconcile_reserved_submission_progress(
    admission: &mut RunMatrixAdmission<'_, '_, '_>,
    existing: &[(String, JobMeta, JobStatus)],
) -> Result<(), JobClientError> {
    let reserved: Vec<_> = admission
        .record
        .permits
        .iter()
        .filter(|permit| permit.state == RunPermitState::Reserved)
        .map(|permit| {
            (
                permit.member_id.clone(),
                permit.job_id.clone(),
                permit.host.clone(),
            )
        })
        .collect();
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
