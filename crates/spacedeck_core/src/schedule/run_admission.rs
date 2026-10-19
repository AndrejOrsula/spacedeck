//! The durable run admission fence: member-to-host choices and gang
//! acknowledgements persisted before launch.

use std::future::Future;
use std::pin::Pin;

use crate::inventory::Host;
use crate::job::JobStatus;
use crate::jobs::{
    GangAcknowledgementSink, GangRankAcknowledgement, JobClient, JobClientError, SubmitOrigin,
};

use super::record::{store_run_submission_progress, validate_submission_record};
use super::{
    JobOutcome, MatrixAdmission, RunGangAcknowledgementSink, RunMatrixAdmission,
    SubmissionRecordValidation, SubmitError,
};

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

pub(super) fn run_reservation_matches_candidate(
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

pub(super) async fn reconcile_submission_progress_from_run(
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

pub(super) async fn reconcile_reserved_submission_progress(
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
