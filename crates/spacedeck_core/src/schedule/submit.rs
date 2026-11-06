//! Submission entry points: claiming, storing and launching a prepared matrix
//! or gang through the run authority, and the fail-closed legacy APIs.

use std::future::Future;

use crate::inventory::Host;
use crate::jobs::{JobClient, JobClientError};

use super::{
    ACTIVE_POLL_INTERVAL, Claimed, DrainObserver, DrainOptions, DrainReport,
    EXTERNAL_CAPACITY_REFRESH_INTERVAL, EarlierJob, GangSubmitReport, InitialRunIdentity,
    MatrixAdmission, Prepared, PreparedGang, PreparedSubmission, PruneFailure,
    RunGangAcknowledgementSink, RunMatrixAdmission, SubmitError, SubmitOptions, SubmitReport,
    Submitted, SubmittedCoordinated, SubmittedSubmission,
};
use super::{drain_loop, record, resume, retry, run_admission};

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
    let fingerprint = record::effective_submission_fingerprint(
        manifest,
        options,
        prepared.kind(),
        &effective_environment,
    )?;
    let token = options.token.as_deref().filter(|token| !token.is_empty());
    if let Some(token) = token {
        let id = crate::run::RunId::parse(record::submission_identity(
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

/// The client clock a submit judges host windows and reservations on: the
/// caller's injected one, or the real clock.
fn submit_now(options: &SubmitOptions) -> jiff::Timestamp {
    options
        .wall_clock
        .map_or_else(jiff::Timestamp::now, |clock| clock())
}

/// Reserves an admitted gang's run permits unless one of its hosts is closed
/// now, judged on a fresh clock: a host already outside its window or
/// reserved is never reserved, whether this admission was just made or
/// a same-token retry stored it earlier.
///
/// # Errors
///
/// [`SubmitError::Client`] carrying [`JobClientError::GangHostClosed`] for a
/// closed rank, before any permit is taken, and whatever the reservation
/// itself returns.
async fn reserve_open_gang(
    run_admission: &mut RunMatrixAdmission<'_, '_, '_>,
    reservations: &[(String, String, String)],
    hosts: &[Host],
    plan: &crate::gang::GangPlan,
    admission: &crate::gang::Admission,
    options: &SubmitOptions,
) -> Result<bool, SubmitError> {
    super::placement::gang_may_start(hosts, plan, admission, submit_now(options))?;
    Ok(run_admission.reserve_gang(reservations).await?)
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

    // Each future owns its host. Borrowing it instead, as the lint suggests,
    // gives the closure a higher-ranked `&Host` argument, and rustc then
    // cannot prove the server's HTTP handlers `Send` (matrix, Rust 1.92).
    #[allow(clippy::redundant_iter_cloned)]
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

/// Legacy claim/store entrypoint retained as a fail-closed compatibility API.
///
/// # Errors
///
/// Always returns [`SubmitError::RunCoordinationRequired`].
// `allow`, not `expect`: clippy takes the `schedule` re-export for a value
// use and does not lint these.
#[allow(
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
// `allow`, not `expect`: clippy takes the `schedule` re-export for a value
// use and does not lint these.
#[allow(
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
// `allow`, not `expect`: clippy takes the `schedule` re-export for a value
// use and does not lint these.
#[allow(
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
    let submit = CoordinatedSubmit {
        client,
        prepared,
        options,
        authority,
        inventory,
        observer,
    };
    let claimed = submit.claim_run().await?;
    let mut open = submit.open_run(claimed).await?;
    submit.run_pre_launch_hook(&mut open, before_launch).await?;
    run_admission::reconcile_submission_progress_from_run(
        client,
        authority,
        inventory,
        &mut open.run,
        &mut open.submission,
        &open.identity,
        &open.owner,
    )
    .await?;
    let mut outcome = submit.place(&mut open).await?;
    let prune_failed = prune_finished_jobs_with_run_authority(
        client,
        prepared.hosts(),
        options.retention_days,
        options.concurrency,
        authority,
        inventory,
    )
    .await;
    attach_prune_failures(&mut outcome, prune_failed);
    Ok(SubmittedCoordinated {
        run_id: open.run_id,
        outcome,
    })
}

/// One coordinated submit's request: what it places, the run authority that
/// coordinates it, the complete inventory and the placement observer.
struct CoordinatedSubmit<'a, 'transport> {
    client: &'a JobClient<'transport>,
    prepared: &'a PreparedSubmission,
    options: &'a SubmitOptions,
    authority: &'a crate::token::TokenAuthority,
    inventory: &'a [Host],
    observer: &'a dyn DrainObserver,
}

/// A submit's run identity once the authority holds its token.
struct ClaimedRun {
    run_id: crate::run::RunId,
    /// The caller's options bound to `run_id`.
    run_options: SubmitOptions,
    effective_environment: crate::env::CapturedEnvironment,
    fingerprint: String,
    /// When the authority first claimed the token.
    created_at_ms: u64,
}

/// A claimed run opened for placement: its sidecar, its durable submission
/// record, and the token identity and owner that guard that record.
struct OpenRun {
    run_id: crate::run::RunId,
    run_options: SubmitOptions,
    effective_environment: crate::env::CapturedEnvironment,
    run: crate::run::RunRecord,
    submission: crate::token::SubmissionRecord,
    identity: crate::token::TokenIdentity,
    owner: crate::token::TokenOwner,
}

impl CoordinatedSubmit<'_, '_> {
    /// Derives the run identity and claims its token at the authority.
    async fn claim_run(&self) -> Result<ClaimedRun, SubmitError> {
        let run_id = submission_run_id(self.prepared, self.options)?;
        let mut run_options = self.options.clone();
        run_options.run_id = Some(run_id.clone());
        let effective_environment =
            crate::env::CapturedEnvironment::capture(&self.options.env_passthrough);
        let fingerprint = record::effective_submission_fingerprint(
            self.prepared.manifest(),
            self.options,
            self.prepared.kind(),
            &effective_environment,
        )?;
        // Validate the configured physical authority root before taking the
        // idempotency claim. The token claim is the first durable mutation.
        self.client
            .measure_run_authority_pin(Some(self.authority), self.inventory)
            .await?;
        let raw_token = raw_submission_token(self.options, &run_id);
        self.refuse_legacy_submission_record(&raw_token, &run_id, &fingerprint)
            .await?;
        let created_at_ms = self.claim_token(raw_token, &run_id, &fingerprint).await?;
        Ok(ClaimedRun {
            run_id,
            run_options,
            effective_environment,
            fingerprint,
            created_at_ms,
        })
    }

    /// Refuses, before the claim, a token whose durable submission record
    /// cannot authorize coordinated work, such as a legacy v3 record.
    async fn refuse_legacy_submission_record(
        &self,
        raw_token: &str,
        run_id: &crate::run::RunId,
        fingerprint: &str,
    ) -> Result<(), SubmitError> {
        let identity = self
            .authority
            .token(raw_token)
            .map_err(JobClientError::Authority)?;
        let owner = crate::token::TokenOwner::new(run_id.as_str(), Some(fingerprint))
            .map_err(JobClientError::Authority)?;
        if let Some(record) = self
            .client
            .read_submission_record_with_identity(self.authority, self.inventory, &identity, &owner)
            .await?
        {
            record
                .validate_coordinated()
                .map_err(|error| submission_record_protocol(self.authority, &error))?;
        }
        Ok(())
    }

    /// Claims the token for `run_id` and returns when the authority first
    /// claimed it. A claim still pending, or held by another effective
    /// submission, refuses.
    async fn claim_token(
        &self,
        raw_token: String,
        run_id: &crate::run::RunId,
        fingerprint: &str,
    ) -> Result<u64, SubmitError> {
        let owner = match self
            .client
            .claim_token_with_authority(
                self.authority,
                self.inventory,
                &raw_token,
                run_id.as_str(),
                fingerprint,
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
                    owner: record::owner_display(&existing)?,
                });
            }
        };
        owner
            .created_at_ms
            .ok_or_else(|| SubmitError::TokenExecutionUnknown {
                token: raw_token,
                owner: run_id.as_str().to_owned(),
                detail: "the authority token claim has no creation timestamp".to_owned(),
            })
    }

    /// Opens the claimed run: its sidecar, registered when this is the first
    /// attempt, and its durable submission record.
    async fn open_run(&self, claimed: ClaimedRun) -> Result<OpenRun, SubmitError> {
        let (proposed, identity) = record::initial_run_record(
            self.client,
            self.prepared,
            self.options,
            self.authority,
            self.inventory,
            InitialRunIdentity {
                run_id: claimed.run_id.clone(),
                fingerprint: &claimed.fingerprint,
                created_at_ms: claimed.created_at_ms,
            },
        )
        .await?;

        // Inspect the durable submission record before creating the new run
        // sidecar. A recognized v3 record is valid for inspection only and must
        // stop this retry before it writes coordinated authority state.
        record::validate_existing_coordinated_submission_record(
            self.client,
            &proposed,
            &identity,
            self.authority,
            self.inventory,
        )
        .await?;
        let run = self.read_or_create_run(proposed, &claimed.run_id).await?;
        let (submission, owner) = record::load_or_create_run_submission_record(
            self.client,
            &run,
            &identity,
            self.authority,
            self.inventory,
        )
        .await?;
        Ok(OpenRun {
            run_id: claimed.run_id,
            run_options: claimed.run_options,
            effective_environment: claimed.effective_environment,
            run,
            submission,
            identity,
            owner,
        })
    }

    /// The run sidecar a retry finds, else the one this attempt registers.
    async fn read_or_create_run(
        &self,
        proposed: crate::run::RunRecord,
        run_id: &crate::run::RunId,
    ) -> Result<crate::run::RunRecord, SubmitError> {
        match self
            .client
            .read_run_with_authority(
                Some(self.authority),
                self.inventory,
                &proposed.manifest_id,
                run_id,
            )
            .await
        {
            Ok(existing) => {
                self.validate_retry(&existing, &proposed)?;
                Ok(existing.record)
            }
            Err(JobClientError::RunNotFound { .. }) => self.create_run(proposed, run_id).await,
            Err(error) => Err(SubmitError::Client(error)),
        }
    }

    /// Registers `proposed`. A failed registration is adopted when the run
    /// can be read back, whoever registered it, and otherwise returned.
    async fn create_run(
        &self,
        proposed: crate::run::RunRecord,
        run_id: &crate::run::RunId,
    ) -> Result<crate::run::RunRecord, SubmitError> {
        match self
            .client
            .create_run_with_authority(
                Some(self.authority),
                self.inventory,
                &proposed,
                self.prepared.text().as_bytes(),
            )
            .await
        {
            Ok(()) => Ok(proposed),
            Err(create_error) => {
                let raced = self
                    .client
                    .read_run_with_authority(
                        Some(self.authority),
                        self.inventory,
                        &proposed.manifest_id,
                        run_id,
                    )
                    .await
                    .map_err(|_| SubmitError::Client(create_error))?;
                self.validate_retry(&raced, &proposed)?;
                Ok(raced.record)
            }
        }
    }

    /// Refuses a stored run whose immutable identity differs from `proposed`.
    fn validate_retry(
        &self,
        stored: &crate::jobs::run::CoordinatedRun,
        proposed: &crate::run::RunRecord,
    ) -> Result<(), SubmitError> {
        retry::validate_coordinated_retry(
            &stored.record,
            proposed,
            &stored.snapshot,
            self.prepared.text().as_bytes(),
            self.options,
        )
    }

    /// Runs the caller's pre-launch hook at most once per run. Its durable
    /// phase is marked running before it starts and completed once it
    /// returns, so a retry after a started hook cannot know what it did and
    /// refuses.
    async fn run_pre_launch_hook<F, Fut>(
        &self,
        open: &mut OpenRun,
        before_launch: F,
    ) -> Result<(), SubmitError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(), SubmitError>>,
    {
        match open.submission.progress.hook {
            crate::token::SubmissionHookPhase::Pending => {
                self.advance_submission(open, crate::token::SubmissionRecord::mark_hook_running)
                    .await?;
                before_launch().await?;
                self.advance_submission(open, crate::token::SubmissionRecord::mark_hook_completed)
                    .await
            }
            crate::token::SubmissionHookPhase::Running => Err(SubmitError::RunProgressUnknown {
                run_id: open.run_id.clone(),
                detail: "the durable pre-launch hook started but completion is unknown".to_owned(),
            }),
            crate::token::SubmissionHookPhase::Completed => Ok(()),
        }
    }

    /// Moves the submission record on one durable phase with `mark` and
    /// stores it in place of the record it replaces.
    async fn advance_submission(
        &self,
        open: &mut OpenRun,
        mark: impl FnOnce(
            &mut crate::token::SubmissionRecord,
        ) -> Result<(), crate::token::AuthorityError>,
    ) -> Result<(), SubmitError> {
        let expected = open.submission.clone();
        mark(&mut open.submission)
            .map_err(|error| submission_record_protocol(self.authority, &error))?;
        record::store_run_submission_progress(
            self.client,
            self.authority,
            self.inventory,
            &open.identity,
            &open.owner,
            &expected,
            &open.submission,
        )
        .await
    }

    /// Places what the open run has left, or reports a completed submission.
    async fn place(&self, open: &mut OpenRun) -> Result<SubmittedSubmission, SubmitError> {
        if open.submission.is_completed() {
            return Ok(SubmittedSubmission::AlreadyDone {
                owner: record::owner_display(&open.owner)?,
            });
        }
        match self.prepared {
            PreparedSubmission::Matrix(matrix) => self.place_matrix(matrix, open).await,
            PreparedSubmission::Gang(gang) => self.place_gang(gang, open).await,
        }
    }

    /// Resumes the matrix run from its sidecar and drains its remaining
    /// members under run permits.
    async fn place_matrix(
        &self,
        matrix: &Prepared,
        open: &mut OpenRun,
    ) -> Result<SubmittedSubmission, SubmitError> {
        refuse_cap_increase(
            &open.run_id,
            open.run.options.max_parallel,
            matrix.max_parallel,
        )?;
        let inventory = self.inventory;
        let resolve = |expression: &str| resolve_matrix_hosts(matrix, inventory, expression);
        let selected = resume::find_coordinated_resumption(
            self.client,
            self.authority,
            self.inventory,
            &open.run.manifest_id,
            Some(&open.run_id),
            Some(matrix.max_parallel),
            &matrix.limits,
            &resolve,
            self.options.concurrency,
            Some(&matrix.expression),
        )
        .await
        .map_err(|error| {
            SubmitError::Client(JobClientError::RunSidecarProtocol {
                host: self.authority.locator.clone(),
                message: error.to_string(),
            })
        })?;
        open.run = selected.record;
        let resumption = selected.inner;
        let earlier = drain_loop::resumption_prior_jobs(&resumption, Some(&open.run));
        let (remaining, excluded_reserved_pins) = resume::exclude_reserved_pins_outside_selection(
            &resumption.remaining,
            &resumption.host_sets,
            &resumption.existing,
            &open.run,
        );
        let prepared_matrix = Prepared {
            manifest: resumption.manifest.clone(),
            planned: remaining,
            hosts: resumption.hosts.clone(),
            host_sets: resumption.host_sets.clone(),
            expression: resumption.manifest.manifest.on.clone(),
            max_parallel: resumption.max_parallel,
            text: String::from_utf8_lossy(self.prepared.text().as_bytes()).into_owned(),
            limits: matrix.limits.clone(),
        };
        let created_at_ms = open.run.created_at_ms;
        let mut admission = RunMatrixAdmission {
            client: self.client,
            authority: self.authority,
            inventory: self.inventory,
            record: &mut open.run,
            submission: Some(&mut open.submission),
            submission_identity: Some(&open.identity),
            submission_owner: Some(&open.owner),
            caller_cap: matrix.max_parallel,
        };
        run_admission::reconcile_reserved_submission_progress(&mut admission, &resumption.existing)
            .await
            .map_err(SubmitError::Client)?;
        let mut report = drain_prepared_with_earlier(
            self.client,
            &prepared_matrix,
            &open.run_options,
            self.observer,
            open.run_id.as_str(),
            Some(created_at_ms),
            &open.effective_environment,
            Some(&mut admission),
            earlier,
            &resumption.observation_hosts,
            true,
            // `submit --drain` waits out other clients; placing what fits now
            // does not wait at all.
            open.run_options
                .drain_to_completion
                .then_some(super::OCCUPIED_FLEET_WAIT),
        )
        .await?;
        report.unplaced.extend(excluded_reserved_pins);
        Ok(SubmittedSubmission::Matrix(Box::new(SubmitReport {
            report,
            prune_failed: Vec::new(),
            stored_on: Some(self.authority.locator.clone()),
        })))
    }

    /// Admits the gang, checks a retry against what its run already holds,
    /// and launches it under one reservation per rank.
    async fn place_gang(
        &self,
        gang: &PreparedGang,
        open: &mut OpenRun,
    ) -> Result<SubmittedSubmission, SubmitError> {
        refuse_cap_increase(
            &open.run_id,
            open.run.options.max_parallel,
            gang.max_parallel,
        )?;
        let submission_hosts = self.gang_submission_hosts(gang, &open.run).await?;
        let admission = self.admit_gang(gang, open, &submission_hosts).await?;
        let caller_cap = gang.max_parallel.min(open.run.options.max_parallel);
        refuse_gang_above_cap(&admission, caller_cap)?;
        retry::preflight_partial_gang_retry(
            self.client,
            &submission_hosts,
            &open.run,
            &open.submission,
            &admission,
            &gang.manifest.manifest.name,
            &open.run_id,
        )
        .await?;
        refuse_released_gang_tombstone(&open.run, &admission, &open.run_id)?;
        self.launch_gang(gang, open, &submission_hosts, admission, caller_cap)
            .await
    }

    /// The run's original candidates that the gang's selection still names.
    async fn gang_submission_hosts(
        &self,
        gang: &PreparedGang,
        run: &crate::run::RunRecord,
    ) -> Result<Vec<Host>, SubmitError> {
        let original_hosts =
            resume::selected_run_candidates(self.client, self.inventory, run, None).await?;
        let selected_names: std::collections::BTreeSet<&str> =
            gang.hosts.iter().map(|host| host.name.as_str()).collect();
        Ok(original_hosts
            .into_iter()
            .filter(|host| selected_names.contains(host.name.as_str()))
            .collect())
    }

    /// The admission a same-token attempt stored, which a retry keeps, or a
    /// fresh one.
    async fn admit_gang(
        &self,
        gang: &PreparedGang,
        open: &mut OpenRun,
        submission_hosts: &[Host],
    ) -> Result<crate::gang::Admission, SubmitError> {
        if let Some(token_admission) = open.submission.admission.as_ref() {
            return stored_gang_admission(&open.submission, gang, token_admission, &open.run_id);
        }
        self.admit_fresh_gang(gang, open, submission_hosts).await
    }

    /// Admits the gang on its hosts' current room and stores the admission
    /// as the submission's launch-ready phase before any permit.
    async fn admit_fresh_gang(
        &self,
        gang: &PreparedGang,
        open: &mut OpenRun,
        submission_hosts: &[Host],
    ) -> Result<crate::gang::Admission, SubmitError> {
        // Boxed: the read's future is large, and holding it inline
        // pushed every gang submission future past Clippy's bound.
        let (room, refused) = Box::pin(super::placement::read_placement_checked(
            self.client,
            submission_hosts,
            None,
            &[],
        ))
        .await;
        refuse_pinned_host_identity(gang, &refused)?;
        let candidates: Vec<(Host, u32)> = room
            .into_iter()
            .map(|candidate| (candidate.host.clone(), candidate.free))
            .collect();
        // A host window keeps a host from every rank,
        // and a weekday reservation from every rank whose
        // expression does not name it.
        let now = submit_now(self.options);
        let constrained = |expression: &str, host: &Host| {
            super::placement::rank_may_use(&gang.host_sets, expression, host, now)
        };
        let admission = gang
            .plan
            .admit_with_limits(
                &candidates,
                &constrained,
                &gang_limits(gang, self.options),
                Some(gang.max_parallel.min(open.run.options.max_parallel)),
            )
            .map_err(|error| SubmitError::GangAdmission(error.to_string()))?;
        let token_admission = record::token_admission_from_gang(&admission)?;
        self.advance_submission(open, |submission| {
            submission.mark_launch_ready(token_admission)
        })
        .await?;
        Ok(admission)
    }

    /// Reserves every rank's permit unless a host is closed now, then
    /// launches the ranks, recording each acknowledgement as it lands.
    async fn launch_gang(
        &self,
        gang: &PreparedGang,
        open: &mut OpenRun,
        submission_hosts: &[Host],
        admission: crate::gang::Admission,
        caller_cap: usize,
    ) -> Result<SubmittedSubmission, SubmitError> {
        let created_at_ms = open.run.created_at_ms;
        let reservations = gang_reservations(&admission, &open.run_id, created_at_ms);
        let mut run_admission = RunMatrixAdmission {
            client: self.client,
            authority: self.authority,
            inventory: self.inventory,
            record: &mut open.run,
            submission: None,
            submission_identity: None,
            submission_owner: None,
            caller_cap,
        };
        if !reserve_open_gang(
            &mut run_admission,
            &reservations,
            submission_hosts,
            &gang.plan,
            &admission,
            self.options,
        )
        .await?
        {
            return Err(SubmitError::GangReservationRefused);
        }
        let launch_options = gang_launch_options(gang, self.options, &open.run_id);
        let expected_submission = open.submission.clone();
        let mut acknowledgement_sink = RunGangAcknowledgementSink {
            run_admission: &mut run_admission,
            client: self.client,
            authority: self.authority,
            inventory: self.inventory,
            identity: &open.identity,
            owner: &open.owner,
            submission: &mut open.submission,
            expected_submission,
            observer: self.observer,
            admission: &admission,
            run_id: &open.run_id,
        };
        // Target probes and the hostfile publication run between the
        // reservation and the first rank submit, and a window may
        // close meanwhile: the launcher asks again on a fresh clock
        // once they return.
        let options = self.options;
        let still_open = || {
            super::placement::gang_may_start(
                submission_hosts,
                &gang.plan,
                &admission,
                submit_now(options),
            )
        };
        let launch_request = crate::jobs::GangLaunchRequest {
            hosts: submission_hosts,
            plan: &gang.plan,
            admission: &admission,
            gang_id: &gang.manifest.manifest.name,
            submission_id: open.run_id.as_str(),
            created_at_ms,
            options: &launch_options,
            effective_environment: &open.effective_environment,
            before_first_submit: Some(&still_open),
        };
        let launched = self
            .client
            .launch_gang_request(&launch_request, &mut acknowledgement_sink)
            .await?;
        Ok(SubmittedSubmission::Gang(Box::new(GangSubmitReport {
            admission,
            launched: launched
                .into_iter()
                .map(|(rank, host, id, _origin)| (rank, host, id))
                .collect(),
            prune_failed: Vec::new(),
            stored_on: Some(self.authority.locator.clone()),
        })))
    }
}

/// The token a submit claims: the caller's, or one internal to the run.
fn raw_submission_token(options: &SubmitOptions, run_id: &crate::run::RunId) -> String {
    options
        .token
        .as_deref()
        .filter(|token| !token.is_empty())
        .map_or_else(
            || format!("spacedeck-internal-run-{}", run_id.as_str()),
            str::to_owned,
        )
}

/// The authority's submission record answered something it cannot use.
fn submission_record_protocol(
    authority: &crate::token::TokenAuthority,
    error: &crate::token::AuthorityError,
) -> SubmitError {
    SubmitError::Client(JobClientError::SubmissionRecordProtocol {
        host: authority.locator.clone(),
        message: error.to_string(),
    })
}

/// Refuses a caller cap above the run's immutable `persisted` one.
pub(super) fn refuse_cap_increase(
    run_id: &crate::run::RunId,
    persisted: usize,
    requested: usize,
) -> Result<(), SubmitError> {
    if requested > persisted {
        return Err(SubmitError::RunCapIncrease {
            run_id: run_id.clone(),
            persisted,
            requested,
        });
    }
    Ok(())
}

/// The hosts of one of a prepared matrix's host expressions: its own
/// selection, or a job's host set resolved by name against the inventory.
fn resolve_matrix_hosts(
    matrix: &Prepared,
    inventory: &[Host],
    expression: &str,
) -> Result<Vec<Host>, String> {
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
}

/// A stored gang admission, once its pinned hosts are checked against the
/// retry's selection.
fn stored_gang_admission(
    submission: &crate::token::SubmissionRecord,
    gang: &PreparedGang,
    token_admission: &crate::token::SubmissionAdmission,
    run_id: &crate::run::RunId,
) -> Result<crate::gang::Admission, SubmitError> {
    retry::validate_gang_admission_selection(submission, gang)?;
    record::gang_from_token_admission(token_admission).map_err(|detail| {
        SubmitError::RunProgressUnknown {
            run_id: run_id.clone(),
            detail,
        }
    })
}

/// A rank that can only land on a host that is not the machine its entry
/// pins refuses rather than waiting.
pub(super) fn refuse_pinned_host_identity(
    gang: &PreparedGang,
    refused: &[super::placement::IdentityRefusal],
) -> Result<(), SubmitError> {
    if let Some(refusal) = refused.iter().find(|refusal| {
        gang.host_sets
            .values()
            .any(|names| names.len() == 1 && names.contains(refusal.host.as_str()))
    }) {
        return Err(SubmitError::Client(refusal.error()));
    }
    Ok(())
}

/// The gang's limits, with the caller's tenant cap when it is lower.
fn gang_limits(gang: &PreparedGang, options: &SubmitOptions) -> crate::inventory::Limits {
    let mut limits = gang.limits.clone();
    if let Some(max_tenants) = options.max_tenants {
        limits.max_tenants = limits.max_tenants.min(max_tenants);
    }
    limits
}

/// Refuses an admission with no rank, or more ranks than the run cap.
fn refuse_gang_above_cap(
    admission: &crate::gang::Admission,
    cap: usize,
) -> Result<(), SubmitError> {
    if admission.assignments.is_empty() || admission.assignments.len() > cap {
        return Err(SubmitError::GangAdmission(format!(
            "gang has {} ranks but the coordinated run cap is {}",
            admission.assignments.len(),
            cap
        )));
    }
    Ok(())
}

/// Refuses to relaunch an admitted rank whose run permit is a released
/// tombstone.
fn refuse_released_gang_tombstone(
    run: &crate::run::RunRecord,
    admission: &crate::gang::Admission,
    run_id: &crate::run::RunId,
) -> Result<(), SubmitError> {
    if run.permits.iter().any(|permit| {
        permit.state == crate::run::RunPermitState::Released
            && admission
                .assignments
                .iter()
                .any(|assignment| permit.member_id == format!("gang-rank:{}", assignment.rank))
    }) {
        return Err(SubmitError::RunProgressUnknown {
            run_id: run_id.clone(),
            detail:
                "a gang rank has a released run permit; refusing to relaunch a retained tombstone"
                    .to_owned(),
        });
    }
    Ok(())
}

/// One `(member, stable job ID, host)` reservation per admitted rank.
fn gang_reservations(
    admission: &crate::gang::Admission,
    run_id: &crate::run::RunId,
    created_at_ms: u64,
) -> Vec<(String, String, String)> {
    admission
        .assignments
        .iter()
        .map(|assignment| {
            let member_id = format!("gang-rank:{}", assignment.rank);
            let job_id = crate::token::stable_job_id(run_id.as_str(), &member_id, created_at_ms);
            (member_id, job_id.to_string(), assignment.host.clone())
        })
        .collect()
}

/// The launcher's options for the gang of `run_id`.
fn gang_launch_options(
    gang: &PreparedGang,
    options: &SubmitOptions,
    run_id: &crate::run::RunId,
) -> crate::jobs::GangLaunchOptions {
    crate::jobs::GangLaunchOptions {
        log_cap_bytes: gang
            .manifest
            .manifest
            .log_cap_bytes
            .unwrap_or(crate::launch::DEFAULT_LOG_CAP_BYTES),
        memory_max_bytes: gang.manifest.manifest.memory_max_bytes(),
        allow_degraded: options.allow_degraded,
        env_passthrough: options.env_passthrough.clone(),
        max_tenants: options.max_tenants,
        run_id: Some(run_id.clone()),
    }
}

/// Records the prune failures on the report that has room for them.
fn attach_prune_failures(outcome: &mut SubmittedSubmission, prune_failed: Vec<PruneFailure>) {
    match outcome {
        SubmittedSubmission::Matrix(report) => report.prune_failed = prune_failed,
        SubmittedSubmission::Gang(report) => report.prune_failed = prune_failed,
        SubmittedSubmission::AlreadyDone { .. } => {}
    }
}

/// Legacy prepared-manifest drain retained as a fail-closed compatibility API.
///
/// Use the coordinated submit or resume entrypoints to place manifest work.
///
/// # Errors
///
/// Always returns [`JobClientError::RunAuthorityRequired`].
// `allow`, not `expect`: clippy takes the `schedule` re-export for a value
// use and does not lint these.
#[allow(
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
// `allow`, not `expect`: clippy takes the `schedule` re-export for a value
// use and does not lint these.
#[allow(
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
// `allow`, not `expect`: clippy takes the `schedule` re-export for a value
// use and does not lint these.
#[allow(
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
pub(super) async fn drain_prepared_with_earlier(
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
    occupied_wait: Option<std::time::Duration>,
) -> Result<DrainReport, JobClientError> {
    Box::pin(drain_loop::drain_with_clock_and_submission_id(
        client,
        &prepared.hosts,
        &prepared.manifest,
        &prepared.planned,
        &DrainOptions {
            occupied_wait,
            ..drain_options(prepared, options)
        },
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
pub(super) fn drain_options(prepared: &Prepared, options: &SubmitOptions) -> DrainOptions {
    DrainOptions {
        max_parallel: prepared.max_parallel,
        allow_degraded: options.allow_degraded,
        log_cap_bytes: prepared
            .manifest
            .manifest
            .log_cap_bytes
            .unwrap_or(crate::launch::DEFAULT_LOG_CAP_BYTES),
        memory_max_bytes: prepared.manifest.manifest.memory_max_bytes(),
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
        wall_clock: options.wall_clock,
        host_sets: prepared.host_sets.clone(),
        capacity_refresh_interval: EXTERNAL_CAPACITY_REFRESH_INTERVAL,
        occupied_wait: None,
        run_id: options.run_id.clone(),
    }
}

/// Legacy gang placement is intentionally closed until the strict run
/// coordinator owns rank permits and the immutable snapshot.
///
/// # Errors
///
/// Returns [`SubmitError::RunCoordinationRequired`] until coordinated gang
/// placement is available through the run authority.
// `allow`, not `expect`: clippy takes the `schedule` re-export for a value
// use and does not lint these.
#[allow(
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
