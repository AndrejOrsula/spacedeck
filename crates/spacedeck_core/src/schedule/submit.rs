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
#[allow(clippy::too_many_lines)]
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
    let run_id = submission_run_id(prepared, options)?;
    let mut run_options = options.clone();
    run_options.run_id = Some(run_id.clone());
    let effective_environment = crate::env::CapturedEnvironment::capture(&options.env_passthrough);
    let fingerprint = record::effective_submission_fingerprint(
        prepared.manifest(),
        options,
        prepared.kind(),
        &effective_environment,
    )?;
    // Validate the configured physical authority root before taking the
    // idempotency claim. The token claim is the first durable mutation.
    client
        .measure_run_authority_pin(Some(authority), inventory)
        .await?;
    let raw_token = options
        .token
        .as_deref()
        .filter(|token| !token.is_empty())
        .map_or_else(
            || format!("spacedeck-internal-run-{}", run_id.as_str()),
            str::to_owned,
        );
    let preflight_identity = authority
        .token(&raw_token)
        .map_err(|error| SubmitError::Client(JobClientError::Authority(error)))?;
    let preflight_owner = crate::token::TokenOwner::new(run_id.as_str(), Some(&fingerprint))
        .map_err(|error| SubmitError::Client(JobClientError::Authority(error)))?;
    if let Some(record) = client
        .read_submission_record_with_identity(
            authority,
            inventory,
            &preflight_identity,
            &preflight_owner,
        )
        .await?
    {
        record.validate_coordinated().map_err(|error| {
            SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                host: authority.locator.clone(),
                message: error.to_string(),
            })
        })?;
    }
    let authority_owner = match client
        .claim_token_with_authority(
            authority,
            inventory,
            &raw_token,
            run_id.as_str(),
            &fingerprint,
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
    let created_at_ms =
        authority_owner
            .created_at_ms
            .ok_or_else(|| SubmitError::TokenExecutionUnknown {
                token: raw_token.clone(),
                owner: run_id.as_str().to_owned(),
                detail: "the authority token claim has no creation timestamp".to_owned(),
            })?;
    let (proposed, identity) = record::initial_run_record(
        client,
        prepared,
        options,
        authority,
        inventory,
        InitialRunIdentity {
            run_id: run_id.clone(),
            fingerprint: &fingerprint,
            created_at_ms,
        },
    )
    .await?;

    // Inspect the durable submission record before creating the new run
    // sidecar. A recognized v3 record is valid for inspection only and must
    // stop this retry before it writes coordinated authority state.
    record::validate_existing_coordinated_submission_record(
        client, &proposed, &identity, authority, inventory,
    )
    .await?;

    let mut run = match client
        .read_run_with_authority(Some(authority), inventory, &proposed.manifest_id, &run_id)
        .await
    {
        Ok(existing) => {
            retry::validate_coordinated_retry(
                &existing.record,
                &proposed,
                &existing.snapshot,
                prepared.text().as_bytes(),
                options,
            )?;
            existing.record
        }
        Err(JobClientError::RunNotFound { .. }) => {
            match client
                .create_run_with_authority(
                    Some(authority),
                    inventory,
                    &proposed,
                    prepared.text().as_bytes(),
                )
                .await
            {
                Ok(()) => proposed,
                Err(create_error) => {
                    let raced = client
                        .read_run_with_authority(
                            Some(authority),
                            inventory,
                            &proposed.manifest_id,
                            &run_id,
                        )
                        .await
                        .map_err(|_| SubmitError::Client(create_error))?;
                    retry::validate_coordinated_retry(
                        &raced.record,
                        &proposed,
                        &raced.snapshot,
                        prepared.text().as_bytes(),
                        options,
                    )?;
                    raced.record
                }
            }
        }
        Err(error) => return Err(SubmitError::Client(error)),
    };

    let (mut submission, owner) =
        record::load_or_create_run_submission_record(client, &run, &identity, authority, inventory)
            .await?;

    match submission.progress.hook {
        crate::token::SubmissionHookPhase::Pending => {
            let expected = submission.clone();
            submission.mark_hook_running().map_err(|error| {
                SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                    host: authority.locator.clone(),
                    message: error.to_string(),
                })
            })?;
            record::store_run_submission_progress(
                client,
                authority,
                inventory,
                &identity,
                &owner,
                &expected,
                &submission,
            )
            .await?;
            before_launch().await?;
            let expected = submission.clone();
            submission.mark_hook_completed().map_err(|error| {
                SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                    host: authority.locator.clone(),
                    message: error.to_string(),
                })
            })?;
            record::store_run_submission_progress(
                client,
                authority,
                inventory,
                &identity,
                &owner,
                &expected,
                &submission,
            )
            .await?;
        }
        crate::token::SubmissionHookPhase::Running => {
            return Err(SubmitError::RunProgressUnknown {
                run_id,
                detail: "the durable pre-launch hook started but completion is unknown".to_owned(),
            });
        }
        crate::token::SubmissionHookPhase::Completed => {}
    }

    run_admission::reconcile_submission_progress_from_run(
        client,
        authority,
        inventory,
        &mut run,
        &mut submission,
        &identity,
        &owner,
    )
    .await?;

    let prune_hosts = prepared.hosts().to_vec();
    let mut outcome = if submission.is_completed() {
        SubmittedSubmission::AlreadyDone {
            owner: record::owner_display(&owner)?,
        }
    } else {
        match prepared {
            PreparedSubmission::Matrix(matrix) => {
                if matrix.max_parallel > run.options.max_parallel {
                    return Err(SubmitError::RunCapIncrease {
                        run_id,
                        persisted: run.options.max_parallel,
                        requested: matrix.max_parallel,
                    });
                }
                let resolve = |expression: &str| -> Result<Vec<Host>, String> {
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
                };
                let selected = resume::find_coordinated_resumption(
                    client,
                    authority,
                    inventory,
                    &run.manifest_id,
                    Some(&run_id),
                    Some(matrix.max_parallel),
                    &matrix.limits,
                    &resolve,
                    options.concurrency,
                    Some(&matrix.expression),
                )
                .await
                .map_err(|error| {
                    SubmitError::Client(JobClientError::RunSidecarProtocol {
                        host: authority.locator.clone(),
                        message: error.to_string(),
                    })
                })?;
                run = selected.record;
                let resumption = selected.inner;
                let earlier = drain_loop::resumption_prior_jobs(&resumption, Some(&run));
                let (remaining, excluded_reserved_pins) =
                    resume::exclude_reserved_pins_outside_selection(
                        &resumption.remaining,
                        &resumption.host_sets,
                        &resumption.existing,
                        &run,
                    );
                let prepared_matrix = Prepared {
                    manifest: resumption.manifest.clone(),
                    planned: remaining,
                    hosts: resumption.hosts.clone(),
                    host_sets: resumption.host_sets.clone(),
                    expression: resumption.manifest.manifest.on.clone(),
                    max_parallel: resumption.max_parallel,
                    text: String::from_utf8_lossy(prepared.text().as_bytes()).into_owned(),
                    limits: matrix.limits.clone(),
                };
                let created_at_ms = run.created_at_ms;
                let mut admission = RunMatrixAdmission {
                    client,
                    authority,
                    inventory,
                    record: &mut run,
                    submission: Some(&mut submission),
                    submission_identity: Some(&identity),
                    submission_owner: Some(&owner),
                    caller_cap: matrix.max_parallel,
                };
                run_admission::reconcile_reserved_submission_progress(
                    &mut admission,
                    &resumption.existing,
                )
                .await
                .map_err(SubmitError::Client)?;
                let mut report = drain_prepared_with_earlier(
                    client,
                    &prepared_matrix,
                    &run_options,
                    observer,
                    run_id.as_str(),
                    Some(created_at_ms),
                    &effective_environment,
                    Some(&mut admission),
                    earlier,
                    &resumption.observation_hosts,
                    true,
                )
                .await?;
                report.unplaced.extend(excluded_reserved_pins);
                SubmittedSubmission::Matrix(Box::new(SubmitReport {
                    report,
                    prune_failed: Vec::new(),
                    stored_on: Some(authority.locator.clone()),
                }))
            }
            PreparedSubmission::Gang(gang) => {
                if gang.max_parallel > run.options.max_parallel {
                    return Err(SubmitError::RunCapIncrease {
                        run_id,
                        persisted: run.options.max_parallel,
                        requested: gang.max_parallel,
                    });
                }
                let original_hosts =
                    resume::selected_run_candidates(client, inventory, &run, None).await?;
                let selected_names: std::collections::BTreeSet<&str> =
                    gang.hosts.iter().map(|host| host.name.as_str()).collect();
                let submission_hosts: Vec<Host> = original_hosts
                    .into_iter()
                    .filter(|host| selected_names.contains(host.name.as_str()))
                    .collect();
                let admission = if let Some(token_admission) = submission.admission.as_ref() {
                    retry::validate_gang_admission_selection(&submission, gang)?;
                    record::gang_from_token_admission(token_admission).map_err(|detail| {
                        SubmitError::RunProgressUnknown {
                            run_id: run_id.clone(),
                            detail,
                        }
                    })?
                } else {
                    // Boxed: the read's future is large, and holding it inline
                    // pushed every gang submission future past Clippy's bound.
                    let (room, refused) = Box::pin(super::placement::read_placement_checked(
                        client,
                        &submission_hosts,
                        None,
                        &[],
                    ))
                    .await;
                    // A rank that can only land on a host that is not the
                    // machine its entry pins refuses rather than waiting.
                    if let Some(refusal) = refused.iter().find(|refusal| {
                        gang.host_sets
                            .values()
                            .any(|names| names.len() == 1 && names.contains(refusal.host.as_str()))
                    }) {
                        return Err(SubmitError::Client(refusal.error()));
                    }
                    let candidates: Vec<(Host, u32)> = room
                        .into_iter()
                        .map(|candidate| (candidate.host.clone(), candidate.free))
                        .collect();
                    // A host window keeps a host from every rank,
                    // and a weekday reservation from every rank whose
                    // expression does not name it.
                    let now = submit_now(options);
                    let constrained = |expression: &str, host: &Host| {
                        super::placement::rank_may_use(&gang.host_sets, expression, host, now)
                    };
                    let mut limits = gang.limits.clone();
                    if let Some(max_tenants) = options.max_tenants {
                        limits.max_tenants = limits.max_tenants.min(max_tenants);
                    }
                    let admission = gang
                        .plan
                        .admit_with_limits(
                            &candidates,
                            &constrained,
                            &limits,
                            Some(gang.max_parallel.min(run.options.max_parallel)),
                        )
                        .map_err(|error| SubmitError::GangAdmission(error.to_string()))?;
                    let token_admission = record::token_admission_from_gang(&admission)?;
                    let expected = submission.clone();
                    submission
                        .mark_launch_ready(token_admission)
                        .map_err(|error| {
                            SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                                host: authority.locator.clone(),
                                message: error.to_string(),
                            })
                        })?;
                    record::store_run_submission_progress(
                        client,
                        authority,
                        inventory,
                        &identity,
                        &owner,
                        &expected,
                        &submission,
                    )
                    .await?;
                    admission
                };
                if admission.assignments.is_empty()
                    || admission.assignments.len() > gang.max_parallel.min(run.options.max_parallel)
                {
                    return Err(SubmitError::GangAdmission(format!(
                        "gang has {} ranks but the coordinated run cap is {}",
                        admission.assignments.len(),
                        gang.max_parallel.min(run.options.max_parallel)
                    )));
                }
                retry::preflight_partial_gang_retry(
                    client,
                    &submission_hosts,
                    &run,
                    &submission,
                    &admission,
                    &gang.manifest.manifest.name,
                    &run_id,
                )
                .await?;
                if run.permits.iter().any(|permit| {
                    permit.state == crate::run::RunPermitState::Released
                        && admission.assignments.iter().any(|assignment| {
                            permit.member_id == format!("gang-rank:{}", assignment.rank)
                        })
                }) {
                    return Err(SubmitError::RunProgressUnknown {
                    run_id,
                    detail: "a gang rank has a released run permit; refusing to relaunch a retained tombstone".to_owned(),
                });
                }
                let caller_cap = gang.max_parallel.min(run.options.max_parallel);
                let created_at_ms = run.created_at_ms;
                let mut run_admission = RunMatrixAdmission {
                    client,
                    authority,
                    inventory,
                    record: &mut run,
                    submission: None,
                    submission_identity: None,
                    submission_owner: None,
                    caller_cap,
                };
                let mut reservations = Vec::with_capacity(admission.assignments.len());
                for assignment in &admission.assignments {
                    let member_id = format!("gang-rank:{}", assignment.rank);
                    let job_id =
                        crate::token::stable_job_id(run_id.as_str(), &member_id, created_at_ms);
                    reservations.push((member_id, job_id.to_string(), assignment.host.clone()));
                }
                if !reserve_open_gang(
                    &mut run_admission,
                    &reservations,
                    &submission_hosts,
                    &gang.plan,
                    &admission,
                    options,
                )
                .await?
                {
                    return Err(SubmitError::GangReservationRefused);
                }
                let launch_options = crate::jobs::GangLaunchOptions {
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
                };
                let expected_submission = submission.clone();
                let mut acknowledgement_sink = RunGangAcknowledgementSink {
                    run_admission: &mut run_admission,
                    client,
                    authority,
                    inventory,
                    identity: &identity,
                    owner: &owner,
                    submission: &mut submission,
                    expected_submission,
                    observer,
                    admission: &admission,
                    run_id: &run_id,
                };
                // Target probes and the hostfile publication run between the
                // reservation and the first rank submit, and a window may
                // close meanwhile: the launcher asks again on a fresh clock
                // once they return.
                let still_open = || {
                    super::placement::gang_may_start(
                        &submission_hosts,
                        &gang.plan,
                        &admission,
                        submit_now(options),
                    )
                };
                let launch_request = crate::jobs::GangLaunchRequest {
                    hosts: &submission_hosts,
                    plan: &gang.plan,
                    admission: &admission,
                    gang_id: &gang.manifest.manifest.name,
                    submission_id: run_id.as_str(),
                    created_at_ms,
                    options: &launch_options,
                    effective_environment: &effective_environment,
                    before_first_submit: Some(&still_open),
                };
                let launched = client
                    .launch_gang_request(&launch_request, &mut acknowledgement_sink)
                    .await?;
                SubmittedSubmission::Gang(Box::new(GangSubmitReport {
                    admission,
                    launched: launched
                        .into_iter()
                        .map(|(rank, host, id, _origin)| (rank, host, id))
                        .collect(),
                    prune_failed: Vec::new(),
                    stored_on: Some(authority.locator.clone()),
                }))
            }
        }
    };
    let prune_failed = prune_finished_jobs_with_run_authority(
        client,
        &prune_hosts,
        options.retention_days,
        options.concurrency,
        authority,
        inventory,
    )
    .await;
    match &mut outcome {
        SubmittedSubmission::Matrix(report) => report.prune_failed = prune_failed,
        SubmittedSubmission::Gang(report) => report.prune_failed = prune_failed,
        SubmittedSubmission::AlreadyDone { .. } => {}
    }
    Ok(SubmittedCoordinated { run_id, outcome })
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
) -> Result<DrainReport, JobClientError> {
    Box::pin(drain_loop::drain_with_clock_and_submission_id(
        client,
        &prepared.hosts,
        &prepared.manifest,
        &prepared.planned,
        &drain_options(prepared, options),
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
