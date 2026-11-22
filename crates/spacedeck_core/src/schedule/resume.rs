//! Resumption: selecting a coordinated run, working out what remains and
//! draining it again.

use std::collections::BTreeMap;

use crate::inventory::Host;
use crate::job::{JobId, JobMeta, JobStatus};
use crate::jobs::{JobClient, JobClientError, ManifestJobs, ManifestSearch, run};
use crate::manifest::{Manifest, PlannedJob};

use super::{
    CoordinatedDrainReport, CoordinatedResumeError, CoordinatedResumption, DrainObserver,
    DrainReport, PlacementScope, Prepared, ResumeError, Resumption, RunMatrixAdmission,
    SelectedCoordinatedRun, SubmissionRecordValidation, SubmitError, SubmitOptions, drain_loop,
    placement, prepare, record, run_admission, submit,
};

#[cfg(doc)]
use super::prepare::prepare_submit;
use crate::env::CapturedEnvironment;
use crate::inventory::Limits;
use crate::manifest::ManifestKind;
use crate::run::{RunAuthorityPin, RunId, RunPermitState, RunRecord};
use crate::token;
use crate::token::{
    SubmissionHookPhase, SubmissionRecord, TokenAuthority, TokenIdentity, TokenOwner,
};
use std::collections::{BTreeSet, HashSet};
use std::{slice, str};

/// Selects exactly one coordinated run from the configured authority.
///
/// Explicit IDs are matched only against that manifest's bounded authority
/// catalog. Name-only lookup succeeds only when exactly one coordinated run
/// exists; legacy manifests never authorize placement here.
///
/// # Errors
///
/// Returns [`ResumeError::UnknownRun`] for an absent explicit selector,
/// [`ResumeError::AmbiguousRuns`] for multiple name matches, and a typed
/// authority/client error when the sidecar, snapshot or pin cannot be trusted.
pub async fn select_coordinated_run(
    client: &JobClient<'_>,
    authority: &TokenAuthority,
    inventory: &[Host],
    manifest_id: &str,
    run_id: Option<&RunId>,
) -> Result<SelectedCoordinatedRun, ResumeError> {
    let pin = client
        .measure_run_authority_pin(Some(authority), inventory)
        .await?;
    let records = client
        .list_runs_with_authority(Some(authority), inventory, manifest_id)
        .await?;
    let run_ids = records.iter().map(|record| record.run_id.clone()).collect();
    let selected = choose_catalog_run(&records, manifest_id, run_id)?;
    let selected_run_id = selected;
    let selected = client
        .read_run_with_authority(Some(authority), inventory, manifest_id, &selected_run_id)
        .await?;
    verify_selected_run(&selected, authority, &pin, manifest_id, &selected_run_id)?;
    Ok(SelectedCoordinatedRun {
        record: selected.record,
        snapshot: selected.snapshot,
        run_ids,
    })
}

/// Picks the explicitly requested run from the catalog, or its only run.
#[expect(
    clippy::result_large_err,
    reason = "preserve the public ResumeError layout while retaining typed selection failures"
)]
fn choose_catalog_run(
    records: &[RunRecord],
    manifest_id: &str,
    run_id: Option<&RunId>,
) -> Result<RunId, ResumeError> {
    if let Some(run_id) = run_id {
        return Ok(records
            .iter()
            .find(|record| &record.run_id == run_id)
            .ok_or_else(|| ResumeError::UnknownRun {
                name: manifest_id.to_owned(),
                run_id: run_id.clone(),
            })?
            .run_id
            .clone());
    }
    match records {
        [] => Err(ResumeError::LegacyPlacementRefused {
            name: manifest_id.to_owned(),
        }),
        [record] => Ok(record.run_id.clone()),
        many => Err(ResumeError::AmbiguousRuns {
            name: manifest_id.to_owned(),
            run_ids: many.iter().map(|record| record.run_id.clone()).collect(),
        }),
    }
}

/// Requires the read run to be valid, pinned to the authority measured now,
/// and to be exactly the selected run with its own immutable snapshot.
#[expect(
    clippy::result_large_err,
    reason = "preserve the public ResumeError layout while retaining typed selection failures"
)]
fn verify_selected_run(
    selected: &run::CoordinatedRun,
    authority: &TokenAuthority,
    pin: &RunAuthorityPin,
    manifest_id: &str,
    selected_run_id: &RunId,
) -> Result<(), ResumeError> {
    selected
        .record
        .validate()
        .map_err(|error| ResumeError::Stored {
            host: authority.locator.clone(),
            detail: error.to_string(),
        })?;
    if selected.record.authority != *pin {
        return Err(ResumeError::Stored {
            host: authority.locator.clone(),
            detail: "the run authority pin changed since the run was created".to_owned(),
        });
    }
    if selected.record.manifest_id != manifest_id
        || selected.record.run_id != *selected_run_id
        || run::run_snapshot_digest(&selected.snapshot) != selected.record.snapshot_digest
    {
        return Err(ResumeError::Stored {
            host: authority.locator.clone(),
            detail: "the selected run identity or immutable snapshot does not match its sidecar"
                .to_owned(),
        });
    }
    Ok(())
}

/// Discovers remaining matrix work from one selected run's immutable snapshot.
///
/// The run catalog selects lineage before target jobs are read. Target records
/// are then restricted to `run_id`, so an identical manifest name and axes in
/// a separate run cannot satisfy or suppress this run's members.
///
/// # Errors
///
/// Returns [`ResumeError`] when authority selection, snapshot validation,
/// candidate identity checks, or target observation fails.
#[allow(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "coordinated discovery validates authority, immutable candidates, and exact run jobs"
)]
pub async fn find_coordinated_resumption(
    client: &JobClient<'_>,
    authority: &TokenAuthority,
    inventory: &[Host],
    manifest_id: &str,
    run_id: Option<&RunId>,
    max_parallel: Option<usize>,
    limits: &Limits,
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, String> + Sync),
    concurrency: usize,
    narrowing: Option<&str>,
) -> Result<CoordinatedResumption, ResumeError> {
    let requested_run_id = run_id.cloned();
    let narrowed = narrowing
        .map(|expression| {
            hosts_for(expression).map(|hosts| hosts.into_iter().map(|host| host.name).collect())
        })
        .transpose()
        .map_err(ResumeError::Hosts)?;
    let selected =
        select_coordinated_run(client, authority, inventory, manifest_id, run_id).await?;
    let run_id = selected.record.run_id.clone();
    let catalog_run_ids = selected.run_ids.clone();
    let caller_cap = matrix_resume_cap(&selected.record, authority, max_parallel)?;

    let original_hosts =
        selected_run_candidates(client, inventory, &selected.record, narrowed.as_ref()).await?;
    let search_hosts = with_authority_host(&original_hosts, authority, inventory)?;
    let text = str::from_utf8(&selected.snapshot).map_err(|error| ResumeError::Stored {
        host: authority.locator.clone(),
        detail: format!("the immutable run snapshot is not UTF-8 TOML: {error}"),
    })?;
    let mut inner = find_resumption_from_snapshot(
        client,
        &search_hosts,
        manifest_id,
        authority.locator.clone(),
        text.to_owned(),
        Some(caller_cap),
        limits,
        hosts_for,
        concurrency,
        narrowed,
        narrowing,
        Some(&run_id),
    )
    .await?;
    inner.observation_hosts = search_hosts;
    inner.max_parallel = caller_cap.min(inner.max_parallel).max(1);

    validate_run_target_evidence(&selected.record, &inner.existing)?;
    let completed_or_present: BTreeSet<String> = selected
        .record
        .permits
        .iter()
        .filter(|permit| permit.state != RunPermitState::Reserved)
        .map(|permit| permit.member_id.clone())
        .collect();
    inner
        .remaining
        .retain(|job| !completed_or_present.contains(&format!("matrix:{}", job.index)));
    Ok(CoordinatedResumption {
        run_id,
        requested_run_id,
        run_ids: catalog_run_ids,
        record: selected.record,
        inner,
        limits: limits.clone(),
    })
}

/// The caller's cap for resuming a matrix run, refusing a gang run and a
/// cap above the persisted one.
#[expect(
    clippy::result_large_err,
    reason = "preserve the public ResumeError layout while retaining typed resume refusals"
)]
fn matrix_resume_cap(
    record: &RunRecord,
    authority: &TokenAuthority,
    max_parallel: Option<usize>,
) -> Result<usize, ResumeError> {
    if record.kind != ManifestKind::Matrix {
        return Err(ResumeError::Stored {
            host: authority.locator.clone(),
            detail: "selected run is a gang; matrix resume cannot place it".to_owned(),
        });
    }
    let caller_cap = max_parallel.unwrap_or(record.options.max_parallel);
    if caller_cap > record.options.max_parallel {
        return Err(ResumeError::RunCapIncrease {
            run_id: record.run_id.clone(),
            persisted: record.options.max_parallel,
            requested: caller_cap,
        });
    }
    Ok(caller_cap)
}

/// The run's candidate hosts plus the authority host, if it is not one.
#[expect(
    clippy::result_large_err,
    reason = "preserve the public ResumeError layout while retaining typed resume refusals"
)]
fn with_authority_host(
    original_hosts: &[Host],
    authority: &TokenAuthority,
    inventory: &[Host],
) -> Result<Vec<Host>, ResumeError> {
    let authority_host = authority
        .host(inventory)
        .map_err(JobClientError::Authority)?;
    let mut search_hosts = original_hosts.to_vec();
    if !search_hosts
        .iter()
        .any(|host| host.name == authority_host.name)
    {
        search_hosts.push(authority_host.clone());
    }
    Ok(search_hosts)
}

pub(super) async fn selected_run_candidates(
    client: &JobClient<'_>,
    inventory: &[Host],
    record: &RunRecord,
    narrowed: Option<&BTreeSet<String>>,
) -> Result<Vec<Host>, ResumeError> {
    let hosts: Vec<_> = record
        .candidates
        .iter()
        .map(|candidate| {
            inventory
                .iter()
                .find(|host| host.name == candidate.name)
                .cloned()
                .ok_or_else(|| ResumeError::Stored {
                    host: record.authority.locator.clone(),
                    detail: format!(
                        "original candidate host {:?} is absent from the complete inventory",
                        candidate.name
                    ),
                })
        })
        .collect::<Result<_, _>>()?;
    for (host, expected) in hosts.iter().zip(&record.candidates) {
        let current =
            record::capture_submission_host_identities(client, slice::from_ref(host)).await;
        match current {
            Ok(current) if current.first() == Some(expected) => {}
            Ok(_) => {
                return Err(ResumeError::Stored {
                    host: record.authority.locator.clone(),
                    detail: format!(
                        "original candidate alias {:?} now resolves to a different target identity",
                        host.name
                    ),
                });
            }
            Err(error) if narrowed.is_some_and(|names| !names.contains(&host.name)) => {
                // The design permits an explicitly excluded, unreachable host to
                // remain in the observation set. Keep its immutable identity
                // and pin; it cannot be selected or authorize a replacement.
                let _ = error;
            }
            Err(error) => {
                return Err(match error {
                    SubmitError::Client(error) => ResumeError::Client(error),
                    other => ResumeError::Stored {
                        host: record.authority.locator.clone(),
                        detail: other.to_string(),
                    },
                });
            }
        }
    }
    Ok(hosts)
}

#[expect(
    clippy::result_large_err,
    reason = "preserve the public ResumeError layout while retaining typed coordinated evidence failures"
)]
pub(super) fn validate_run_target_evidence(
    record: &RunRecord,
    existing: &[(String, JobMeta, JobStatus)],
) -> Result<(), ResumeError> {
    // Each member's stable ID is a digest; computed once per member rather
    // than once per (record, member) pair, and the first member wins as the
    // scan's `find` did. Built only when some record belongs to this run.
    let mut stable_ids = None;
    let mut permits_by_member = BTreeMap::new();
    for permit in &record.permits {
        permits_by_member
            .entry(permit.member_id.as_str())
            .or_insert(permit);
    }
    for (host, meta, _) in existing {
        let Some(run_id) = meta.run_id.as_ref() else {
            continue;
        };
        if run_id != &record.run_id {
            continue;
        }
        let stable_ids = stable_ids.get_or_insert_with(|| {
            let mut ids = BTreeMap::new();
            for member in &record.members {
                ids.entry(token::stable_job_id(
                    record.run_id.as_str(),
                    &member.id,
                    record.created_at_ms,
                ))
                .or_insert(member);
            }
            ids
        });
        let member = stable_ids.get(&meta.job_id);
        let Some(member) = member else {
            return Err(ResumeError::Stored {
                host: host.clone(),
                detail: format!(
                    "target job {} carries run {} but does not match a stable run member ID",
                    meta.job_id,
                    record.run_id.as_str()
                ),
            });
        };
        let Some(permit) = permits_by_member.get(member.id.as_str()) else {
            return Err(ResumeError::Stored {
                host: host.clone(),
                detail: format!(
                    "target job {} exists without its durable run permit",
                    meta.job_id
                ),
            });
        };
        if permit.host != *host || permit.job_id != meta.job_id.to_string() {
            return Err(ResumeError::Stored {
                host: host.clone(),
                detail: format!(
                    "target job {} does not match its run permit pin",
                    meta.job_id
                ),
            });
        }
    }
    let attributable: BTreeSet<(&str, &str)> = existing
        .iter()
        .map(|(host, meta, _)| (host.as_str(), meta.job_id.as_str()))
        .collect();
    for permit in record
        .permits
        .iter()
        .filter(|permit| permit.state == RunPermitState::Submitted)
    {
        if !attributable.contains(&(permit.host.as_str(), permit.job_id.as_str())) {
            return Err(ResumeError::Stored {
                host: permit.host.clone(),
                detail: format!(
                    "submitted run member {:?} has no attributable target record",
                    permit.member_id
                ),
            });
        }
    }
    Ok(())
}

pub(super) fn exclude_reserved_pins_outside_selection(
    remaining: &[PlannedJob],
    host_sets: &BTreeMap<String, BTreeSet<String>>,
    existing: &[(String, JobMeta, JobStatus)],
    run: &RunRecord,
) -> (Vec<PlannedJob>, Vec<(usize, String)>) {
    let mut excluded = Vec::new();
    let remaining = remaining
        .iter()
        .filter_map(|job| {
            let member_id = format!("matrix:{}", job.index);
            let Some(permit) = run.permits.iter().find(|permit| {
                permit.member_id == member_id
                    && permit.state == RunPermitState::Reserved
            }) else {
                return Some(job.clone());
            };
            if host_sets
                .get(&job.on)
                .is_none_or(|hosts| hosts.contains(&permit.host))
            {
                return Some(job.clone());
            }
            let target_record_exists = existing.iter().any(|(observed_host, meta, _)| {
                observed_host == &permit.host
                    && meta.host == permit.host
                    && meta.job_id.as_str() == permit.job_id
                    && meta.manifest_id.as_deref() == Some(run.manifest_id.as_str())
                    && meta.run_id.as_ref() == Some(&run.run_id)
                    && meta.is_supported_version()
            });
            if target_record_exists {
                return Some(job.clone());
            }
            excluded.push((
                job.index,
                format!(
                    "matrix member {:?} is durably pinned to {:?}, outside the current host selection",
                    permit.member_id, permit.host
                ),
            ));
            None
        })
        .collect();
    (remaining, excluded)
}

/// Revalidates and drains one selected matrix run.
///
/// The selector, authority pin, immutable snapshot, target run IDs and member
/// permits are reread before placement. The selected caller cap may be lower
/// than the persisted run cap but cannot be raised here.
///
/// # Errors
///
/// Returns [`CoordinatedResumeError`] when approval identity changed, authority
/// reconciliation fails, or the coordinated drain cannot continue.
pub async fn resume_coordinated_manifest(
    client: &JobClient<'_>,
    coordinated: &CoordinatedResumption,
    options: &SubmitOptions,
    authority: &TokenAuthority,
    inventory: &[Host],
    observer: &dyn DrainObserver,
) -> Result<CoordinatedDrainReport, CoordinatedResumeError> {
    let fresh =
        revalidate_coordinated_selection(client, coordinated, options, authority, inventory)
            .await?;
    let (mut run, submission_identity, submission_owner, mut submission) =
        coordinated_resume_submission_progress(client, authority, inventory, fresh.record).await?;
    run_admission::reconcile_submission_progress_from_run(
        client,
        authority,
        inventory,
        &mut run,
        &mut submission,
        &submission_identity,
        &submission_owner,
    )
    .await?;
    let resumption = fresh.inner;
    let (remaining, excluded_reserved_pins) = exclude_reserved_pins_outside_selection(
        &resumption.remaining,
        &resumption.host_sets,
        &resumption.existing,
        &run,
    );
    let prepared = Prepared {
        manifest: resumption.manifest.clone(),
        planned: remaining,
        hosts: resumption.hosts.clone(),
        host_sets: resumption.host_sets.clone(),
        expression: resumption.manifest.manifest.on.clone(),
        max_parallel: resumption.max_parallel,
        text: String::new(),
        limits: coordinated.limits.clone(),
    };
    let mut run_options = options.clone();
    run_options.run_id = Some(coordinated.run_id.clone());
    let effective_environment = CapturedEnvironment::capture(&options.env_passthrough);
    let created_at_ms = run.created_at_ms;
    let earlier = drain_loop::resumption_prior_jobs(&resumption, Some(&run));
    let mut admission = RunMatrixAdmission {
        client,
        authority,
        inventory,
        record: &mut run,
        submission: Some(&mut submission),
        submission_identity: Some(&submission_identity),
        submission_owner: Some(&submission_owner),
        caller_cap: resumption.max_parallel,
    };
    run_admission::reconcile_reserved_submission_progress(&mut admission, &resumption.existing)
        .await?;
    let mut report = submit::drain_prepared_with_earlier(
        client,
        &prepared,
        &run_options,
        observer,
        coordinated.run_id.as_str(),
        Some(created_at_ms),
        &effective_environment,
        Some(&mut admission),
        earlier,
        &resumption.observation_hosts,
        false,
        // A resume answers now rather than waiting out another client.
        None,
    )
    .await?;
    report.unplaced.extend(excluded_reserved_pins);
    Ok(CoordinatedDrainReport {
        run_id: coordinated.run_id.clone(),
        report,
    })
}

async fn coordinated_resume_submission_progress(
    client: &JobClient<'_>,
    authority: &TokenAuthority,
    inventory: &[Host],
    run: RunRecord,
) -> Result<(RunRecord, TokenIdentity, TokenOwner, SubmissionRecord), CoordinatedResumeError> {
    let submission_identity =
        run.token_identity
            .clone()
            .ok_or_else(|| CoordinatedResumeError::Identity {
                manifest_id: run.manifest_id.clone(),
                run_id: run.run_id.clone(),
                detail: "the coordinated run has no durable submission identity".to_owned(),
            })?;
    let submission_owner = TokenOwner::try_new_at(
        run.run_id.as_str(),
        Some(&run.fingerprint),
        Some(run.created_at_ms),
    )
    .map_err(|error| CoordinatedResumeError::Client(JobClientError::Authority(error)))?;
    let submission = client
        .read_submission_record_with_identity(
            authority,
            inventory,
            &submission_identity,
            &submission_owner,
        )
        .await?
        .ok_or_else(|| CoordinatedResumeError::Identity {
            manifest_id: run.manifest_id.clone(),
            run_id: run.run_id.clone(),
            detail: "the coordinated run has no durable submission progress record".to_owned(),
        })?;
    record::validate_submission_record(&SubmissionRecordValidation {
        record: &submission,
        submission_id: run.run_id.as_str(),
        manifest_id: &run.manifest_id,
        kind: run.kind,
        fingerprint: &run.fingerprint,
        options: &run.options,
        members: &run.members,
        owner: &submission_owner,
    })
    .map_err(|error| CoordinatedResumeError::Identity {
        manifest_id: run.manifest_id.clone(),
        run_id: run.run_id.clone(),
        detail: error.to_string(),
    })?;
    if submission.progress.hook != SubmissionHookPhase::Completed {
        return Err(CoordinatedResumeError::Identity {
            manifest_id: run.manifest_id.clone(),
            run_id: run.run_id.clone(),
            detail: "the durable pre-launch hook is not complete; resume cannot launch this run"
                .to_owned(),
        });
    }
    Ok((run, submission_identity, submission_owner, submission))
}

pub(super) async fn revalidate_coordinated_selection(
    client: &JobClient<'_>,
    coordinated: &CoordinatedResumption,
    options: &SubmitOptions,
    authority: &TokenAuthority,
    inventory: &[Host],
) -> Result<CoordinatedResumption, CoordinatedResumeError> {
    if options.run_id != coordinated.requested_run_id {
        return Err(CoordinatedResumeError::Identity {
            manifest_id: coordinated.record.manifest_id.clone(),
            run_id: coordinated.run_id.clone(),
            detail: "the requested run selector changed after approval".to_owned(),
        });
    }
    let resolve = |expression: &str| -> Result<Vec<Host>, String> {
        if expression == coordinated.inner.manifest.manifest.on {
            return Ok(coordinated.inner.hosts.clone());
        }
        let names =
            coordinated.inner.host_sets.get(expression).ok_or_else(|| {
                format!("host expression {expression:?} was not in the selected run")
            })?;
        Ok(inventory
            .iter()
            .filter(|host| names.contains(&host.name))
            .cloned()
            .collect())
    };
    let caller_cap = coordinated.inner.max_parallel;
    let fresh = find_coordinated_resumption(
        client,
        authority,
        inventory,
        &coordinated.record.manifest_id,
        coordinated.requested_run_id.as_ref(),
        Some(caller_cap),
        &coordinated.limits,
        &resolve,
        options.concurrency,
        Some(&coordinated.inner.manifest.manifest.on),
    )
    .await
    .map_err(|error| match error {
        ResumeError::Client(error) => CoordinatedResumeError::Client(error),
        ResumeError::RunCapIncrease {
            run_id,
            persisted,
            requested,
        } => CoordinatedResumeError::CapIncrease {
            run_id,
            persisted,
            requested,
        },
        other => CoordinatedResumeError::Identity {
            manifest_id: coordinated.record.manifest_id.clone(),
            run_id: coordinated.run_id.clone(),
            detail: other.to_string(),
        },
    })?;
    if fresh.run_ids != coordinated.run_ids {
        return Err(CoordinatedResumeError::Identity {
            manifest_id: coordinated.record.manifest_id.clone(),
            run_id: coordinated.run_id.clone(),
            detail: "the coordinated run catalog changed after approval".to_owned(),
        });
    }
    Ok(fresh)
}

/// Finds a stored manifest and works out what a resume would still place.
///
/// The counterpart of [`prepare_submit`]: everything up to the point where a
/// face wants to say what it is about to do. The host resolution is the real
/// resolver rather than a name match against the hosts already in hand —
/// `@queues` and `%gpu` are expressions, and matching them by name would
/// quietly resolve to nothing.
///
/// `search_hosts` is where the stored manifest is looked for. The retained
/// jobs are read somewhere wider: on every host a point of the manifest could
/// have been placed on — the manifest's own `on` and every job's `on`,
/// resolved through `hosts_for` — as well as on `search_hosts`. A job's `on`
/// that no longer resolves adds nothing to that read set rather than failing
/// it; only the jobs still to place need their host set to resolve. A face with a
/// token authority searches the authority alone, and reading jobs only there
/// counted every point already running or finished on a worker as remaining,
/// so the resume launched it again.
///
/// `narrowing` is the caller's explicit host-set expression, resolved through
/// the same `hosts_for`, and it applies to the manifest this call loads, not
/// to one a face looked up separately. It *intersects* the placement: every
/// remaining job's candidates are its own `on` (the manifest's, or the job's)
/// resolved and then cut down to the narrowing, and a job left with none is
/// [`ResumeError::NarrowedAway`]. It never widens the placement, and it never
/// shrinks the read: retained jobs are still read on every host above, so a
/// point running on a healthy host the narrowing leaves out is still counted
/// and is not placed again inside the narrowing.
///
/// Every one of those hosts must answer, both for the manifest search and for
/// the retained jobs: a host that does not is [`ResumeError::Unreachable`],
/// never a host with nothing on it. The one exception is a read host
/// that did not answer and that an explicit narrowing leaves out: the operator
/// has said that host is gone for good, so the resume proceeds and names it in
/// [`Resumption::unread_excluded`]. A host inside the narrowing, or any host
/// when there is no narrowing, still refuses. A job directory removed between
/// the poll and its metadata read is skipped, since it is definitively gone;
/// one still there whose metadata cannot be read is
/// [`ResumeError::UnreadableRecord`]. `concurrency` bounds the fan-out of the
/// retained-job reads; callers pass their configured contact concurrency.
///
/// # Errors
///
/// [`ResumeError`], one variant per stage.
#[allow(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "resume discovery reads, validates, and narrows one durable recovery snapshot"
)]
pub async fn find_resumption(
    client: &JobClient<'_>,
    search_hosts: &[Host],
    manifest_id: &str,
    max_parallel: Option<usize>,
    limits: &Limits,
    // `Sync` because this reference is held across an await: the future has to
    // be `Send` for a server face to spawn it.
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, String> + Sync),
    concurrency: usize,
    narrowing: Option<&str>,
) -> Result<Resumption, ResumeError> {
    // Resolved first, so a narrowing that does not resolve is refused before
    // any host is asked anything.
    let narrowed: Option<BTreeSet<String>> = narrowing
        .map(|expression| {
            hosts_for(expression).map(|hosts| hosts.into_iter().map(|host| host.name).collect())
        })
        .transpose()
        .map_err(ResumeError::Hosts)?;
    let (found_on, text) = match client
        .find_manifest_counted(search_hosts, manifest_id)
        .await
    {
        ManifestSearch::Found { host, text } => (host, text),
        ManifestSearch::Missing => {
            return Err(ResumeError::NotStored {
                name: manifest_id.to_owned(),
            });
        }
        // Not stored on any host that answered is not "not stored": the copy
        // may be on a host that did not.
        ManifestSearch::Unanswered(unanswered) => {
            return Err(
                ResumeError::unreachable(manifest_id, unanswered).unwrap_or_else(|| {
                    ResumeError::NotStored {
                        name: manifest_id.to_owned(),
                    }
                }),
            );
        }
    };
    find_resumption_from_snapshot(
        client,
        search_hosts,
        manifest_id,
        found_on,
        text,
        max_parallel,
        limits,
        hosts_for,
        concurrency,
        narrowed,
        narrowing,
        None,
    )
    .await
}

#[allow(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "resume discovery reads, validates, and narrows one durable recovery snapshot"
)]
async fn find_resumption_from_snapshot(
    client: &JobClient<'_>,
    search_hosts: &[Host],
    manifest_id: &str,
    found_on: String,
    text: String,
    max_parallel: Option<usize>,
    limits: &Limits,
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, String> + Sync),
    concurrency: usize,
    narrowed: Option<BTreeSet<String>>,
    narrowing: Option<&str>,
    coordinated_run_id: Option<&RunId>,
) -> Result<Resumption, ResumeError> {
    let stored = |detail: String| ResumeError::Stored {
        host: found_on.clone(),
        detail,
    };
    let manifest = Manifest::from_toml(&text).map_err(|e| stored(e.to_string()))?;
    let planned = manifest
        .expand(limits.max_jobs_per_manifest)
        .map_err(|e| stored(e.to_string()))?;
    let expression = manifest.manifest.on.clone();
    let manifest_hosts = hosts_for(&expression).map_err(ResumeError::Hosts)?;

    let read_hosts = observation_hosts(
        &planned,
        &expression,
        &manifest_hosts,
        search_hosts,
        hosts_for,
    );
    // Complete or refused, except for a host the explicit narrowing
    // leaves out: that one is named, not refused. The read itself is never
    // narrowed, so a host that answers is always counted.
    let mut read = client
        .jobs_of_manifest_counted(&read_hosts, manifest_id, concurrency.max(1))
        .await;
    let unread_excluded = filter_snapshot_read(&mut read, coordinated_run_id, narrowed.as_ref());
    if let Some(error) = ResumeError::incomplete_read(manifest_id, &mut read) {
        return Err(error);
    }
    let existing: Vec<(String, JobMeta, JobStatus)> = read
        .jobs
        .into_iter()
        .map(|job| (job.host, job.meta, job.status))
        .collect();
    let liveness_errors: BTreeMap<(String, JobId), String> = read
        .liveness_errors
        .into_iter()
        .map(|(key, error)| ((key.host, key.job_id), error))
        .collect();
    let remaining = remaining_after(&planned, &existing);

    let PlacementScope {
        hosts: mut candidates,
        mut host_sets,
    } = placement::resolve_job_host_sets(&remaining, &manifest_hosts, &expression, hosts_for)
        .map_err(ResumeError::Hosts)?;
    if let (Some(narrowed), Some(narrowing)) = (&narrowed, narrowing)
        && let Some(on) = narrow_placement(narrowed, &mut candidates, &mut host_sets)
    {
        return Err(ResumeError::NarrowedAway {
            name: manifest_id.to_owned(),
            on,
            narrowing: narrowing.to_owned(),
        });
    }
    Ok(Resumption {
        found_on,
        max_parallel: prepare::bounded_parallelism(max_parallel, &manifest, limits),
        manifest,
        planned,
        existing,
        liveness_errors,
        remaining,
        hosts: candidates,
        observation_hosts: read_hosts,
        host_sets,
        unread_excluded,
    })
}

/// Resolves every host that may contain a retained job, plus the search hosts.
fn observation_hosts(
    planned: &[PlannedJob],
    expression: &str,
    manifest_hosts: &[Host],
    search_hosts: &[Host],
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, String> + Sync),
) -> Vec<Host> {
    // Resolve leniently for reading. A job expression that no longer resolves
    // contributes no hosts; placement of remaining jobs stays strict.
    let mut read_hosts = manifest_hosts.to_vec();
    for job_expression in planned
        .iter()
        .map(|job| job.on.as_str())
        .filter(|on| *on != expression)
    {
        if let Ok(resolved) = hosts_for(job_expression) {
            extend_unique_hosts(&mut read_hosts, resolved);
        }
    }
    extend_unique_hosts(&mut read_hosts, search_hosts.iter().cloned());
    read_hosts
}

/// Adds hosts whose names are not already in the observation set.
fn extend_unique_hosts(hosts: &mut Vec<Host>, additions: impl IntoIterator<Item = Host>) {
    for host in additions {
        if !hosts.iter().any(|known| known.name == host.name) {
            hosts.push(host);
        }
    }
}

/// Applies run identity and narrowing filters to a retained-job read.
fn filter_snapshot_read(
    read: &mut ManifestJobs,
    coordinated_run_id: Option<&RunId>,
    narrowed: Option<&BTreeSet<String>>,
) -> Vec<String> {
    if let Some(run_id) = coordinated_run_id {
        read.jobs
            .retain(|job| job.meta.run_id.as_ref() == Some(run_id));
    }
    let mut unread_excluded = Vec::new();
    if let Some(narrowed) = narrowed {
        read.unreachable.retain(|entry| {
            let inside = narrowed.contains(&entry.host);
            if !inside {
                unread_excluded.push(entry.host.clone());
            }
            inside
        });
    }
    unread_excluded
}

/// Cuts a resume's placement down to the caller's narrowing.
///
/// An intersection, per job expression: the narrowing selects among the hosts
/// each remaining job may already use. Returns the first job expression it
/// leaves with no host, which the caller refuses as
/// [`ResumeError::NarrowedAway`] rather than sending that job somewhere its
/// manifest never named.
fn narrow_placement(
    narrowed: &BTreeSet<String>,
    candidates: &mut Vec<Host>,
    host_sets: &mut BTreeMap<String, BTreeSet<String>>,
) -> Option<String> {
    for (on, names) in host_sets.iter_mut() {
        names.retain(|name| narrowed.contains(name));
        if names.is_empty() {
            return Some(on.clone());
        }
    }
    candidates.retain(|host| narrowed.contains(&host.name));
    None
}

/// Legacy manifest-resume entrypoint retained as a fail-closed compatibility API.
///
/// Use [`resume_coordinated_manifest`] to resume work from a selected run.
///
/// # Errors
///
/// Always returns [`JobClientError::RunAuthorityRequired`].
pub async fn resume_manifest(
    client: &JobClient<'_>,
    resumption: &Resumption,
    options: &SubmitOptions,
    observer: &dyn DrainObserver,
) -> Result<DrainReport, JobClientError> {
    let _ = (client, resumption, options, observer);
    Err(JobClientError::RunAuthorityRequired)
}

/// The planned jobs a resume still has to place.
///
/// A matrix point is identified by its axis values: the cartesian product makes
/// each combination unique, so two jobs with the same axes are the same point.
/// Anything already launched — running, finished, *or lost* — is not re-queued.
/// `lost` is the interesting one: it means the host stopped being able to say
/// what happened, not that nothing happened, and a job that wrote half a
/// checkpoint before its machine rebooted must not be silently started again
/// beside itself. Re-running a lost point is a decision, and `submit` is where
/// a person makes it.
#[must_use]
pub fn remaining_after(
    planned: &[PlannedJob],
    existing: &[(String, JobMeta, JobStatus)],
) -> Vec<PlannedJob> {
    let done: HashSet<String> = existing
        .iter()
        .map(|(_, meta, _)| axes_key(&meta.axes))
        .collect();
    planned
        .iter()
        .filter(|job| !done.contains(&axes_key(&job.axes)))
        .cloned()
        .collect()
}

/// A matrix point's identity, as a string that cannot be forged.
///
/// Length-prefixed rather than delimiter-joined. An axis value is whatever a
/// manifest author typed, so any separator can also appear *inside* a value:
/// joining on one lets two different points produce the same key, and a
/// collision here does not raise an error — it silently drops a job from what
/// [`remaining_after`] decides is left to run. Counting bytes first removes the
/// question. The `BTreeMap` gives the ordering.
#[must_use]
pub fn axes_key(axes: &BTreeMap<String, String>) -> String {
    use std::fmt::Write as _;

    let mut key = String::new();
    for (k, v) in axes {
        let _ = write!(key, "{}:{k}={}:{v};", k.len(), v.len());
    }
    key
}
