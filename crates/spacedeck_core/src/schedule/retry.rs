//! Retry validation: coordinated and gang retry preflight, acknowledgement
//! evidence and matrix narrowing.

use std::collections::BTreeMap;

use crate::inventory::Host;
use crate::job::{JobId, JobStatus};
use crate::jobs::{JobClient, JobClientError};

use super::{PreparedGang, SubmitError, SubmitOptions};

#[cfg(test)]
use super::Prepared;
#[cfg(test)]
use crate::manifest::PlannedJob;

pub(super) fn validate_coordinated_retry(
    actual: &crate::run::RunRecord,
    proposed: &crate::run::RunRecord,
    actual_snapshot: &[u8],
    proposed_snapshot: &[u8],
    options: &SubmitOptions,
) -> Result<(), SubmitError> {
    let requested_cap = proposed.options.max_parallel;
    if requested_cap > actual.options.max_parallel {
        return Err(SubmitError::RunCapIncrease {
            run_id: actual.run_id.clone(),
            persisted: actual.options.max_parallel,
            requested: requested_cap,
        });
    }
    let mut actual_options = actual.options.clone();
    let proposed_options = proposed.options.clone();
    actual_options.max_parallel = proposed_options.max_parallel;
    if actual.run_id != proposed.run_id
        || actual.manifest_id != proposed.manifest_id
        || actual.kind != proposed.kind
        || actual.fingerprint != proposed.fingerprint
        || actual_options != proposed_options
        || actual.snapshot_digest != crate::jobs::run::run_snapshot_digest(actual_snapshot)
        || actual.snapshot_digest != crate::jobs::run::run_snapshot_digest(proposed_snapshot)
        || actual.authority != proposed.authority
        || proposed.candidates.iter().any(|candidate| {
            !actual
                .candidates
                .iter()
                .any(|original| original == candidate)
        })
        || !coordinated_members_match(&actual.members, &proposed.members)
        || actual.token_identity != proposed.token_identity
    {
        return Err(SubmitError::Client(JobClientError::RunSidecarProtocol {
            host: actual.authority.locator.clone(),
            message: "retry differs from the immutable coordinated run identity".to_owned(),
        }));
    }
    if options
        .run_id
        .as_ref()
        .is_some_and(|selected| selected != &actual.run_id)
    {
        return Err(SubmitError::RunIdNotSelectable);
    }
    Ok(())
}

/// Compares immutable member facts while allowing a target to be pinned after
/// the initial coordinated record was created. `RunRecord` validates that any
/// resolved host is an original candidate and agrees with its permit.
pub(super) fn coordinated_members_match(
    actual: &[crate::token::SubmissionMember],
    proposed: &[crate::token::SubmissionMember],
) -> bool {
    actual.len() == proposed.len()
        && actual.iter().zip(proposed).all(|(actual, proposed)| {
            actual.id == proposed.id
                && actual.ordinal == proposed.ordinal
                && actual.local_rank == proposed.local_rank
                && actual.slots == proposed.slots
                && proposed
                    .host
                    .as_ref()
                    .is_none_or(|host| actual.host.as_ref() == Some(host))
        })
}

fn token_execution_unknown(
    record: &crate::token::SubmissionRecord,
    detail: impl Into<String>,
) -> SubmitError {
    SubmitError::TokenExecutionUnknown {
        token: record.submission_id.clone(),
        owner: record.submission_id.clone(),
        detail: detail.into(),
    }
}

/// Confirms that every acknowledged rank in a partial coordinated retry is
/// still attributable and live before another rank can be launched.
///
/// Acknowledgement is a target fact, not only a durable record. A rank whose
/// launch succeeded but whose permit CAS then failed (or whose client stopped
/// first) keeps only a Reserved permit, and the launch path would later
/// accept its deterministic id as an existing job without asking whether it
/// still runs. Such ranks are found by probing each Reserved rank's
/// deterministic id on its pinned target and are reconciled exactly like
/// recorded ones; an unreadable probe refuses the retry.
pub(super) async fn preflight_partial_gang_retry(
    client: &JobClient<'_>,
    hosts: &[Host],
    run: &crate::run::RunRecord,
    submission: &crate::token::SubmissionRecord,
    admission: &crate::gang::Admission,
    gang_id: &str,
    run_id: &crate::run::RunId,
) -> Result<(), SubmitError> {
    let unknown = |detail: String| SubmitError::RunProgressUnknown {
        run_id: run_id.clone(),
        detail,
    };
    let recorded = recorded_gang_acknowledgements(run, submission, admission).map_err(unknown)?;
    // Every acknowledgement durably recorded is a fully recorded idempotent
    // retry; it launches no new peer and keeps its existing behavior.
    if recorded.len() == admission.assignments.len() {
        return Ok(());
    }
    let unrecorded =
        unrecorded_gang_acknowledgements(client, hosts, run, admission, run_id, &recorded)
            .await
            .map_err(unknown)?;
    let mut ranks = recorded;
    ranks.extend(unrecorded.iter().copied());
    // Nothing acknowledged is an initial launch. Otherwise at least one rank
    // is unrecorded, and the launch path would accept its existing job without
    // asking whether it still runs, so reconcile every acknowledged rank even
    // when they cover all assignments (for example a one-rank gang).
    if ranks.is_empty() {
        return Ok(());
    }
    let peers = pinned_gang_retry_peers(
        hosts,
        run,
        submission,
        admission,
        run_id,
        &ranks,
        &unrecorded,
    )
    .map_err(unknown)?;
    validate_gang_retry_metadata(client, run, run_id, gang_id, &peers)
        .await
        .map_err(unknown)?;
    validate_gang_retry_liveness(client, run_id, &peers)
        .await
        .map_err(unknown)
}

#[derive(Debug)]
struct AcknowledgedGangPeer<'a> {
    rank: u32,
    job_id: JobId,
    host: &'a Host,
}

/// Ranks whose acknowledgement is durably recorded: a Submitted permit or a
/// launched submission member.
fn recorded_gang_acknowledgements(
    run: &crate::run::RunRecord,
    submission: &crate::token::SubmissionRecord,
    admission: &crate::gang::Admission,
) -> Result<std::collections::BTreeSet<u32>, String> {
    let expected_world = u32::try_from(admission.assignments.len()).unwrap_or(u32::MAX);
    if admission.world_size != expected_world {
        return Err(format!(
            "gang admission world size {} does not match {} ranks",
            admission.world_size,
            admission.assignments.len()
        ));
    }
    if submission
        .admission
        .as_ref()
        .is_none_or(|saved| saved.world_size != admission.world_size)
    {
        return Err("saved gang world size does not match its immutable admission".to_owned());
    }
    let mut acknowledged = std::collections::BTreeSet::new();
    for permit in &run.permits {
        if permit.state == crate::run::RunPermitState::Submitted {
            let Some(rank) = permit
                .member_id
                .strip_prefix("gang-rank:")
                .and_then(|rank| rank.parse::<u32>().ok())
            else {
                return Err(format!(
                    "submitted permit has unknown gang member {:?}",
                    permit.member_id
                ));
            };
            acknowledged.insert(rank);
        }
    }
    for id in &submission.progress.launched_members {
        let Some(rank) = id
            .strip_prefix("gang-rank:")
            .and_then(|rank| rank.parse::<u32>().ok())
        else {
            return Err(format!("submission records unknown launched member {id:?}"));
        };
        acknowledged.insert(rank);
    }
    if let Some(rank) = acknowledged
        .iter()
        .find(|rank| !admission.assignments.iter().any(|item| item.rank == **rank))
    {
        return Err(format!("acknowledgement names unknown gang rank {rank}"));
    }
    Ok(acknowledged)
}

/// Ranks that hold only a Reserved permit although their deterministic job
/// exists on the pinned target. Absence means the rank never launched; an
/// indeterminate or failed probe cannot tell and therefore refuses.
async fn unrecorded_gang_acknowledgements(
    client: &JobClient<'_>,
    hosts: &[Host],
    run: &crate::run::RunRecord,
    admission: &crate::gang::Admission,
    run_id: &crate::run::RunId,
    recorded: &std::collections::BTreeSet<u32>,
) -> Result<std::collections::BTreeSet<u32>, String> {
    let mut unrecorded = std::collections::BTreeSet::new();
    for assignment in &admission.assignments {
        if recorded.contains(&assignment.rank) {
            continue;
        }
        let id = format!("gang-rank:{}", assignment.rank);
        let Some(permit) = run.permits.iter().find(|permit| permit.member_id == id) else {
            // Gang permits are reserved in one transaction before any launch,
            // so an unreserved rank cannot have reached its target.
            continue;
        };
        if permit.state != crate::run::RunPermitState::Reserved {
            continue;
        }
        let expected_job = crate::token::stable_job_id(run_id.as_str(), &id, run.created_at_ms);
        if permit.job_id != expected_job.to_string() || permit.host != assignment.host {
            return Err(format!(
                "reserved rank {} does not match its durable job and host pin",
                assignment.rank
            ));
        }
        let Some(host) = hosts.iter().find(|host| host.name == assignment.host) else {
            return Err(format!("pinned host {:?} is unavailable", assignment.host));
        };
        match client.deterministic_job_state(host, &expected_job).await {
            Ok(crate::jobs::ExistingJobState::Absent) => {}
            Ok(crate::jobs::ExistingJobState::Present) => {
                unrecorded.insert(assignment.rank);
            }
            Ok(crate::jobs::ExistingJobState::Indeterminate { reason }) => {
                return Err(format!(
                    "cannot establish whether reserved rank {} launched on {:?}: {reason}",
                    assignment.rank, host.name
                ));
            }
            Err(error) => {
                return Err(format!(
                    "cannot probe reserved rank {} on {:?}: {error}",
                    assignment.rank, host.name
                ));
            }
        }
    }
    Ok(unrecorded)
}

fn pinned_gang_retry_peers<'a>(
    hosts: &'a [Host],
    run: &crate::run::RunRecord,
    submission: &crate::token::SubmissionRecord,
    admission: &crate::gang::Admission,
    run_id: &crate::run::RunId,
    ranks: &std::collections::BTreeSet<u32>,
    unrecorded: &std::collections::BTreeSet<u32>,
) -> Result<Vec<AcknowledgedGangPeer<'a>>, String> {
    let mut peers = Vec::new();
    for rank in ranks {
        let Some(assignment) = admission.assignments.iter().find(|item| item.rank == *rank) else {
            return Err(format!("acknowledgement names unknown gang rank {rank}"));
        };
        let id = format!("gang-rank:{rank}");
        let expected_job = crate::token::stable_job_id(run_id.as_str(), &id, run.created_at_ms);
        let Some(permit) = run.permits.iter().find(|permit| permit.member_id == id) else {
            return Err(format!(
                "acknowledged rank {rank} has no retained run permit"
            ));
        };
        let expected_state = if unrecorded.contains(rank) {
            crate::run::RunPermitState::Reserved
        } else {
            crate::run::RunPermitState::Submitted
        };
        if permit.state != expected_state
            || permit.job_id != expected_job.to_string()
            || permit.host != assignment.host
        {
            return Err(format!(
                "acknowledged rank {rank} does not match its durable job and host pin"
            ));
        }
        let Some(member) = submission
            .admission
            .as_ref()
            .and_then(|saved| saved.members.iter().find(|item| item.id == id))
        else {
            return Err(format!(
                "acknowledged rank {rank} is absent from saved admission"
            ));
        };
        if member.host.as_deref() != Some(assignment.host.as_str()) {
            return Err(format!(
                "saved host pin for acknowledged rank {rank} changed"
            ));
        }
        let Some(host) = hosts.iter().find(|host| host.name == assignment.host) else {
            return Err(format!("pinned host {:?} is unavailable", assignment.host));
        };
        peers.push(AcknowledgedGangPeer {
            rank: *rank,
            job_id: expected_job,
            host,
        });
    }
    Ok(peers)
}

async fn validate_gang_retry_metadata(
    client: &JobClient<'_>,
    run: &crate::run::RunRecord,
    run_id: &crate::run::RunId,
    gang_id: &str,
    peers: &[AcknowledgedGangPeer<'_>],
) -> Result<(), String> {
    // One framed metadata batch per host, as the liveness check polls once per
    // host: a packed gang otherwise paid one exec per acknowledged rank.
    let mut by_host: BTreeMap<&str, (&Host, Vec<&AcknowledgedGangPeer<'_>>)> = BTreeMap::new();
    for peer in peers {
        by_host
            .entry(&peer.host.name)
            .or_insert_with(|| (peer.host, Vec::new()))
            .1
            .push(peer);
    }
    for (host_name, (host, expected)) in by_host {
        let ids: Vec<JobId> = expected.iter().map(|peer| peer.job_id.clone()).collect();
        // `check` sees each judged record in `ids` order, so the number seen
        // names the rank a read failure belongs to, and refusing a mismatch
        // ends the walk where the per-rank loop stopped.
        let mut seen = 0;
        let mut mismatch = None;
        let walked = client
            .check_meta_records(host, &ids, |id, meta| {
                let Some(peer) = expected.get(seen).copied() else {
                    return Ok(());
                };
                seen += 1;
                if !meta.is_supported_version()
                    || meta.job_id.as_str() != peer.job_id.as_str()
                    || meta.run_id.as_ref() != Some(run_id)
                    || meta.manifest_id.as_deref() != Some(run.manifest_id.as_str())
                    || meta.gang_id.as_deref() != Some(gang_id)
                    || meta.rank != Some(peer.rank)
                    || meta.host != peer.host.name
                {
                    mismatch = Some(peer.rank);
                    return Err(crate::jobs::JobClientError::CorruptMetadata {
                        id: id.to_string(),
                        host: host_name.to_owned(),
                        message: "does not match its saved run".to_owned(),
                    });
                }
                Ok(())
            })
            .await;
        if let Some(rank) = mismatch {
            return Err(format!(
                "acknowledged rank {rank} metadata does not match its saved run, member, rank, or host"
            ));
        }
        if let Err(error) = walked {
            let rank = expected
                .get(seen)
                .map_or_else(String::new, |peer| format!(" {}", peer.rank));
            return Err(format!(
                "cannot read acknowledged rank{rank} metadata on {host_name:?}: {error}"
            ));
        }
    }
    Ok(())
}

async fn validate_gang_retry_liveness(
    client: &JobClient<'_>,
    run_id: &crate::run::RunId,
    peers: &[AcknowledgedGangPeer<'_>],
) -> Result<(), String> {
    let mut by_host: BTreeMap<&str, (&Host, Vec<&AcknowledgedGangPeer<'_>>)> = BTreeMap::new();
    for peer in peers {
        by_host
            .entry(&peer.host.name)
            .or_insert_with(|| (peer.host, Vec::new()))
            .1
            .push(peer);
    }
    for (host_name, (host, expected)) in by_host {
        let extra: Vec<JobId> = expected.iter().map(|peer| peer.job_id.clone()).collect();
        let poll = client
            .poll_scoped(host, &extra, crate::launch::PollScope::Active)
            .await
            .map_err(|error| format!("cannot poll acknowledged peers on {host_name:?}: {error}"))?;
        for peer in expected {
            let matches: Vec<_> = poll
                .jobs
                .iter()
                .filter(|observation| observation.id.as_str() == peer.job_id.as_str())
                .collect();
            if matches.is_empty() {
                return Err(format!(
                    "acknowledged rank {} is missing from poll on {host_name:?}",
                    peer.rank
                ));
            }
            if matches.len() > 2
                || matches.iter().any(|observation| {
                    observation.run_id_error.is_some()
                        || observation.run_id.as_ref() != Some(run_id)
                        || observation.liveness_error.is_some()
                        || match &observation.status {
                            JobStatus::Running => !observation.group_alive,
                            JobStatus::Launching => !observation.supervisor_alive,
                            _ => true,
                        }
                })
            {
                return Err(format!(
                    "acknowledged rank {} on {host_name:?} is terminal, diagnostic, mismatched, or not affirmatively live",
                    peer.rank
                ));
            }
        }
    }
    Ok(())
}

/// Refuses a pending or partially admitted gang retry whose durable rank pin
/// falls outside the current explicit selection. A pending gang is admitted
/// only from the intersection of the current and immutable candidate sets.
pub(super) fn validate_gang_admission_selection(
    record: &crate::token::SubmissionRecord,
    prepared: &PreparedGang,
) -> Result<(), SubmitError> {
    let Some(admission) = &record.admission else {
        return Ok(());
    };
    for member in &admission.members {
        let Some(host) = member.host.as_deref() else {
            return Err(token_execution_unknown(
                record,
                format!("gang member {:?} has no pinned host", member.id),
            ));
        };
        let Some(rank) = member
            .id
            .strip_prefix("gang-rank:")
            .and_then(|rank| rank.parse::<u32>().ok())
            .and_then(|rank| {
                prepared
                    .plan
                    .ranks
                    .iter()
                    .find(|candidate| candidate.rank == rank)
            })
        else {
            return Err(token_execution_unknown(
                record,
                format!(
                    "durable admission names unknown gang member {:?}",
                    member.id
                ),
            ));
        };
        let selected = prepared
            .hosts
            .iter()
            .any(|candidate| candidate.name == host)
            && rank.on.as_ref().is_none_or(|expression| {
                prepared
                    .host_sets
                    .get(expression)
                    .is_some_and(|names| names.contains(host))
            });
        if !selected {
            return Err(token_execution_unknown(
                record,
                format!(
                    "gang member {:?} is pinned to {host:?}, outside the current host selection",
                    member.id
                ),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn retry_submission_hosts(
    record: &crate::token::SubmissionRecord,
    original_hosts: Vec<Host>,
    current_hosts: &[Host],
    has_remaining: bool,
) -> Result<Vec<Host>, SubmitError> {
    let current_names: std::collections::BTreeSet<&str> = current_hosts
        .iter()
        .map(|host| host.name.as_str())
        .collect();
    let submission_hosts: Vec<Host> = original_hosts
        .into_iter()
        .filter(|host| current_names.contains(host.name.as_str()))
        .collect();
    if has_remaining && submission_hosts.is_empty() {
        return Err(token_execution_unknown(
            record,
            "the current candidate set has no host in common with the immutable submission candidates",
        ));
    }
    Ok(submission_hosts)
}

#[cfg(test)]
type MatrixRetryPlan = (Vec<PlannedJob>, Vec<(usize, String)>);

#[cfg(test)]
pub(super) fn narrow_matrix_retry(
    record: &crate::token::SubmissionRecord,
    prepared: &Prepared,
    planned: Vec<PlannedJob>,
) -> Result<MatrixRetryPlan, SubmitError> {
    let Some(admission) = &record.admission else {
        return Ok((planned, Vec::new()));
    };
    for member in &admission.members {
        let launched = record
            .progress
            .launched_members
            .iter()
            .any(|id| id == &member.id);
        if !launched
            && !prepared
                .planned
                .iter()
                .any(|job| format!("matrix:{}", job.index) == member.id)
        {
            return Err(token_execution_unknown(
                record,
                format!(
                    "durable admission names unknown matrix member {:?}",
                    member.id
                ),
            ));
        }
    }
    let mut remaining = Vec::with_capacity(planned.len());
    let mut unplaced = Vec::new();
    for job in planned {
        let member_id = format!("matrix:{}", job.index);
        if record
            .progress
            .launched_members
            .iter()
            .any(|member| member == &member_id)
        {
            continue;
        }
        let Some(member) = admission
            .members
            .iter()
            .find(|member| member.id == member_id)
        else {
            remaining.push(job);
            continue;
        };
        let Some(host) = member.host.as_deref() else {
            return Err(token_execution_unknown(
                record,
                format!("matrix member {member_id:?} has no pinned host"),
            ));
        };
        let selected = prepared.host_sets.get(&job.on).is_some_and(|names| {
            names.contains(host)
                && prepared
                    .hosts
                    .iter()
                    .any(|candidate| candidate.name == host)
        });
        if selected {
            remaining.push(job);
        } else {
            unplaced.push((
                job.index,
                format!(
                    "matrix member {:?} is durably pinned to {host:?}, outside the current host selection",
                    member.id
                ),
            ));
        }
    }
    Ok((remaining, unplaced))
}

/// Classifies a failed manifest publication without changing the claim that
/// preceded it.
///
/// `JobClient::store_manifest` returns a normal typed command/transport error
/// for a write that is known not to have completed. A timeout, a channel with
/// no exit status, or a bounded response that was cut off can also mean that
/// the target completed the atomic rename and only the acknowledgement was
/// lost. Those outcomes are deliberately surfaced as indeterminate so a
/// caller cannot retry by claiming a new home or launch around the missing
/// response.
#[cfg(test)]
pub(super) fn manifest_store_error(
    host: &Host,
    manifest_id: &str,
    source: JobClientError,
) -> SubmitError {
    if manifest_store_is_indeterminate(&source) {
        SubmitError::ManifestStoreIndeterminate {
            manifest_id: manifest_id.to_owned(),
            host: host.name.clone(),
            source: Box::new(source),
        }
    } else {
        SubmitError::ManifestStore {
            manifest_id: manifest_id.to_owned(),
            host: host.name.clone(),
            source: Box::new(source),
        }
    }
}

/// Whether the target may have published the manifest before its answer was
/// lost.
#[cfg(test)]
fn manifest_store_is_indeterminate(error: &JobClientError) -> bool {
    match error {
        JobClientError::Transport(crate::transport::TransportError::TimedOut { .. }) => true,
        JobClientError::RemoteFailed { exit, stderr, .. } => {
            *exit < 0
                || stderr.contains("response exceeded the output ceiling")
                // Older JobClient implementations collapse a missing
                // `result=stored` acknowledgement into this generic message.
                // Treat it conservatively until the storage seam can preserve
                // the target's exact result separately.
                || stderr == "the target could not decode the manifest"
        }
        _ => false,
    }
}
