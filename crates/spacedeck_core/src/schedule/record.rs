//! Durable submission and run records: identities, fingerprints, members and
//! the checks that bind a retry to them.

use crate::inventory::Host;
use crate::jobs::{JobClient, JobClientError};
use crate::manifest::{Manifest, PlannedJob};

use super::{
    InitialRunIdentity, PreparedSubmission, SubmissionRecordValidation, SubmitError, SubmitOptions,
    retry,
};
use crate::env::CapturedEnvironment;
use crate::gang::{Admission, Assignment, GangPlan};
use crate::inventory::LocalIdentity;
use crate::jobs::run;
use crate::manifest::ManifestKind;
use crate::run::RunRecord;
use crate::token::{
    SubmissionAdmission, SubmissionCandidateHost, SubmissionMember, SubmissionOptions,
    SubmissionRecord, TokenAuthority, TokenIdentity, TokenOwner,
};
use crate::{launch, token};

/// Computes the immutable identity bound to an idempotency token.
///
/// The manifest fingerprint alone is insufficient: changing the effective
/// degraded-job policy, tenant cap, or passthrough names changes what reaches a
/// target. The passthrough digest includes each requested name's presence and
/// value, while the raw values remain in the private launch channel and never
/// enter owner metadata.
pub(super) fn effective_submission_fingerprint(
    manifest: &Manifest,
    options: &SubmitOptions,
    kind: ManifestKind,
    effective_environment: &CapturedEnvironment,
) -> Result<String, SubmitError> {
    let manifest_fingerprint = manifest
        .effective_fingerprint()
        .map_err(|error| SubmitError::Fingerprint(error.to_string()))?;
    let kind = kind.to_string();
    let allow_degraded = options.allow_degraded.to_string();
    let drain_to_completion = options.drain_to_completion.to_string();
    let retention_days = options.retention_days.to_string();
    let concurrency = options.concurrency.to_string();
    let max_tenants = options
        .max_tenants
        .map_or_else(|| "none".to_owned(), |value| value.to_string());
    let env_passthrough = effective_environment.fingerprint();
    Ok(token::fingerprint_fields(&[
        ("manifest", manifest_fingerprint.as_bytes()),
        ("kind", kind.as_bytes()),
        ("allow_degraded", allow_degraded.as_bytes()),
        ("drain_to_completion", drain_to_completion.as_bytes()),
        ("retention_days", retention_days.as_bytes()),
        ("concurrency", concurrency.as_bytes()),
        ("max_tenants", max_tenants.as_bytes()),
        ("env_passthrough", env_passthrough.as_bytes()),
    ]))
}

pub(super) fn owner_display(owner: &TokenOwner) -> Result<String, SubmitError> {
    owner
        .decode_owner()
        .map_err(|error| SubmitError::Client(JobClientError::Authority(error)))
}

/// Builds the identity that is persisted in an authority owner record and
/// reused by every retry of the same effective submission.
pub(super) fn submission_identity(
    manifest_id: &str,
    kind: ManifestKind,
    token: &str,
    fingerprint: &str,
) -> String {
    token::stable_submission_id(manifest_id, &kind.to_string(), token, fingerprint)
}

/// The non-secret scheduler choices retained by a durable submission record.
fn submission_record_options(
    max_parallel: usize,
    manifest: &Manifest,
    options: &SubmitOptions,
) -> SubmissionOptions {
    SubmissionOptions {
        allow_degraded: options.allow_degraded,
        drain_to_completion: options.drain_to_completion,
        max_parallel,
        max_tenants: options.max_tenants,
        retention_days: options.retention_days,
        log_cap_bytes: manifest
            .manifest
            .log_cap_bytes
            .unwrap_or(launch::DEFAULT_LOG_CAP_BYTES),
        env_passthrough: options.env_passthrough.clone(),
    }
}

fn matrix_submission_members(planned: &[PlannedJob]) -> Result<Vec<SubmissionMember>, SubmitError> {
    planned
        .iter()
        .map(|job| {
            let ordinal = u32::try_from(job.index).map_err(|_| {
                SubmitError::Fingerprint("matrix member index exceeds u32".to_owned())
            })?;
            Ok(SubmissionMember::new(
                format!("matrix:{}", job.index),
                ordinal,
            ))
        })
        .collect()
}

fn gang_submission_members(plan: &GangPlan) -> Vec<SubmissionMember> {
    plan.ranks
        .iter()
        .map(|rank| SubmissionMember::new(format!("gang-rank:{}", rank.rank), rank.rank))
        .collect()
}

pub(super) async fn initial_run_record(
    client: &JobClient<'_>,
    prepared: &PreparedSubmission,
    options: &SubmitOptions,
    authority: &TokenAuthority,
    inventory: &[Host],
    identity: InitialRunIdentity<'_>,
) -> Result<(RunRecord, TokenIdentity), SubmitError> {
    let manifest = prepared.manifest();
    let candidate_identities = capture_submission_host_identities(client, prepared.hosts()).await?;
    let pin = client
        .measure_run_authority_pin(Some(authority), inventory)
        .await?;
    let token = options.token.as_deref().filter(|token| !token.is_empty());
    let private_token = token.map_or_else(
        || format!("spacedeck-internal-run-{}", identity.run_id.as_str()),
        str::to_owned,
    );
    let token_identity = authority
        .token(&private_token)
        .map_err(|error| SubmitError::Client(JobClientError::Authority(error)))?;
    let members = match prepared {
        PreparedSubmission::Matrix(matrix) => matrix_submission_members(&matrix.planned)?,
        PreparedSubmission::Gang(gang) => gang_submission_members(&gang.plan),
    };
    let record = RunRecord::try_new(
        identity.run_id,
        manifest.manifest.name.clone(),
        prepared.kind(),
        identity.fingerprint,
        identity.created_at_ms,
        submission_record_options(prepared.max_parallel(), manifest, options),
        run::run_snapshot_digest(prepared.text().as_bytes()),
        pin,
        candidate_identities,
        members,
        Some(token_identity.clone()),
    )
    .map_err(|error| {
        SubmitError::Client(JobClientError::RunSidecarProtocol {
            host: authority.locator.clone(),
            message: error.to_string(),
        })
    })?;
    Ok((record, token_identity))
}

pub(super) async fn load_or_create_run_submission_record(
    client: &JobClient<'_>,
    run: &RunRecord,
    identity: &TokenIdentity,
    authority: &TokenAuthority,
    inventory: &[Host],
) -> Result<(SubmissionRecord, TokenOwner), SubmitError> {
    let owner = TokenOwner::try_new_at(
        run.run_id.as_str(),
        Some(&run.fingerprint),
        Some(run.created_at_ms),
    )
    .map_err(|error| SubmitError::Client(JobClientError::Authority(error)))?;
    if let Some(record) = client
        .read_submission_record_with_identity(authority, inventory, identity, &owner)
        .await?
    {
        validate_run_submission_record(&record, run, &owner, authority)?;
        return Ok((record, owner));
    }
    let record = new_run_submission_record(run, authority)?;
    store_or_read_run_submission_record(client, run, identity, authority, inventory, owner, record)
        .await
}

/// Builds a durable submission record from its immutable run snapshot.
fn new_run_submission_record(
    run: &RunRecord,
    authority: &TokenAuthority,
) -> Result<SubmissionRecord, SubmitError> {
    SubmissionRecord::try_new_with_candidates_and_identities(
        run.run_id.as_str(),
        run.manifest_id.clone(),
        run.kind,
        run.fingerprint.clone(),
        run.created_at_ms,
        run.options.clone(),
        run.candidates
            .iter()
            .map(|candidate| candidate.name.clone())
            .collect(),
        run.candidates.clone(),
        run.members.clone(),
    )
    .map_err(|error| {
        SubmitError::Client(JobClientError::SubmissionRecordProtocol {
            host: authority.locator.clone(),
            message: error.to_string(),
        })
    })
}

/// Validates that a stored record still matches its originating run.
fn validate_run_submission_record(
    record: &SubmissionRecord,
    run: &RunRecord,
    owner: &TokenOwner,
    authority: &TokenAuthority,
) -> Result<(), SubmitError> {
    record
        .validate_coordinated()
        .map_err(|error| JobClientError::SubmissionRecordProtocol {
            host: authority.locator.clone(),
            message: error.to_string(),
        })?;
    validate_submission_record(&SubmissionRecordValidation {
        record,
        submission_id: run.run_id.as_str(),
        manifest_id: &run.manifest_id,
        kind: run.kind,
        fingerprint: &run.fingerprint,
        options: &run.options,
        members: &run.members,
        owner,
    })
}

/// Stores a new record or validates the record that won a creation race.
async fn store_or_read_run_submission_record(
    client: &JobClient<'_>,
    run: &RunRecord,
    identity: &TokenIdentity,
    authority: &TokenAuthority,
    inventory: &[Host],
    owner: TokenOwner,
    record: SubmissionRecord,
) -> Result<(SubmissionRecord, TokenOwner), SubmitError> {
    match client
        .store_submission_record_with_identity(authority, inventory, identity, &owner, &record)
        .await
    {
        Ok(()) => Ok((record, owner)),
        Err(JobClientError::SubmissionRecordConflict { .. }) => {
            let Some(existing) = client
                .read_submission_record_with_identity(authority, inventory, identity, &owner)
                .await?
            else {
                return Err(SubmitError::Client(
                    JobClientError::SubmissionRecordProtocol {
                        host: authority.locator.clone(),
                        message: "submission record raced creation but could not be reread"
                            .to_owned(),
                    },
                ));
            };
            validate_run_submission_record(&existing, run, &owner, authority)?;
            Ok((existing, owner))
        }
        Err(error) => Err(SubmitError::Client(error)),
    }
}

pub(super) async fn validate_existing_coordinated_submission_record(
    client: &JobClient<'_>,
    run: &RunRecord,
    identity: &TokenIdentity,
    authority: &TokenAuthority,
    inventory: &[Host],
) -> Result<(), SubmitError> {
    let owner = TokenOwner::try_new_at(
        run.run_id.as_str(),
        Some(&run.fingerprint),
        Some(run.created_at_ms),
    )
    .map_err(|error| SubmitError::Client(JobClientError::Authority(error)))?;
    let Some(record) = client
        .read_submission_record_with_identity(authority, inventory, identity, &owner)
        .await?
    else {
        return Ok(());
    };
    record.validate_coordinated().map_err(|error| {
        SubmitError::Client(JobClientError::SubmissionRecordProtocol {
            host: authority.locator.clone(),
            message: error.to_string(),
        })
    })?;
    if run.options.max_parallel > record.options.max_parallel {
        return Err(SubmitError::RunCapIncrease {
            run_id: run.run_id.clone(),
            persisted: record.options.max_parallel,
            requested: run.options.max_parallel,
        });
    }
    let mut expected_options = run.options.clone();
    // A lower retry cap is a per-call admission ceiling. The immutable
    // SubmissionRecord retains the original cap and is checked against the
    // actual run sidecar again after selection.
    expected_options.max_parallel = record.options.max_parallel;
    validate_submission_record(&SubmissionRecordValidation {
        record: &record,
        submission_id: run.run_id.as_str(),
        manifest_id: &run.manifest_id,
        kind: run.kind,
        fingerprint: &run.fingerprint,
        options: &expected_options,
        members: &run.members,
        owner: &owner,
    })
}

pub(super) async fn store_run_submission_progress(
    client: &JobClient<'_>,
    authority: &TokenAuthority,
    inventory: &[Host],
    identity: &TokenIdentity,
    owner: &TokenOwner,
    expected: &SubmissionRecord,
    next: &SubmissionRecord,
) -> Result<(), SubmitError> {
    client
        .store_submission_record_cas_with_identity(
            authority, inventory, identity, owner, expected, next,
        )
        .await?;
    Ok(())
}

/// Captures the target identity behind every candidate before an authority
/// record is claimed, and freshly validates that identity on retries.
pub(super) async fn capture_submission_host_identities(
    client: &JobClient<'_>,
    hosts: &[Host],
) -> Result<Vec<SubmissionCandidateHost>, SubmitError> {
    let mut identities = Vec::with_capacity(hosts.len());
    for host in hosts {
        let local_identity = submission_local_identity(client, host)?;
        // A candidate alias can be retargeted without changing its inventory
        // name. Do not trust a cached probe at this identity boundary.
        client.forget(&host.name).await;
        let context = client.context(host).await.map_err(SubmitError::Client)?;
        let machine_id = context
            .capabilities
            .machine_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| {
                SubmitError::Client(JobClientError::NoMachineId {
                    host: host.name.clone(),
                })
            })?;
        let identity = SubmissionCandidateHost::try_new(
            host.name.clone(),
            host.addr.clone(),
            machine_id,
            context.state_root.path().to_owned(),
        )
        .map_err(|error| {
            SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                host: host.name.clone(),
                message: error.to_string(),
            })
        })?;
        let identity = if let Some(local_identity) = local_identity {
            identity
                .with_local_identity(local_identity)
                .map_err(|error| {
                    SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                        host: host.name.clone(),
                        message: error.to_string(),
                    })
                })?
        } else {
            identity
        };
        identities.push(identity);
    }
    Ok(identities)
}

/// Captures the local backend identity from the transport approval seam.
///
/// The local identity is deliberately not derived from the environment or
/// from an inventory value. A custom transport that does not identify itself
/// as the local backend therefore cannot authorize a local submission.
pub(super) fn submission_local_identity(
    client: &JobClient<'_>,
    host: &Host,
) -> Result<Option<LocalIdentity>, SubmitError> {
    let approval = client
        .transport()
        .approval_identity(host)
        .map_err(JobClientError::Transport)
        .map_err(SubmitError::Client)?;
    let backend = approval.get("backend").and_then(serde_json::Value::as_str);
    if !host.local {
        if backend == Some("local") {
            return Err(SubmitError::Client(
                JobClientError::SubmissionRecordProtocol {
                    host: host.name.clone(),
                    message: "SSH inventory host resolved to the local transport backend"
                        .to_owned(),
                },
            ));
        }
        return Ok(None);
    }
    if backend != Some("local") {
        return Err(SubmitError::Client(
            JobClientError::SubmissionRecordProtocol {
                host: host.name.clone(),
                message: "local inventory host has no local transport approval identity".to_owned(),
            },
        ));
    }
    let uid = approval
        .get("uid")
        .and_then(serde_json::Value::as_u64)
        .and_then(|uid| u32::try_from(uid).ok())
        .ok_or_else(|| {
            SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                host: host.name.clone(),
                message: "local transport approval identity has no valid uid".to_owned(),
            })
        })?;
    let hostname = approval
        .get("hostname")
        .and_then(serde_json::Value::as_str)
        .filter(|hostname| !hostname.is_empty())
        .ok_or_else(|| {
            SubmitError::Client(JobClientError::SubmissionRecordProtocol {
                host: host.name.clone(),
                message: "local transport approval identity has no hostname".to_owned(),
            })
        })?;
    Ok(Some(LocalIdentity {
        uid,
        hostname: hostname.to_owned(),
    }))
}

pub(super) fn validate_submission_record(
    validation: &SubmissionRecordValidation<'_>,
) -> Result<(), SubmitError> {
    validation.record.validate_coordinated().map_err(|error| {
        SubmitError::TokenExecutionUnknown {
            token: validation.submission_id.to_owned(),
            owner: owner_display(validation.owner).unwrap_or_else(|_| "<invalid owner>".to_owned()),
            detail: error.to_string(),
        }
    })?;
    let owner_text = owner_display(validation.owner)?;
    if owner_text != validation.submission_id
        || validation.record.submission_id != validation.submission_id
        || validation.record.manifest_id != validation.manifest_id
        || validation.record.kind != validation.kind
        || validation.record.fingerprint != validation.fingerprint
        || validation.record.options != *validation.options
        || !retry::coordinated_members_match(validation.members, &validation.record.member_ids)
        || validation.record.created_at_ms != validation.owner.created_at_ms.unwrap_or_default()
    {
        return Err(SubmitError::TokenExecutionUnknown {
            token: validation.submission_id.to_owned(),
            owner: owner_text,
            detail: "the durable submission record does not match the retry".to_owned(),
        });
    }
    Ok(())
}

/// Compares the complete candidate snapshot before any durable manifest or
/// hook side effect. The optional local field preserves older SSH entries
/// because both sides carry `None`; a local candidate must carry a value.
#[cfg(test)]
pub(super) fn submission_candidate_identities_match(
    stored: &[SubmissionCandidateHost],
    current: &[SubmissionCandidateHost],
) -> bool {
    stored == current
}

fn admission_fingerprint(admission: &Admission) -> String {
    use std::fmt::Write as _;

    let mut material = format!(
        "{}\0{}\0{}\0",
        admission.world_size, admission.coord_addr, admission.coord_port
    );
    for assignment in &admission.assignments {
        let _ = write!(
            material,
            "{}\0{}\0{}\0{}\0",
            assignment.rank, assignment.host, assignment.local_rank, assignment.slots
        );
    }
    for peer in &admission.peers {
        material.push_str(peer);
        material.push('\0');
    }
    token::fingerprint(material.as_bytes())
}

pub(super) fn token_admission_from_gang(
    admission: &Admission,
) -> Result<SubmissionAdmission, SubmitError> {
    let mut hosts: Vec<String> = admission
        .assignments
        .iter()
        .map(|assignment| assignment.host.clone())
        .collect();
    hosts.sort();
    hosts.dedup();
    let mut members: Vec<SubmissionMember> = admission
        .assignments
        .iter()
        .map(|assignment| {
            SubmissionMember::on_host(
                format!("gang-rank:{}", assignment.rank),
                assignment.rank,
                assignment.host.clone(),
            )
            .with_admission_facts(assignment.local_rank, assignment.slots)
        })
        .collect();
    members.sort_by_key(|member| member.ordinal);
    let mut token_admission =
        SubmissionAdmission::try_new(hosts, members, admission_fingerprint(admission))
            .map_err(|error| SubmitError::Fingerprint(error.to_string()))?;
    token_admission.world_size = admission.world_size;
    token_admission.coord_addr.clone_from(&admission.coord_addr);
    token_admission.coord_port = admission.coord_port;
    token_admission.peers.clone_from(&admission.peers);
    token_admission
        .validate()
        .map_err(|error| SubmitError::Fingerprint(error.to_string()))?;
    Ok(token_admission)
}

pub(super) fn gang_from_token_admission(
    token_admission: &SubmissionAdmission,
) -> Result<Admission, String> {
    if token_admission.peers.len() != token_admission.members.len()
        || token_admission.coord_addr.is_empty()
        || token_admission.coord_port == 0
    {
        return Err("the stored gang admission has incomplete rendezvous facts".to_owned());
    }
    let assignments: Vec<_> = token_admission
        .members
        .iter()
        .map(|member| {
            let host = member
                .host
                .clone()
                .ok_or_else(|| "the stored gang admission has an unpinned member".to_owned())?;
            let rank = member
                .id
                .strip_prefix("gang-rank:")
                .ok_or_else(|| "the stored gang admission has an invalid rank id".to_owned())?
                .parse::<u32>()
                .map_err(|_| "the stored gang admission has an invalid rank id".to_owned())?;
            Ok(Assignment {
                rank,
                host,
                local_rank: member.local_rank,
                slots: member.slots,
            })
        })
        .collect::<Result<_, String>>()?;
    Ok(Admission {
        world_size: token_admission.world_size,
        assignments,
        coord_addr: token_admission.coord_addr.clone(),
        coord_port: token_admission.coord_port,
        peers: token_admission.peers.clone(),
    })
}

/// Resolves the immutable candidate-host snapshot carried by a durable
/// submission record.
#[cfg(all(test, target_os = "linux"))]
pub(super) async fn submission_candidate_hosts(
    client: &JobClient<'_>,
    record: &SubmissionRecord,
    inventory: &[Host],
) -> Result<Vec<Host>, SubmitError> {
    if record.candidate_hosts.is_empty() || record.candidate_host_identities.is_empty() {
        return Err(SubmitError::TokenExecutionUnknown {
            token: record.submission_id.clone(),
            owner: record.submission_id.clone(),
            detail: "durable submission record has no immutable candidate-host identity snapshot"
                .to_owned(),
        });
    }
    let hosts: Vec<_> = record
        .candidate_hosts
        .iter()
        .map(|name| {
            inventory
                .iter()
                .find(|host| host.name == *name)
                .cloned()
                .ok_or_else(|| SubmitError::TokenExecutionUnknown {
                    token: record.submission_id.clone(),
                    owner: record.submission_id.clone(),
                    detail: format!(
                        "original candidate host {name:?} is absent from the current complete inventory"
                    ),
                })
        })
        .collect::<Result<_, _>>()?;
    let current_identities = capture_submission_host_identities(client, &hosts).await?;
    if !submission_candidate_identities_match(
        &record.candidate_host_identities,
        &current_identities,
    ) {
        return Err(SubmitError::TokenExecutionUnknown {
            token: record.submission_id.clone(),
            owner: record.submission_id.clone(),
            detail: "an original candidate alias now resolves to a different target identity"
                .to_owned(),
        });
    }
    Ok(hosts)
}
