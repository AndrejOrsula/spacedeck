//! Gang discovery, rank filtering, and supervision for `resume`.

use super::super::drain::Interrupt;
use super::super::{DEFAULT_GANG_WATCH_INTERVAL_SECS, WatchArgs, classify, drain, watch};
use super::ResumeContext;
use crate::error::CliError;
use serde_json::Value;
use spacedeck::contract::{ErrorCode, ExitCode};
use spacedeck::gang::GangPlan;
use spacedeck::job::{JobMeta, JobStatus};
use spacedeck::jobs::{
    JobClient, ManifestJob, ManifestJobKey, ManifestJobs, UnreachableManifestHost,
};
use spacedeck::manifest::Manifest;
use spacedeck::ops::ReadBounds;
use spacedeck::run::{RunId, RunRecord};
use spacedeck::schedule::{ResumeError, SubmitError};
use spacedeck::token::TokenAuthority;
use spacedeck::{Host, contract};
use std::collections::BTreeSet;

/// Re-adopts an already stored gang without inventing replacement ranks.
///
/// Gang admission is co-scheduled: a resumed gang cannot safely add a rank to
/// the running world, and launching the whole plan again would duplicate every
/// rank. Reusing the existing `watch` supervision loop keeps rank identities,
/// rendezvous facts and lifecycle state intact.
fn report_gang_resume_plan(
    cli: &crate::Cli,
    manifest: &Manifest,
    run_id: Option<&RunId>,
    existing: &[GangRankRow],
    unread_excluded: &[String],
) {
    if cli.json {
        let ranks: Vec<Value> = existing
            .iter()
            .map(|row| {
                let mut json_row = serde_json::json!({
                    "rank": row.meta.rank.or_else(|| row.meta.axes.get("rank").and_then(|rank| rank.parse().ok())),
                    "host": row.host,
                    "job_id": row.meta.job_id,
                    "status": row.status.to_string(),
                });
                if let Some(error) = row.liveness_error.as_deref() {
                    json_row["liveness_error"] = serde_json::json!(error);
                }
                json_row
            })
            .collect();
        let mut body = serde_json::json!({
            "schema": contract::SCHEMA,
            "ok": true,
            "command": "resume",
            "kind": "gang",
            "manifest": manifest.manifest.name,
            "plan": true,
            "ranks": ranks,
            "unread_excluded": unread_excluded,
            "note": "resume re-attaches supervision; it does not add ranks to a co-scheduled gang",
        });
        drain::attach_run_id(&mut body, run_id.map(RunId::as_str));
        println!("{body}");
    } else {
        if let Some(run_id) = run_id {
            println!("run {}", run_id.as_str());
        }
        println!(
            "gang {} — resume would re-attach supervision to {} retained rank(s)",
            manifest.manifest.name,
            existing.len()
        );
        for row in existing {
            println!(
                "  rank {:>2}  {:<12}  {}  {}",
                row.meta
                    .rank
                    .or_else(|| row.meta.axes.get("rank").and_then(|rank| rank.parse().ok()))
                    .map_or_else(|| "?".to_owned(), |rank| rank.to_string()),
                row.host,
                row.meta.job_id,
                row.status
            );
            if let Some(error) = row.liveness_error.as_deref() {
                println!("    liveness unknown: {error}");
            }
        }
    }
}

pub(super) async fn resume_gang(
    context: &ResumeContext<'_, '_>,
    authority: Option<&TokenAuthority>,
    selected_run: Option<&RunRecord>,
    manifest: &Manifest,
    hosts: &[Host],
) -> Result<ExitCode, CliError> {
    let ResumeContext {
        cli,
        args,
        client,
        config,
        inventory,
        hosts_for,
    } = context;
    let run_id = selected_run.map(|record| &record.run_id);
    let plan = GangPlan::from_manifest(manifest)
        .map_err(|e| CliError::classified(e.to_string(), ErrorCode::InvalidManifest))?;
    let GangRead {
        ranks: existing,
        read_hosts: _read_hosts,
        unread_excluded,
    } = read_gang_ranks(
        client,
        &args.manifest_id,
        manifest,
        &plan,
        hosts,
        args.on.as_deref(),
        hosts_for,
        config.defaults.max_concurrent.max(1),
        selected_run,
    )
    .await?;
    warn_gang_unread_excluded(&unread_excluded);
    if args.plan {
        report_gang_resume_plan(cli, manifest, run_id, &existing, &unread_excluded);
        return Ok(ExitCode::Success);
    }

    let Some(run_id) = run_id else {
        return Err(CliError::classified(
            format!(
                "manifest {:?} has no coordinated run record; legacy state is inspection-only",
                args.manifest_id
            ),
            ErrorCode::InvalidManifest,
        ));
    };
    // Resolved before the head record is written: once it is, the stream
    // has begun and a refusal could no longer answer as an error envelope.
    let authority = authority
        .or(config.token_authority.as_ref())
        .ok_or_else(|| classify::classify_submit(&SubmitError::RunCoordinationRequired))?;
    // Listening from the head record, which begins the stream, through the
    // watch, so a Ctrl-C anywhere after it closes the stream.
    let mut interrupt = Interrupt::listen();
    report_gang_resume_head(cli, manifest, run_id);

    let watch_args = WatchArgs {
        gang_id: args.manifest_id.clone(),
        run_id: Some(run_id.as_str().to_owned()),
        // A resumed gang is supervised as its complete original world; resume's
        // `--on` narrows discovery only and cannot narrow gang membership.
        on: "@all".to_owned(),
        interval: DEFAULT_GANG_WATCH_INTERVAL_SECS,
    };
    // Supervision gets the whole inventory, not `--on`: a narrowing selects
    // nothing for a gang, which places no rank, so handing `watch` the
    // narrowed set hid every rank outside it and a live rank looked missing.
    // The watch reads and polls only the hosts the run's permits pin,
    // so an unanswering host without a rank is never contacted, while a
    // permit's host that `--on` left unread must still be found by name.
    let end = match watch::watch_selected(
        cli,
        &watch_args,
        client,
        authority,
        inventory,
        inventory,
        run_id,
        ReadBounds::of(config),
        &mut interrupt,
    )
    .await
    {
        Ok(end) => end,
        // The head record is written, so the stream closes with its summary.
        // A gang resume launches nothing, so the error's own exit stands.
        Err(error) => {
            watch::close_failed_supervision(cli, &watch_args.gang_id, run_id.as_str(), &error);
            watch::note_skipped_sync_after(&manifest.manifest.sync_after, "polling_failed");
            return Ok(error.exit);
        }
    };
    watch::gang_sync_after(cli, config, hosts_for, &manifest.manifest.sync_after, end).await;
    Ok(end.exit)
}

/// Writes a gang resume's head record, which begins its stream.
fn report_gang_resume_head(cli: &crate::Cli, manifest: &Manifest, run_id: &RunId) {
    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": contract::SCHEMA,
                "type": "manifest",
                "ok": true,
                "command": "resume",
                "kind": "gang",
                "manifest": manifest.manifest.name,
                "run_id": run_id.as_str(),
            })
        );
    } else {
        println!("run {}", run_id.as_str());
    }
}

/// One retained gang rank together with its host, status, and optional
/// liveness diagnostic.
#[derive(Debug)]
pub(super) struct GangRankRow {
    /// Inventory name of the host holding the rank.
    pub(super) host: String,
    /// Stored metadata for the rank's job.
    pub(super) meta: JobMeta,
    /// Reconciled job status.
    pub(super) status: JobStatus,
    /// Liveness diagnostic when supervisor or process-group state is unknown.
    pub(super) liveness_error: Option<String>,
}

/// What a gang resume read: the retained ranks, the hosts that were read
/// and answered, and the unanswered hosts an explicit `--on` left out.
pub(super) struct GangRead {
    /// Retained rank rows.
    pub(super) ranks: Vec<GangRankRow>,
    /// Every host read, minus [`GangRead::unread_excluded`]: where `watch`
    /// looks for the manifest and the ranks.
    pub(super) read_hosts: Vec<Host>,
    /// Read hosts outside `--on` that did not answer, sorted by name.
    pub(super) unread_excluded: Vec<String>,
}

/// Reads a stored gang's retained ranks on every host a rank could have been
/// placed on, completely or refused.
///
/// The read set is the stored gang's `on`, each rank's own `on`, and the
/// search hosts (`--on` plus the token authority). Reading only the search
/// hosts let `resume G --on a` of a gang stored with `on = "a,b"` miss every
/// rank on `b`: with none on `a` it advised submitting again with a new
/// `--token`, a duplicate launch, and otherwise it planned and watched a
/// partial gang. The stored `on` must still resolve — a gang whose placement
/// set cannot be named cannot be read completely, so it is refused as a
/// host-set error rather than read on less. A rank's own `on` that no longer
/// resolves adds nothing, as for a matrix job.
///
/// For legacy inspection, `--on` never narrows the read. An unanswered host
/// is tolerated only when `--on` is given and leaves it out, and is then named
/// in [`GangRead::unread_excluded`], by the rule a matrix resume follows.
/// Coordinated placement additionally filters retained jobs through the exact
/// selected run's member and permit identities.
#[allow(clippy::too_many_arguments)]
pub(super) async fn read_gang_ranks(
    client: &JobClient<'_>,
    manifest_id: &str,
    manifest: &Manifest,
    plan: &GangPlan,
    search_hosts: &[Host],
    narrowing: Option<&str>,
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, CliError> + Sync),
    concurrency: usize,
    selected_run: Option<&RunRecord>,
) -> Result<GangRead, CliError> {
    let (mut read_hosts, narrowed) =
        gang_read_host_sets(manifest, plan, search_hosts, narrowing, hosts_for)?;
    let mut read = client
        .jobs_of_manifest_counted(&read_hosts, manifest_id, concurrency)
        .await;
    if let Some(record) = selected_run {
        retain_selected_run_jobs(&mut read, record);
    }
    let GangRanks {
        ranks,
        unread_excluded,
    } = retained_gang_ranks(
        manifest_id,
        narrowing.unwrap_or("@all"),
        read,
        narrowed.as_ref(),
    )?;
    read_hosts.retain(|host| !unread_excluded.contains(&host.name));
    Ok(GangRead {
        ranks,
        read_hosts,
        unread_excluded,
    })
}

/// Resolves the complete read set and the optional narrowing used to classify
/// unanswered hosts.
fn gang_read_host_sets(
    manifest: &Manifest,
    plan: &GangPlan,
    search_hosts: &[Host],
    narrowing: Option<&str>,
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, CliError> + Sync),
) -> Result<(Vec<Host>, Option<BTreeSet<String>>), CliError> {
    let narrowed = resolve_narrowed_hosts(narrowing, hosts_for)?;
    let mut read_hosts = hosts_for(&manifest.manifest.on)?;
    let rank_ons: BTreeSet<&str> = plan
        .ranks
        .iter()
        .filter_map(|rank| rank.on.as_deref())
        .collect();
    let extra: Vec<_> = rank_ons
        .into_iter()
        .filter_map(|on| hosts_for(on).ok())
        .flatten()
        .chain(search_hosts.iter().cloned())
        .collect();
    for host in extra {
        if !read_hosts.iter().any(|h| h.name == host.name) {
            read_hosts.push(host);
        }
    }
    Ok((read_hosts, narrowed))
}

/// Resolves an explicit `--on` set, preserving the distinction between no
/// narrowing and an empty narrowed set.
fn resolve_narrowed_hosts(
    narrowing: Option<&str>,
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, CliError> + Sync),
) -> Result<Option<BTreeSet<String>>, CliError> {
    narrowing
        .map(|expression| {
            hosts_for(expression).map(|hosts| hosts.into_iter().map(|host| host.name).collect())
        })
        .transpose()
}

/// Keeps only jobs whose rank, member, permit, and run identity belong to the
/// selected coordinated run. Liveness diagnostics follow the same job set.
fn retain_selected_run_jobs(read: &mut ManifestJobs, record: &RunRecord) {
    read.jobs
        .retain(|job| selected_run_contains_job(record, job));
    let retained_jobs: BTreeSet<ManifestJobKey> = read
        .jobs
        .iter()
        .map(|job| ManifestJobKey {
            host: job.host.clone(),
            job_id: job.meta.job_id.clone(),
        })
        .collect();
    read.liveness_errors
        .retain(|identity, _| retained_jobs.contains(identity));
}

/// Checks a single stored job against the selected run's exact identities.
fn selected_run_contains_job(record: &RunRecord, job: &ManifestJob) -> bool {
    let Some(rank) = job.meta.rank.or_else(|| {
        job.meta
            .axes
            .get("rank")
            .and_then(|value| value.parse::<u32>().ok())
    }) else {
        return false;
    };
    let member_id = format!("gang-rank:{rank}");
    record.members.iter().any(|member| member.id == member_id)
        && record.permits.iter().any(|permit| {
            permit.member_id == member_id
                && permit.job_id == job.meta.job_id.as_str()
                && permit.host == job.host.as_str()
        })
        && job.meta.run_id.as_ref() == Some(&record.run_id)
}

/// The retained ranks of a gang being resumed, read completely or refused,
/// and the unanswered hosts the narrowing left out.
///
/// A host that could not be read may hold ranks of this gang, so an
/// unanswered host is `unreachable` naming the hosts, unless an
/// explicit narrowing (`narrowed`) leaves it out; then it is returned, sorted,
/// for the answer to name. The advice to submit again with a new `--token` is
/// a duplicate launch if a rank is still running somewhere nobody read, so it
/// is given only when every host answered and none holds a rank.
pub(super) fn retained_gang_ranks(
    manifest_id: &str,
    on: &str,
    mut read: ManifestJobs,
    narrowed: Option<&BTreeSet<String>>,
) -> Result<GangRanks, CliError> {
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
    unread_excluded.sort();
    // An unanswered host first, then an unreadable record: either may hide a
    // rank, and neither is "no ranks".
    if let Some(error) = ResumeError::incomplete_read(manifest_id, &mut read) {
        return Err(classify::classify_resume(error, on));
    }
    let liveness_errors = read.liveness_errors;
    let ranks: Vec<GangRankRow> = read
        .jobs
        .into_iter()
        .map(|job| {
            let liveness_error = liveness_errors
                .get(&ManifestJobKey {
                    host: job.host.clone(),
                    job_id: job.meta.job_id.clone(),
                })
                .cloned();
            GangRankRow {
                host: job.host,
                meta: job.meta,
                status: job.status,
                liveness_error,
            }
        })
        .collect();
    if ranks.is_empty() {
        if !unread_excluded.is_empty() {
            return Err(CliError::not_found(format!(
                "gang {manifest_id} has no retained ranks on the hosts that answered; \
                 {} outside --on did not answer and were not read, and may still hold ranks",
                unread_excluded.join(", ")
            )));
        }
        return Err(CliError::not_found(format!(
            "gang {manifest_id} has no retained ranks to resume; submit it again with a new --token"
        )));
    }
    Ok(GangRanks {
        ranks,
        unread_excluded,
    })
}

/// Retained ranks and the unanswered hosts a narrowing left out.
#[derive(Debug)]
pub(super) struct GangRanks {
    /// Retained rank rows.
    pub(super) ranks: Vec<GangRankRow>,
    /// Unanswered hosts excluded by `--on`, sorted by name.
    pub(super) unread_excluded: Vec<String>,
}

/// Names the hosts a narrowed gang resume could not read and left out by
/// choice, on stderr and under `--plan` too.
fn warn_gang_unread_excluded(hosts: &[String]) {
    if hosts.is_empty() {
        return;
    }
    eprintln!(
        "warning: {} host(s) outside --on did not answer and were not read: {}. A rank still \
         on them was not found and is not supervised.",
        hosts.len(),
        hosts.join(", ")
    );
}

/// The refusal for a resume that could not read every host: `unreachable`,
/// exit 3, naming the hosts, retryable only when every host's error is.
///
/// Built through [`spacedeck::schedule::ResumeError::Unreachable`] so the
/// sentence and the class are the ones a matrix resume refuses with.
pub(super) fn unanswered_resume(
    manifest_id: &str,
    on: &str,
    unanswered: Vec<UnreachableManifestHost>,
) -> CliError {
    match ResumeError::unreachable(manifest_id, unanswered) {
        Some(error) => classify::classify_resume(error, on),
        // Not reachable from the callers, which only build this for a
        // non-empty list; a refusal is still the safe answer.
        None => CliError::total_failure(format!(
            "cannot resume manifest {manifest_id:?}: the hosts matching {on} could not be read"
        ))
        .with_code(ErrorCode::Unreachable),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    #[cfg(unix)]
    use super::read_gang_ranks;
    use super::selected_run_contains_job;
    #[cfg(unix)]
    use crate::job_cmds::test_support;
    #[cfg(unix)]
    use spacedeck::gang::GangPlan;
    use spacedeck::job::{JobId, JobMeta, JobStatus};
    use spacedeck::jobs::ManifestJob;
    #[cfg(unix)]
    use spacedeck::jobs::{JobClient, SubmitRequest};
    #[cfg(unix)]
    use spacedeck::launch::PollScope;
    use spacedeck::manifest::ManifestKind;
    #[cfg(unix)]
    use spacedeck::manifest::{Manifest, RenderedCommand};
    use spacedeck::run::{
        RUN_RECORD_VERSION, RunAuthorityPin, RunBackend, RunId, RunPermit, RunPermitState,
        RunRecord,
    };
    use spacedeck::token::{SubmissionMember, SubmissionOptions};
    #[cfg(unix)]
    use spacedeck::transport::LocalTransport;
    #[cfg(unix)]
    use spacedeck_test_support as fixtures;
    use std::collections::BTreeMap;
    #[cfg(unix)]
    use std::time::Duration;
    #[cfg(unix)]
    use std::{fs, slice};
    #[cfg(unix)]
    use tokio::time;

    fn run_record(job_id: &str) -> RunRecord {
        RunRecord {
            schema: RUN_RECORD_VERSION.to_owned(),
            run_id: RunId::parse("a".repeat(64)).expect("run id"),
            revision: 1,
            manifest_id: "gang".to_owned(),
            kind: ManifestKind::Gang,
            fingerprint: "fingerprint".to_owned(),
            created_at_ms: 1,
            options: SubmissionOptions {
                allow_degraded: false,
                drain_to_completion: false,
                max_parallel: 1,
                max_tenants: None,
                retention_days: 1,
                log_cap_bytes: 1024,
                env_passthrough: Vec::new(),
            },
            snapshot_digest: "digest".to_owned(),
            authority: RunAuthorityPin {
                namespace: "test".to_owned(),
                locator: "authority".to_owned(),
                endpoint: "authority".to_owned(),
                backend: RunBackend::Local,
                machine_id: "machine".to_owned(),
                physical_state_root: "/state".to_owned(),
                execution_uid: 1,
                transport_identity_digest: "0".repeat(64),
            },
            candidates: Vec::new(),
            members: vec![SubmissionMember {
                id: "gang-rank:0".to_owned(),
                ordinal: 0,
                host: Some("alpha".to_owned()),
                local_rank: 0,
                slots: 1,
            }],
            token_identity: None,
            permits: vec![RunPermit {
                member_id: "gang-rank:0".to_owned(),
                job_id: job_id.to_owned(),
                host: "alpha".to_owned(),
                state: RunPermitState::Submitted,
            }],
        }
    }

    fn job(job_id: &str, run_id: Option<RunId>, rank: u32) -> ManifestJob {
        ManifestJob {
            host: "alpha".to_owned(),
            meta: JobMeta {
                schema: "spacedeck.job/1".to_owned(),
                run_id,
                job_id: JobId::parse(job_id).expect("job id"),
                manifest_id: Some("gang".to_owned()),
                workflow: None,
                workflow_stage: None,
                workflow_external_work: None,
                gang_id: Some("gang".to_owned()),
                rank: Some(rank),
                tag: None,
                host: "alpha".to_owned(),
                owner: "test".to_owned(),
                submitted_at: "2026-01-01T00:00:00Z".to_owned(),
                slots: Vec::new(),
                log_cap_bytes: 1024,
                axes: BTreeMap::new(),
            },
            status: JobStatus::Running,
        }
    }

    #[test]
    fn selected_run_membership_requires_exact_member_permit_and_run_identity() {
        let matching_job_id = JobId::mint().to_string();
        let other_job_id = JobId::mint().to_string();
        let record = run_record(&matching_job_id);
        assert!(selected_run_contains_job(
            &record,
            &job(&matching_job_id, Some(record.run_id.clone()), 0)
        ));

        assert!(
            !selected_run_contains_job(&record, &job(&matching_job_id, None, 0)),
            "matching rank and permit without the selected run id is excluded"
        );
        assert!(
            !selected_run_contains_job(
                &record,
                &job(&other_job_id, Some(record.run_id.clone()), 0)
            ),
            "matching rank and run id without the exact permit job id is excluded"
        );

        let mut no_member = record.clone();
        no_member.members.clear();
        assert!(
            !selected_run_contains_job(
                &no_member,
                &job(&matching_job_id, Some(record.run_id.clone()), 0)
            ),
            "a permit cannot make a job a member of a run by itself"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_gang_resume_reads_only_ranks_permitted_by_the_selected_run() {
        let mut host = test_support::test_host("alpha");
        host.slots = 2;
        host.slots_explicit = true;
        let job_id = JobId::mint();
        let root = fixtures::scratch_root().join(format!("gang-resume-{job_id}"));
        host.state_root = Some(root.to_string_lossy().into_owned());
        let record = run_record(job_id.as_str());
        let transport = LocalTransport::new();
        let client = JobClient::new(&transport);
        let request = SubmitRequest {
            command: RenderedCommand::Argv(vec!["true".to_owned()]),
            manifest_id: Some("gang".to_owned()),
            gang_id: Some("gang".to_owned()),
            rank: Some(0),
            ..SubmitRequest::default()
        };
        let legacy = client.submit(&host, &request).await.unwrap();
        let selected = client
            .submit(
                &host,
                &SubmitRequest {
                    run_id: Some(record.run_id.clone()),
                    id: Some(job_id.clone()),
                    ..request
                },
            )
            .await
            .unwrap();
        let manifest = Manifest::from_toml(
            "[manifest]\nname = \"gang\"\nkind = \"gang\"\non = \"alpha\"\nworkers = 1\n\
             coord_port = 29512\n\n[job]\ncommand = [\"true\"]\n",
        )
        .unwrap();
        let plan = GangPlan::from_manifest(&manifest).unwrap();
        let read = read_gang_ranks(
            &client,
            "gang",
            &manifest,
            &plan,
            slice::from_ref(&host),
            None,
            &|_| Ok(vec![host.clone()]),
            1,
            Some(&record),
        )
        .await;
        // The launcher can still be writing after the read has its rows.
        time::timeout(Duration::from_secs(10), async {
            loop {
                let poll = client
                    .poll_scoped(&host, &[], PollScope::All)
                    .await
                    .unwrap();
                if [&legacy, &selected].into_iter().all(|id| {
                    poll.jobs.iter().any(|job| {
                        &job.id == id
                            && job.status.is_terminal()
                            && !job.group_alive
                            && !job.supervisor_alive
                            && job.liveness_error.is_none()
                    })
                }) {
                    break;
                }
                time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("both fixture jobs must be quiescent before cleanup");
        fs::remove_dir_all(&root).unwrap();
        assert!(!root.exists());
        let read = read.unwrap();
        assert_eq!(read.ranks.len(), 1, "legacy rank {legacy} must be excluded");
        assert_eq!(read.ranks[0].meta.job_id, selected);
    }
}
