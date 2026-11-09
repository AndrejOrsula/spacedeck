//! Gang discovery, rank filtering, and supervision for `resume`.

use super::super::{DEFAULT_GANG_WATCH_INTERVAL_SECS, WatchArgs, classify, drain, watch};
use super::ResumeContext;
use crate::error::CliError;
use spacedeck::Host;
use spacedeck::contract::{ErrorCode, ExitCode};
use spacedeck::job::JobStatus;
use spacedeck::jobs::JobClient;
use spacedeck::manifest::Manifest;

/// Re-adopts an already stored gang without inventing replacement ranks.
///
/// Gang admission is co-scheduled: a resumed gang cannot safely add a rank to
/// the running world, and launching the whole plan again would duplicate every
/// rank. Reusing the existing `watch` supervision loop keeps rank identities,
/// rendezvous facts and lifecycle state intact.
fn report_gang_resume_plan(
    cli: &crate::Cli,
    manifest: &Manifest,
    run_id: Option<&spacedeck::run::RunId>,
    existing: &[(String, spacedeck::job::JobMeta, JobStatus, Option<String>)],
    unread_excluded: &[String],
) {
    if cli.json {
        let mut body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": "resume",
            "kind": "gang",
            "manifest": manifest.manifest.name,
            "plan": true,
            "ranks": existing.iter().map(|(host, meta, status, liveness_error)| {
                let mut row = serde_json::json!({
                    "rank": meta.rank.or_else(|| meta.axes.get("rank").and_then(|rank| rank.parse().ok())),
                    "host": host,
                    "job_id": meta.job_id,
                    "status": status.to_string(),
                });
                if let Some(error) = liveness_error.as_deref() {
                    row["liveness_error"] = serde_json::json!(error);
                }
                row
            }).collect::<Vec<_>>(),
            "unread_excluded": unread_excluded,
            "note": "resume re-attaches supervision; it does not add ranks to a co-scheduled gang",
        });
        drain::attach_run_id(&mut body, run_id.map(spacedeck::run::RunId::as_str));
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
        for (host, meta, status, liveness_error) in existing {
            println!(
                "  rank {:>2}  {host:<12}  {}  {status}",
                meta.rank
                    .or_else(|| meta.axes.get("rank").and_then(|rank| rank.parse().ok()))
                    .map_or_else(|| "?".to_owned(), |rank| rank.to_string()),
                meta.job_id
            );
            if let Some(error) = liveness_error.as_deref() {
                println!("    liveness unknown: {error}");
            }
        }
    }
}

pub(super) async fn resume_gang(
    context: &ResumeContext<'_, '_>,
    authority: Option<&spacedeck::token::TokenAuthority>,
    selected_run: Option<&spacedeck::run::RunRecord>,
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
    let plan = spacedeck::gang::GangPlan::from_manifest(manifest)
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
        .ok_or_else(|| {
            classify::classify_submit(&spacedeck::schedule::SubmitError::RunCoordinationRequired)
        })?;
    // Listening from the head record, which begins the stream, through the
    // watch, so a Ctrl-C anywhere after it closes the stream.
    let mut interrupt = drain::Interrupt::listen();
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
        spacedeck::ops::ReadBounds::of(config),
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
fn report_gang_resume_head(cli: &crate::Cli, manifest: &Manifest, run_id: &spacedeck::run::RunId) {
    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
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

/// What a gang resume read: the retained ranks, the hosts that were read
/// and answered, and the unanswered hosts an explicit `--on` left out.
pub(super) struct GangRead {
    /// `(host, meta, status, liveness_error)` for every retained rank.
    pub(super) ranks: Vec<(String, spacedeck::job::JobMeta, JobStatus, Option<String>)>,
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
    plan: &spacedeck::gang::GangPlan,
    search_hosts: &[Host],
    narrowing: Option<&str>,
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, CliError> + Sync),
    concurrency: usize,
    selected_run: Option<&spacedeck::run::RunRecord>,
) -> Result<GangRead, CliError> {
    let narrowed: Option<std::collections::BTreeSet<String>> = narrowing
        .map(|expression| {
            hosts_for(expression).map(|hosts| hosts.into_iter().map(|host| host.name).collect())
        })
        .transpose()?;
    let mut read_hosts = hosts_for(&manifest.manifest.on)?;
    let rank_ons: std::collections::BTreeSet<&str> = plan
        .ranks
        .iter()
        .filter_map(|rank| rank.on.as_deref())
        .collect();
    let extra = rank_ons
        .into_iter()
        .filter_map(|on| hosts_for(on).ok())
        .flatten()
        .chain(search_hosts.iter().cloned())
        .collect::<Vec<_>>();
    for host in extra {
        if !read_hosts.iter().any(|h| h.name == host.name) {
            read_hosts.push(host);
        }
    }
    let mut read = client
        .jobs_of_manifest_counted(&read_hosts, manifest_id, concurrency)
        .await;
    if let Some(record) = selected_run {
        read.jobs.retain(|(host, meta, _)| {
            let Some(rank) = meta.rank.or_else(|| {
                meta.axes
                    .get("rank")
                    .and_then(|value| value.parse::<u32>().ok())
            }) else {
                return false;
            };
            let member_id = format!("gang-rank:{rank}");
            record.members.iter().any(|member| member.id == member_id)
                && record.permits.iter().any(|permit| {
                    permit.member_id == member_id
                        && permit.job_id == meta.job_id.as_str()
                        && permit.host == host.as_str()
                })
                && meta.run_id.as_ref() == Some(&record.run_id)
        });
        let retained_jobs: std::collections::BTreeSet<_> = read
            .jobs
            .iter()
            .map(|(host, meta, _)| (host.clone(), meta.job_id.clone()))
            .collect();
        read.liveness_errors
            .retain(|identity, _| retained_jobs.contains(identity));
    }
    let (ranks, unread_excluded) = retained_gang_ranks(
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
    mut read: spacedeck::jobs::ManifestJobs,
    narrowed: Option<&std::collections::BTreeSet<String>>,
) -> Result<GangRanks, CliError> {
    let mut unread_excluded = Vec::new();
    if let Some(narrowed) = narrowed {
        read.unreachable.retain(|(host, _)| {
            let inside = narrowed.contains(host);
            if !inside {
                unread_excluded.push(host.clone());
            }
            inside
        });
    }
    unread_excluded.sort();
    // An unanswered host first, then an unreadable record: either may hide a
    // rank, and neither is "no ranks".
    if let Some(error) = spacedeck::schedule::ResumeError::incomplete_read(manifest_id, &mut read) {
        return Err(classify::classify_resume(error, on));
    }
    let liveness_errors = read.liveness_errors;
    let jobs: Vec<(String, spacedeck::job::JobMeta, JobStatus, Option<String>)> = read
        .jobs
        .into_iter()
        .map(|(host, meta, status)| {
            let liveness_error = liveness_errors
                .get(&(host.clone(), meta.job_id.clone()))
                .cloned();
            (host, meta, status, liveness_error)
        })
        .collect();
    if jobs.is_empty() {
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
    Ok((jobs, unread_excluded))
}

/// Retained ranks and the unanswered hosts a narrowing left out.
pub(super) type GangRanks = (
    Vec<(String, spacedeck::job::JobMeta, JobStatus, Option<String>)>,
    Vec<String>,
);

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
    unanswered: Vec<(String, spacedeck::jobs::JobClientError)>,
) -> CliError {
    match spacedeck::schedule::ResumeError::unreachable(manifest_id, unanswered) {
        Some(error) => classify::classify_resume(error, on),
        // Not reachable from the callers, which only build this for a
        // non-empty list; a refusal is still the safe answer.
        None => CliError::total_failure(format!(
            "cannot resume manifest {manifest_id:?}: the hosts matching {on} could not be read"
        ))
        .with_code(ErrorCode::Unreachable),
    }
}
