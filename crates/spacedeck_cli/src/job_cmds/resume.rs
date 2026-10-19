//! `spacedeck resume`: continuing a stored matrix, coordinated run or gang.

use super::classify::{
    classify_coordinated_resume, classify_resume, classify_submit, drain_failure_classified,
    submission_error_is_indeterminate,
};
use super::drain::{
    attach_run_id, drain_exit_code, drain_until_interrupted, interrupted, recorder, summarise,
    warn_to_stderr,
};
use super::plan::{preview_error, preview_json};
use super::submit::submit_options;
use super::transfer::run_sync_hooks;
use super::watch::watch_selected;
use super::{DEFAULT_GANG_WATCH_INTERVAL_SECS, Printer, ResumeArgs, WatchArgs};
use crate::error::CliError;
use spacedeck::Host;
use spacedeck::contract::{ErrorCode, ExitCode};
use spacedeck::job::{JobId, JobStatus};
use spacedeck::jobs::JobClient;
use spacedeck::manifest::Manifest;

/// Prints the jobs a resume found already on the fleet.
///
/// Its own function only because `resume` reached the line limit; the listing
/// is what makes a resume readable — it says what it is *not* going to do.
fn print_already_placed(
    existing: &[(String, spacedeck::job::JobMeta, spacedeck::job::JobStatus)],
    liveness_errors: &std::collections::BTreeMap<(String, JobId), String>,
) {
    for (host, meta, status) in existing {
        println!(
            "  have  {}  {host:<12}  {status}  {}",
            meta.job_id,
            meta.tag.as_deref().unwrap_or("-")
        );
        if let Some(error) = liveness_errors.get(&(host.clone(), meta.job_id.clone())) {
            println!("        liveness unknown: {error}");
        }
    }
}

/// Shared inputs for coordinated and inspection-only resume paths.
struct ResumeContext<'a, 'client> {
    cli: &'a crate::Cli,
    args: &'a ResumeArgs,
    client: &'a JobClient<'client>,
    config: &'a spacedeck::Config,
    inventory: &'a [Host],
    hosts_for: &'a (dyn Fn(&str) -> Result<Vec<Host>, CliError> + Sync),
}

/// Closes a drain: the last line of the stream `submit` and `resume` emit.
///
/// `command` is a parameter because this used to say `"submit"` whatever had
/// called it, so a `resume` that placed jobs closed by announcing itself as a
/// different verb — and an agent dispatching on that field would have filed the
/// result under the wrong command.
///
/// It carries `type: "summary"` because the lines before it are placement
/// events, and the design says a stream is "one object per line, each with a `type`,
/// closed by a final `summary`". Without the field the closing line was the one
/// object in the stream that did not answer to the rule describing it.
/// Says what `resume` found before it decides whether to drain.
///
/// The counts are an accounting — "N jobs, M already placed, K to go" — so
/// `already_placed` is how many of *this manifest's points* are covered and not
/// how many job directories exist. It used to be the directories, and a
/// manifest submitted twice therefore read as "1 job(s), 2 already placed, 0 to
/// go". The raw count is still worth having, as `job_dirs`, and every directory
/// is still listed.
fn report_resume_state(
    cli: &crate::Cli,
    args: &ResumeArgs,
    found: &spacedeck::schedule::Resumption,
    run_id: Option<&str>,
) -> Result<(), CliError> {
    let total = found.planned.len();
    let remaining = found.remaining.len();
    let existing = &found.existing;
    let found_on = &found.found_on;
    let covered = total - remaining;

    // This line is the head of a stream when a drain follows it and the whole
    // answer when one does not — `--plan`, or nothing left to place. It carries
    // a `type` in the first case for the same reason the closing summary does:
    // a reader splitting the stream by line needs every line to answer to the
    // same rule.
    let will_drain = !args.plan && remaining > 0;
    if cli.json {
        println!("{}", resume_head_json(args, found, will_drain, run_id)?);
        return Ok(());
    }

    if let Some(run_id) = run_id {
        println!("run {run_id}");
    }

    println!(
        "manifest {} (read from {found_on}): {total} job(s), {covered} already placed, \
         {remaining} to go",
        args.manifest_id
    );
    if existing.len() != covered {
        println!(
            "  {} job director(ies) exist for those {covered} point(s)",
            existing.len()
        );
    }
    print_already_placed(existing, &found.liveness_errors);
    warn_unread_excluded(&found.unread_excluded);
    if !found.remaining.is_empty() {
        let previews = spacedeck::manifest::preview_matrix(&found.manifest, &found.remaining)
            .map_err(|error| preview_error(&error))?;
        println!("  remaining commands:");
        let mut commands = String::new();
        spacedeck::manifest::append_command_previews(&mut commands, &previews);
        print!("{commands}");
    }
    Ok(())
}

/// The `--json` line `resume` prints before it decides whether to drain.
///
/// `candidates` is where the rest may go, after the narrowing's intersection,
/// and `unread_excluded` the hosts the narrowing left out that did not answer,
/// whose points were not counted. `type` is present only when a drain
/// follows, making the line the head of a stream.
fn resume_head_json(
    args: &ResumeArgs,
    found: &spacedeck::schedule::Resumption,
    will_drain: bool,
    run_id: Option<&str>,
) -> Result<serde_json::Value, CliError> {
    let total = found.planned.len();
    let remaining = found.remaining.len();
    let previews = spacedeck::manifest::preview_matrix(&found.manifest, &found.remaining)
        .map_err(|error| preview_error(&error))?;
    let mut body = serde_json::json!({
        "schema": spacedeck::contract::SCHEMA,
        "ok": true,
        "command": "resume",
        "manifest": args.manifest_id,
        "found_on": found.found_on,
        "total": total,
        "already_placed": total - remaining,
        "job_dirs": found.existing.len(),
        "remaining": remaining,
        "plan": args.plan,
        "candidates": found.hosts.iter().map(|host| host.name.as_str()).collect::<Vec<_>>(),
        "unread_excluded": found.unread_excluded,
        "jobs": previews.iter().map(preview_json).collect::<Vec<_>>(),
    });
    if !found.liveness_errors.is_empty() {
        let diagnostics: Vec<_> = found
            .liveness_errors
            .iter()
            .map(|((host, job_id), error)| {
                serde_json::json!({
                    "host": host,
                    "job_id": job_id,
                    "liveness_error": error,
                })
            })
            .collect();
        body["liveness_errors"] = serde_json::json!(diagnostics);
    }
    if will_drain && let Some(map) = body.as_object_mut() {
        map.insert("type".to_owned(), serde_json::json!("manifest"));
    }
    attach_run_id(&mut body, run_id);
    Ok(body)
}

/// Names the hosts a narrowed resume could not read and left out by choice.
///
/// On stderr, like every other warning, and printed even under `--plan`: the
/// points those hosts may still run were not counted, so the operator reading
/// the plan is the one who has to know.
fn warn_unread_excluded(hosts: &[String]) {
    if hosts.is_empty() {
        return;
    }
    eprintln!(
        "warning: {} host(s) outside --on did not answer and were not read: {}. Any point \
         still on them was not counted and may be placed again inside --on.",
        hosts.len(),
        hosts.join(", ")
    );
}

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
        attach_run_id(&mut body, run_id.map(spacedeck::run::RunId::as_str));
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

async fn resume_gang(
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

    let watch_args = WatchArgs {
        gang_id: args.manifest_id.clone(),
        run_id: Some(run_id.as_str().to_owned()),
        // A resumed gang is supervised as its complete original world; resume's
        // `--on` narrows discovery only and cannot narrow gang membership.
        on: "@all".to_owned(),
        interval: DEFAULT_GANG_WATCH_INTERVAL_SECS,
    };
    // Supervision polls every host that was read and answered, not only
    // `--on`: a narrowing selects nothing for a gang, which places no rank, so
    // handing `watch` the narrowed set hid every rank outside it and a live
    // rank looked missing. A host left out as gone for good is not
    // passed on, because `watch` reads strictly and would refuse on it.
    let authority = authority
        .or(config.token_authority.as_ref())
        .ok_or_else(|| {
            classify_submit(&spacedeck::schedule::SubmitError::RunCoordinationRequired)
        })?;
    let code = watch_selected(
        cli,
        &watch_args,
        client,
        authority,
        inventory,
        inventory,
        run_id,
        spacedeck::ops::ReadBounds::of(config),
    )
    .await?;
    if let Err(error) = run_sync_hooks(
        cli,
        config,
        hosts_for,
        &manifest.manifest.sync_after,
        "sync_after",
        false,
    )
    .await
    {
        eprintln!("spacedeck: sync_after: {error}");
    }
    Ok(code)
}

/// What a gang resume read: the retained ranks, the hosts that were read
/// and answered, and the unanswered hosts an explicit `--on` left out.
struct GangRead {
    /// `(host, meta, status, liveness_error)` for every retained rank.
    ranks: Vec<(String, spacedeck::job::JobMeta, JobStatus, Option<String>)>,
    /// Every host read, minus [`GangRead::unread_excluded`]: where `watch`
    /// looks for the manifest and the ranks.
    read_hosts: Vec<Host>,
    /// Read hosts outside `--on` that did not answer, sorted by name.
    unread_excluded: Vec<String>,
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
async fn read_gang_ranks(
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
fn retained_gang_ranks(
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
        return Err(classify_resume(error, on));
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
type GangRanks = (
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
fn unanswered_resume(
    manifest_id: &str,
    on: &str,
    unanswered: Vec<(String, spacedeck::jobs::JobClientError)>,
) -> CliError {
    match spacedeck::schedule::ResumeError::unreachable(manifest_id, unanswered) {
        Some(error) => classify_resume(error, on),
        // Not reachable from the callers, which only build this for a
        // non-empty list; a refusal is still the safe answer.
        None => CliError::total_failure(format!(
            "cannot resume manifest {manifest_id:?}: the hosts matching {on} could not be read"
        ))
        .with_code(ErrorCode::Unreachable),
    }
}

/// Adds the stable token authority to the resume lookup scope when needed.
fn resume_search_hosts(
    hosts: &[Host],
    config: &spacedeck::Config,
    inventory: &[Host],
) -> Vec<Host> {
    let mut search_hosts = hosts.to_vec();
    if let Some(authority) = config.token_authority.as_ref()
        && let Ok(authority_host) = authority.host(inventory)
        && !search_hosts
            .iter()
            .any(|host| host.name == authority_host.name)
    {
        search_hosts.push(authority_host.clone());
    }
    search_hosts
}

/// What the stored manifest means for resume's kind-specific path.
enum StoredResume {
    /// Not found, or a matrix: both are `find_resumption`'s to answer.
    NotGang,
    Gang(Box<Manifest>),
}

/// Finds and parses the stored manifest before matrix recovery is attempted.
///
/// The search is the counted one: a manifest not found while some host did not
/// answer may be a gang stored on that host, and treating it as missing would
/// hand a gang to the matrix path's own search. An unanswered search is
/// refused here as `unreachable`, naming the hosts, whichever kind it was.
async fn find_stored_resume(
    client: &JobClient<'_>,
    search_hosts: &[Host],
    manifest_id: &str,
    on: &str,
) -> Result<StoredResume, CliError> {
    let (found_on, text) = match client
        .find_manifest_counted(search_hosts, manifest_id)
        .await
    {
        spacedeck::jobs::ManifestSearch::Found { host, text } => (host, text),
        spacedeck::jobs::ManifestSearch::Missing => return Ok(StoredResume::NotGang),
        spacedeck::jobs::ManifestSearch::Unanswered(unanswered) => {
            return Err(unanswered_resume(manifest_id, on, unanswered));
        }
    };
    let stored = Manifest::from_toml(&text).map_err(|e| {
        CliError::classified(
            format!("manifest stored on {found_on} is invalid: {e}"),
            ErrorCode::InvalidManifest,
        )
    })?;
    if stored.manifest.kind == spacedeck::manifest::ManifestKind::Gang {
        Ok(StoredResume::Gang(Box::new(stored)))
    } else {
        Ok(StoredResume::NotGang)
    }
}

/// Finds the matrix points left by a stored submission and decides whether to
/// print a plan or drain them.
async fn resume_matrix(
    context: &ResumeContext<'_, '_>,
    authority: &spacedeck::token::TokenAuthority,
    run_id: &spacedeck::run::RunId,
    ledger: Option<spacedeck::ledger::Ledger>,
) -> Result<ExitCode, CliError> {
    let ResumeContext {
        cli,
        args,
        client,
        config,
        inventory,
        hosts_for,
    } = context;
    // Find, parse, expand, subtract what is already on the fleet, resolve —
    // all of it in core, so a resume from the cockpit decides the same
    // things this one does. `--on` goes in as the narrowing of the manifest
    // core actually loads: it intersects each job's own host set and never
    // replaces it.
    let resolve = |expression: &str| hosts_for(expression).map_err(|error| error.message);
    let found = spacedeck::schedule::find_coordinated_resumption(
        client,
        authority,
        inventory,
        &args.manifest_id,
        Some(run_id),
        args.max_parallel,
        &config.limits,
        &resolve,
        config.defaults.max_concurrent.max(1),
        args.on.as_deref(),
    )
    .await
    .map_err(|e| classify_resume(e, args.search_expression()))?;

    report_resume_state(cli, args, &found.inner, Some(found.run_id.as_str()))?;

    if args.plan || found.inner.remaining.is_empty() {
        if found.inner.remaining.is_empty() && !cli.json {
            println!("nothing left to place");
        }
        return Ok(ExitCode::Success);
    }

    Box::pin(drain_resume(context, authority, &found, ledger)).await
}

/// Drains the points a matrix resume found, then runs its post-drain hook.
async fn drain_resume(
    context: &ResumeContext<'_, '_>,
    authority: &spacedeck::token::TokenAuthority,
    found: &spacedeck::schedule::CoordinatedResumption,
    ledger: Option<spacedeck::ledger::Ledger>,
) -> Result<ExitCode, CliError> {
    let ResumeContext {
        cli,
        args,
        client,
        config,
        inventory,
        hosts_for,
    } = context;
    let printer = Printer {
        json: cli.json,
        run_id: Some(found.run_id.as_str().to_owned()),
        placed: std::sync::atomic::AtomicUsize::new(0),
    };
    let observer = recorder(
        &printer,
        ledger,
        &found.inner.manifest.manifest.name,
        config,
        &warn_to_stderr,
    );
    // A resume drains to completion: it exists to finish a queue.
    let mut options = submit_options(config, None, args.allow_degraded, true);
    options.run_id = Some(found.run_id.clone());
    let drained = Box::pin(drain_until_interrupted(
        spacedeck::schedule::resume_coordinated_manifest(
            client, found, &options, authority, inventory, &observer,
        ),
    ))
    .await;
    let report = match drained {
        Some(Ok(report)) => report,
        Some(Err(error)) => {
            let indeterminate = match &error {
                spacedeck::schedule::CoordinatedResumeError::Client(inner) => {
                    submission_error_is_indeterminate(inner)
                }
                spacedeck::schedule::CoordinatedResumeError::Identity { .. }
                | spacedeck::schedule::CoordinatedResumeError::CapIncrease { .. } => false,
            };
            let classified = classify_coordinated_resume(error);
            let message = classified.message.clone();
            return Ok(drain_failure_classified(
                cli,
                "resume",
                &printer,
                &classified,
                &message,
                indeterminate,
                false,
            ));
        }
        None => {
            return Ok(interrupted(
                cli,
                "resume",
                &printer,
                &found.inner.manifest.manifest.name,
            ));
        }
    };
    // `resume` does not prune: it is picking up a queue somebody else's submit
    // already tidied for.
    summarise(
        cli.json,
        "resume",
        &report.report,
        found.inner.remaining.len(),
        &[],
        Some(report.run_id.as_str()),
    );

    // `resume` drains to completion, so this *is* where the last job reaches a
    // terminal state — and it ran nowhere else. A manifest submitted without
    // `--drain` and finished here therefore never collected its results: the
    // key was parsed, the jobs ran, and `sync_after = ["pull-logs"]` did
    // nothing at all. Non-fatal for the same reason it is under `--drain`: the
    // work is done and on the fleet whether or not fetching it worked, and 2 is
    // reserved for "nothing was executed".
    if let Err(error) = run_sync_hooks(
        cli,
        config,
        hosts_for,
        &found.inner.manifest.manifest.sync_after,
        "sync_after",
        false,
    )
    .await
    {
        eprintln!("spacedeck: sync_after: {error}");
    }

    Ok(drain_exit_code(&report.report))
}

/// Keeps legacy manifest reads available for a read-only plan. Such state has
/// no run identity and can never authorize placement or gang reattachment.
async fn resume_legacy_plan(
    cli: &crate::Cli,
    args: &ResumeArgs,
    client: &JobClient<'_>,
    config: &spacedeck::Config,
    search_hosts: &[Host],
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, CliError> + Sync),
) -> Result<ExitCode, CliError> {
    if !args.plan || args.run_id.is_some() {
        return Err(CliError::classified(
            format!(
                "manifest {:?} has no coordinated run record; legacy state is inspection-only",
                args.manifest_id
            ),
            ErrorCode::InvalidManifest,
        ));
    }
    if let StoredResume::Gang(stored) = find_stored_resume(
        client,
        search_hosts,
        &args.manifest_id,
        args.search_expression(),
    )
    .await?
    {
        let context = ResumeContext {
            cli,
            args,
            client,
            config,
            inventory: search_hosts,
            hosts_for,
        };
        return resume_gang(&context, None, None, stored.as_ref(), search_hosts).await;
    }

    let resolve = |expression: &str| hosts_for(expression).map_err(|error| error.message);
    let found = spacedeck::schedule::find_resumption(
        client,
        search_hosts,
        &args.manifest_id,
        args.max_parallel,
        &config.limits,
        &resolve,
        config.defaults.max_concurrent.max(1),
        args.on.as_deref(),
    )
    .await
    .map_err(|error| classify_resume(error, args.search_expression()))?;
    report_resume_state(cli, args, &found, None)?;
    if found.remaining.is_empty() && !cli.json {
        println!("nothing left to place");
    }
    Ok(ExitCode::Success)
}

/// `spacedeck resume`.
///
/// Re-adopts a half-drained manifest. The manifest's own text and every job it
/// produced live on targets, so this works from a machine that has never
/// seen the file — which is the point: a laptop starts a sweep, the laptop
/// closes, and the always-on host picks it up.
///
/// # Errors
///
/// When the manifest cannot be found anywhere on the host set.
pub async fn resume(
    cli: &crate::Cli,
    args: &ResumeArgs,
    hosts: &[Host],
    config: &spacedeck::Config,
    inventory: &[Host],
    // `Sync` because core holds this across an await while it looks for the
    // stored manifest.
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, CliError> + Sync),
) -> Result<ExitCode, CliError> {
    let requested_run_id = args.coordinated_run_id()?;
    if config.token_authority.is_none() && (!args.plan || requested_run_id.is_some()) {
        return Err(classify_submit(
            &spacedeck::schedule::SubmitError::RunCoordinationRequired,
        ));
    }
    let transport = crate::transport_for(cli)?;
    let client = match config.token_authority.clone() {
        Some(authority) => JobClient::with_authority(&transport, authority),
        None => JobClient::new(&transport),
    };

    // A stable authority may hold the only manifest copy even when the
    // original submit was narrowed with `--on`. Include it in the lookup
    // scope, while core still resolves the stored manifest's own placement
    // expression for what a matrix resume may launch.
    let search_hosts = resume_search_hosts(hosts, config, inventory);

    let Some(authority) = config.token_authority.as_ref() else {
        return resume_legacy_plan(cli, args, &client, config, &search_hosts, hosts_for).await;
    };
    let selected = match spacedeck::schedule::select_coordinated_run(
        &client,
        authority,
        inventory,
        &args.manifest_id,
        requested_run_id.as_ref(),
    )
    .await
    {
        Ok(selected) => selected,
        Err(spacedeck::schedule::ResumeError::LegacyPlacementRefused { .. })
            if args.plan && requested_run_id.is_none() =>
        {
            return resume_legacy_plan(cli, args, &client, config, &search_hosts, hosts_for).await;
        }
        Err(error) => return Err(classify_resume(error, args.search_expression())),
    };

    let selected_run_id = selected.record.run_id.clone();
    let context = ResumeContext {
        cli,
        args,
        client: &client,
        config,
        inventory,
        hosts_for,
    };
    match selected.record.kind {
        spacedeck::manifest::ManifestKind::Gang => {
            let text = std::str::from_utf8(&selected.snapshot).map_err(|error| {
                CliError::classified(
                    format!("coordinated run snapshot is not UTF-8 TOML: {error}"),
                    ErrorCode::InvalidManifest,
                )
            })?;
            let manifest = Manifest::from_toml(text).map_err(|error| {
                CliError::classified(
                    format!("coordinated run snapshot is invalid: {error}"),
                    ErrorCode::InvalidManifest,
                )
            })?;
            if manifest.manifest.name != args.manifest_id
                || manifest.manifest.kind != spacedeck::manifest::ManifestKind::Gang
            {
                return Err(CliError::classified(
                    "coordinated run snapshot does not match its manifest selector",
                    ErrorCode::InvalidManifest,
                ));
            }
            resume_gang(
                &context,
                Some(authority),
                Some(&selected.record),
                &manifest,
                &search_hosts,
            )
            .await
        }
        spacedeck::manifest::ManifestKind::Matrix => {
            let ledger = (!args.plan)
                .then(spacedeck::ledger::Ledger::discover)
                .flatten();
            Box::pin(resume_matrix(&context, authority, &selected_run_id, ledger)).await
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
