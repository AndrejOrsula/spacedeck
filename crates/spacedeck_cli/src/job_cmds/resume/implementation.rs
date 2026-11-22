//! Matrix and coordinated resume command implementation.

use super::super::{Printer, ResumeArgs, classify, drain, plan, submit, transfer};
use super::{ResumeContext, gang};
use crate::error::CliError;
use spacedeck::contract::{ErrorCode, ExitCode};
use spacedeck::job::{JobId, JobMeta, JobStatus};
use spacedeck::jobs::{JobClient, ManifestSearch};
use spacedeck::ledger::Ledger;
use spacedeck::manifest::{Manifest, ManifestKind};
use spacedeck::run::RunId;
use spacedeck::schedule::{
    CoordinatedResumeError, CoordinatedResumption, ResumeError, Resumption, SelectedCoordinatedRun,
    SubmitError,
};
use spacedeck::token::TokenAuthority;
use spacedeck::transport::Transport;
use spacedeck::{Host, contract, manifest, schedule};
use std::collections::BTreeMap;
use std::str;
use std::sync::atomic::AtomicUsize;

/// Prints the jobs a resume found already on the fleet.
///
/// Its own function only because `resume` reached the line limit; the listing
/// is what makes a resume readable — it says what it is *not* going to do.
fn print_already_placed(
    existing: &[(String, JobMeta, JobStatus)],
    liveness_errors: &BTreeMap<(String, JobId), String>,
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
    found: &Resumption,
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
        let previews = manifest::preview_matrix(&found.manifest, &found.remaining)
            .map_err(|error| plan::preview_error(&error))?;
        println!("  remaining commands:");
        let mut commands = String::new();
        manifest::append_command_previews(&mut commands, &previews);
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
pub(super) fn resume_head_json(
    args: &ResumeArgs,
    found: &Resumption,
    will_drain: bool,
    run_id: Option<&str>,
) -> Result<serde_json::Value, CliError> {
    let total = found.planned.len();
    let remaining = found.remaining.len();
    let previews = manifest::preview_matrix(&found.manifest, &found.remaining)
        .map_err(|error| plan::preview_error(&error))?;
    let mut body = serde_json::json!({
        "schema": contract::SCHEMA,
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
        "jobs": previews.iter().map(plan::preview_json).collect::<Vec<_>>(),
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
    drain::attach_run_id(&mut body, run_id);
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
        ManifestSearch::Found { host, text } => (host, text),
        ManifestSearch::Missing => return Ok(StoredResume::NotGang),
        ManifestSearch::Unanswered(unanswered) => {
            return Err(gang::unanswered_resume(manifest_id, on, unanswered));
        }
    };
    let stored = Manifest::from_toml(&text).map_err(|e| {
        CliError::classified(
            format!("manifest stored on {found_on} is invalid: {e}"),
            ErrorCode::InvalidManifest,
        )
    })?;
    if stored.manifest.kind == ManifestKind::Gang {
        Ok(StoredResume::Gang(Box::new(stored)))
    } else {
        Ok(StoredResume::NotGang)
    }
}

/// Finds the matrix points left by a stored submission and decides whether to
/// print a plan or drain them.
async fn resume_matrix(
    context: &ResumeContext<'_, '_>,
    authority: &TokenAuthority,
    run_id: &RunId,
    ledger: Option<Ledger>,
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
    let found = schedule::find_coordinated_resumption(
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
    .map_err(|e| classify::classify_resume(e, args.search_expression()))?;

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
    authority: &TokenAuthority,
    found: &CoordinatedResumption,
    ledger: Option<Ledger>,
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
        placed: AtomicUsize::new(0),
    };
    let observer = drain::recorder(
        &printer,
        ledger,
        &found.inner.manifest.manifest.name,
        config,
        &drain::warn_to_stderr,
    );
    // A resume drains to completion: it exists to finish a queue.
    let mut options = submit::submit_options(config, None, args.allow_degraded, true);
    options.run_id = Some(found.run_id.clone());
    let drained = Box::pin(drain::drain_until_interrupted(
        schedule::resume_coordinated_manifest(
            client, found, &options, authority, inventory, &observer,
        ),
    ))
    .await;
    let report = match drained {
        Some(Ok(report)) => report,
        Some(Err(error)) => {
            let indeterminate = match &error {
                CoordinatedResumeError::Client(inner) => {
                    classify::submission_error_is_indeterminate(inner)
                }
                CoordinatedResumeError::Identity { .. }
                | CoordinatedResumeError::CapIncrease { .. } => false,
            };
            let classified = classify::classify_coordinated_resume(error);
            let message = classified.message.clone();
            return Ok(classify::drain_failure_classified(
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
            return Ok(drain::interrupted(
                cli,
                "resume",
                &printer,
                &found.inner.manifest.manifest.name,
            ));
        }
    };
    // `resume` does not prune: it is picking up a queue somebody else's submit
    // already tidied for.
    drain::summarise(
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
    if let Err(error) = transfer::run_sync_hooks(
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

    Ok(drain::drain_exit_code(&report.report))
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
        return gang::resume_gang(&context, None, None, stored.as_ref(), search_hosts).await;
    }

    legacy_matrix_plan(cli, args, client, config, search_hosts, hosts_for).await
}

/// The read-only plan for a legacy matrix manifest: what it covers and what
/// is left, with no run identity to place the rest under.
async fn legacy_matrix_plan(
    cli: &crate::Cli,
    args: &ResumeArgs,
    client: &JobClient<'_>,
    config: &spacedeck::Config,
    search_hosts: &[Host],
    hosts_for: &(dyn Fn(&str) -> Result<Vec<Host>, CliError> + Sync),
) -> Result<ExitCode, CliError> {
    let resolve = |expression: &str| hosts_for(expression).map_err(|error| error.message);
    let found = schedule::find_resumption(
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
    .map_err(|error| classify::classify_resume(error, args.search_expression()))?;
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
    refuse_uncoordinated(args, config, requested_run_id.as_ref())?;
    let transport = crate::transport_for(cli)?;
    let client = resume_client(&transport, config);

    // A stable authority may hold the only manifest copy even when the
    // original submit was narrowed with `--on`. Include it in the lookup
    // scope, while core still resolves the stored manifest's own placement
    // expression for what a matrix resume may launch.
    let search_hosts = resume_search_hosts(hosts, config, inventory);

    let Some(authority) = config.token_authority.as_ref() else {
        return resume_legacy_plan(cli, args, &client, config, &search_hosts, hosts_for).await;
    };
    let selected = match schedule::select_coordinated_run(
        &client,
        authority,
        inventory,
        &args.manifest_id,
        requested_run_id.as_ref(),
    )
    .await
    {
        Ok(selected) => selected,
        Err(ResumeError::LegacyPlacementRefused { .. })
            if args.plan && requested_run_id.is_none() =>
        {
            return resume_legacy_plan(cli, args, &client, config, &search_hosts, hosts_for).await;
        }
        Err(error) => return Err(classify::classify_resume(error, args.search_expression())),
    };

    let context = ResumeContext {
        cli,
        args,
        client: &client,
        config,
        inventory,
        hosts_for,
    };
    resume_selected(&context, authority, &selected, &search_hosts).await
}

/// Refuses a resume that would place work, or names a run, without a stable
/// token authority to coordinate it.
fn refuse_uncoordinated(
    args: &ResumeArgs,
    config: &spacedeck::Config,
    requested_run_id: Option<&RunId>,
) -> Result<(), CliError> {
    if config.token_authority.is_none() && (!args.plan || requested_run_id.is_some()) {
        return Err(classify::classify_submit(
            &SubmitError::RunCoordinationRequired,
        ));
    }
    Ok(())
}

/// The job client a resume reads and places through, with the configured
/// token authority when there is one.
fn resume_client<'a>(transport: &'a dyn Transport, config: &spacedeck::Config) -> JobClient<'a> {
    match config.token_authority.clone() {
        Some(authority) => JobClient::with_authority(transport, authority),
        None => JobClient::new(transport),
    }
}

/// Resumes the coordinated run `select_coordinated_run` chose, by its kind.
async fn resume_selected(
    context: &ResumeContext<'_, '_>,
    authority: &TokenAuthority,
    selected: &SelectedCoordinatedRun,
    search_hosts: &[Host],
) -> Result<ExitCode, CliError> {
    let selected_run_id = selected.record.run_id.clone();
    match selected.record.kind {
        ManifestKind::Gang => {
            let manifest = gang_snapshot(&selected.snapshot, &context.args.manifest_id)?;
            gang::resume_gang(
                context,
                Some(authority),
                Some(&selected.record),
                &manifest,
                search_hosts,
            )
            .await
        }
        ManifestKind::Matrix => {
            let ledger = (!context.args.plan).then(Ledger::discover).flatten();
            Box::pin(resume_matrix(context, authority, &selected_run_id, ledger)).await
        }
    }
}

/// The gang manifest a coordinated run's snapshot holds, refused unless it is
/// the gang the selector named.
pub(super) fn gang_snapshot(snapshot: &[u8], manifest_id: &str) -> Result<Manifest, CliError> {
    let text = str::from_utf8(snapshot).map_err(|error| {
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
    if manifest.manifest.name != manifest_id || manifest.manifest.kind != ManifestKind::Gang {
        return Err(CliError::classified(
            "coordinated run snapshot does not match its manifest selector".to_owned(),
            ErrorCode::InvalidManifest,
        ));
    }
    Ok(manifest)
}
