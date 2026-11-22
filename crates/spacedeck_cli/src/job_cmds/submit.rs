//! `spacedeck submit`: matrix and gang submission, their failure reports and gang supervision.

use super::admission::GangCandidates;
use super::drain::Interrupt;
use super::{
    DEFAULT_GANG_WATCH_INTERVAL_SECS, Placement, Printer, SubmitArgs, WatchArgs, admission,
    classify, drain, plan, transfer, watch,
};
use crate::error::CliError;
use jiff::Timestamp;
use spacedeck::contract::{ErrorCode, ExitCode};
use spacedeck::gang::OnWorkerExit;
use spacedeck::jobs::JobClient;
use spacedeck::ledger::Ledger;
use spacedeck::manifest::Manifest;
use spacedeck::ops::ReadBounds;
use spacedeck::ring::Ring;
use spacedeck::run::RunId;
use spacedeck::schedule::{
    DrainObserver, GangSubmitReport, JobOutcome, PrepareError, Prepared, PreparedGang,
    PreparedSubmission, PruneFailure, SubmitError, SubmitOptions, SubmittedSubmission,
};
use spacedeck::telemetry::Sampler;
use spacedeck::token::TokenAuthority;
use spacedeck::{Host, contract, manifest, schedule};
use std::cell::RefCell;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, atomic};
use std::{fs, io};

/// Reads a manifest from a path, or from standard input for `-`.
///
/// # Errors
///
/// The message a caller prints, naming the path or the stream.
///
/// A file that is not there is `not_found`, as the contract says of a
/// manifest; any other read failure is `invalid_arguments`.
fn read_manifest(path: &Path) -> Result<String, CliError> {
    if path == Path::new("-") {
        use std::io::Read as _;
        let mut text = String::new();
        io::stdin().read_to_string(&mut text).map_err(|e| {
            CliError::usage(format!(
                "could not read the manifest from standard input: {e}"
            ))
            .with_code(ErrorCode::InvalidArguments)
        })?;
        return Ok(text);
    }
    fs::read_to_string(path).map_err(|e| {
        let message = format!("could not read {}: {e}", path.display());
        if e.kind() == ErrorKind::NotFound {
            CliError::not_found(message)
        } else {
            CliError::usage(message).with_code(ErrorCode::InvalidArguments)
        }
    })
}

/// Parses `--set axis=v1,v2` into the overrides core applies.
///
/// Values are typed the way TOML would have typed them — `3` is an integer and
/// `ppo` is a string — so that a narrowed run plans the same points the file
/// would have planned with those values written in it.
///
/// # Errors
///
/// A message naming the argument, for anything without an `=` or with an empty
/// axis name.
fn parse_axis_overrides(
    sets: &[String],
) -> Result<Vec<(String, Vec<manifest::AxisValue>)>, String> {
    use spacedeck::manifest::AxisValue;

    let mut overrides = Vec::with_capacity(sets.len());
    for raw in sets {
        let Some((axis, values)) = raw.split_once('=') else {
            return Err(format!(
                "--set {raw:?} is not `axis=value`; several values are a comma-separated list"
            ));
        };
        let axis = axis.trim();
        if axis.is_empty() {
            return Err(format!("--set {raw:?} names no axis"));
        }
        let parsed: Vec<AxisValue> = values
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(axis_value)
            .collect();
        if parsed.is_empty() {
            return Err(format!(
                "--set {raw:?} has no values; an axis with no points plans no jobs"
            ));
        }
        overrides.push((axis.to_owned(), parsed));
    }
    Ok(overrides)
}

/// One `--set` value, typed the way TOML would have typed it.
fn axis_value(value: &str) -> manifest::AxisValue {
    use spacedeck::manifest::AxisValue;

    if let Ok(number) = value.parse::<i64>() {
        return AxisValue::Int(number);
    }
    if let Ok(number) = value.parse::<f64>() {
        return AxisValue::Float(number);
    }
    match value {
        "true" => AxisValue::Bool(true),
        "false" => AxisValue::Bool(false),
        other => AxisValue::Str(other.to_owned()),
    }
}

/// Whether a shared submit error leaves target state unknown.
fn submit_error_is_indeterminate(error: &SubmitError) -> bool {
    match error {
        SubmitError::Client(error) => classify::submission_error_is_indeterminate(error),
        SubmitError::ManifestStoreIndeterminate { .. }
        | SubmitError::TokenExecutionUnknown { .. }
        | SubmitError::PreLaunchHook { .. }
        | SubmitError::RunProgressUnknown { .. } => true,
        SubmitError::RunCoordinationRequired
        | SubmitError::RunSelection(_)
        | SubmitError::RunIdNotSelectable
        | SubmitError::RunCapIncrease { .. }
        | SubmitError::ManifestStore { .. }
        | SubmitError::TokenPending { .. }
        | SubmitError::TokenConflict { .. }
        | SubmitError::GangAdmission(_)
        | SubmitError::GangReservationRefused
        | SubmitError::Fingerprint(_) => false,
    }
}

/// `spacedeck submit`.
///
/// # Errors
///
/// Any manifest, inventory or transport failure, as a message for the caller to
/// print.
pub async fn submit(
    cli: &crate::Cli,
    args: &SubmitArgs,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
    config: &spacedeck::Config,
    inventory: &[Host],
) -> Result<(ExitCode, Placement), CliError> {
    let prepared = prepare(args, hosts_for, config)?;

    let placement = Placement::of(prepared.manifest().manifest.on.as_str(), prepared.hosts());
    let mut options = submit_options(config, args.token.clone(), args.allow_degraded, args.drain);
    let run_id = schedule::submission_run_id(&prepared, &options)
        .map_err(|error| classify::classify_submit(&error))?;
    options.run_id = Some(run_id.clone());
    if args.plan {
        plan_submission(cli, &prepared, config, &run_id).await?;
        return Ok((ExitCode::Success, placement));
    }

    let authority = config
        .token_authority
        .as_ref()
        .ok_or_else(|| classify::classify_submit(&SubmitError::RunCoordinationRequired))?;

    let transport = crate::transport_for(cli)?;
    let client = JobClient::with_authority(&transport, authority.clone());
    let context = SubmitContext {
        cli,
        args,
        hosts_for,
        config,
        inventory,
        ledger: Ledger::discover(),
    };

    Box::pin(submit_prepared(
        &context, &prepared, &client, &options, authority, &run_id,
    ))
    .await
}

/// Reads the manifest, applies `--set`, expands it and resolves its hosts, all
/// in core.
fn prepare(
    args: &SubmitArgs,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
    config: &spacedeck::Config,
) -> Result<PreparedSubmission, CliError> {
    let text = read_manifest(&args.manifest)?;
    let axes = parse_axis_overrides(&args.set)?;

    // Read, override, expand, resolve and dispatch by kind — all in core.
    // A gang stays a gang all the way to target-side admission; it
    // never reaches the matrix expander or this face's old launch path.
    //
    // The core carries a resolver failure as its sentence only, which this
    // face used to classify as `invalid_host_set` whatever the resolver had
    // said — so `%gpu matched no hosts` was `matched_nothing` on `run` and
    // `invalid_host_set` on `submit` (one code per refusal). The
    // resolver's own classified error is kept here and used when the
    // sentence the core returns is that one.
    let resolver_error = RefCell::new(None::<CliError>);
    let remembering = |expression: &str| {
        hosts_for(expression).map_err(|error| {
            let message = error.message.clone();
            *resolver_error.borrow_mut() = Some(error);
            message
        })
    };
    let prepared = schedule::prepare_submission_with(
        &text,
        args.on.as_deref(),
        &axes,
        args.max_parallel,
        &config.limits,
        &remembering,
    )
    .map_err(|e| match (&e, resolver_error.take()) {
        (PrepareError::Hosts(message), Some(original))
            if message.contains(&original.message) && original.code.is_some() =>
        {
            CliError {
                message: classify::prepare_message(&args.manifest, &e),
                ..original
            }
        }
        _ => classify::classify_prepare(&args.manifest, &e),
    })?;
    Ok(prepared)
}

/// Submits a prepared manifest by its kind.
async fn submit_prepared(
    context: &SubmitContext<'_>,
    prepared: &PreparedSubmission,
    client: &JobClient<'_>,
    options: &SubmitOptions,
    authority: &TokenAuthority,
    run_id: &RunId,
) -> Result<(ExitCode, Placement), CliError> {
    match prepared {
        PreparedSubmission::Matrix(matrix) => {
            Box::pin(submit_matrix(
                context, matrix, prepared, client, options, authority, run_id,
            ))
            .await
        }
        PreparedSubmission::Gang(gang) => {
            submit_gang_shared(context, gang, prepared, client, options, authority, run_id).await
        }
    }
}

/// Plans either manifest kind through the same preparation seam as execution.
///
/// Ordinary matrix planning is local; disk/session policies sample current
/// capacity and telemetry. Gang planning asks current occupancy because a
/// declared slot count cannot prove an all-or-nothing admission.
async fn plan_submission(
    cli: &crate::Cli,
    prepared: &PreparedSubmission,
    config: &spacedeck::Config,
    run_id: &RunId,
) -> Result<(), CliError> {
    match prepared {
        PreparedSubmission::Matrix(prepared) => {
            plan_matrix_submission(cli, prepared, config, run_id).await?;
        }
        PreparedSubmission::Gang(prepared) => {
            plan_gang_submission(cli, prepared, config, run_id).await?;
        }
    }
    Ok(())
}

/// Plans a matrix, sampling policy capacity only when policy admission needs it.
async fn plan_matrix_submission(
    cli: &crate::Cli,
    prepared: &Prepared,
    config: &spacedeck::Config,
    run_id: &RunId,
) -> Result<(), CliError> {
    let policy_plan = if prepared.manifest.manifest.policy().is_active() {
        let transport = crate::transport_for(cli)?;
        let client = JobClient::new(&transport);
        Some(plan::matrix_policy_plan(&client, prepared, config).await)
    } else {
        None
    };
    plan::plan(
        cli.json,
        &prepared.manifest,
        &prepared.planned,
        &prepared.hosts,
        &prepared.expression,
        config,
        run_id.as_str(),
        policy_plan.as_ref(),
    )
}

/// Plans a gang using current capacity and the admission placement rules.
async fn plan_gang_submission(
    cli: &crate::Cli,
    prepared: &PreparedGang,
    config: &spacedeck::Config,
    run_id: &RunId,
) -> Result<(), CliError> {
    let transport = crate::transport_for(cli)?;
    let client = JobClient::new(&transport);
    let GangCandidates {
        candidates,
        unreachable,
        capacity_policies,
        refused,
    } = admission::gang_candidates(&client, &prepared.hosts, config.defaults.max_concurrent).await;
    // As admission does: a rank that can only land on a host
    // that is not its pinned machine refuses; otherwise it is named.
    for error in refused {
        let host = error.host().unwrap_or_default().to_owned();
        if prepared
            .host_sets
            .values()
            .any(|names| names.len() == 1 && names.contains(&host))
        {
            return Err(CliError::from(error));
        }
        if !cli.json {
            eprintln!("excluded {host}: {error}");
        }
    }
    // The plan judges host windows and weekday reservations as
    // admission does.
    let now = Timestamp::now();
    let constrained = |expression: &str, host: &Host| {
        schedule::rank_may_use(&prepared.host_sets, expression, host, now)
    };
    let candidate_slots: Vec<(Host, u32)> = candidates
        .into_iter()
        .map(|candidate| (candidate.host, candidate.free_slots))
        .collect();
    let admission = prepared
        .plan
        .admit_with_limits(
            &candidate_slots,
            &constrained,
            &prepared.limits,
            Some(prepared.max_parallel),
        )
        .map_err(|error| {
            admission::admission_failure(&error.to_string(), &unreachable, prepared.hosts.len())
        })?;
    admission::warn_about_unreachable(cli, &unreachable);
    admission::show_admission(
        cli,
        &prepared.manifest,
        &prepared.plan,
        &admission,
        Some(&capacity_policies),
        true,
        Some(run_id.as_str()),
    )
}

/// Reports idempotency and retention warnings after a matrix claim.
fn report_manifest_storage(
    cli: &crate::Cli,
    stored_on: Option<&str>,
    prune_failed: &[PruneFailure],
) {
    if stored_on.is_none() && !cli.json {
        eprintln!(
            "spacedeck: could not store the manifest on any host; `resume` will need the file"
        );
    }
    for failure in prune_failed {
        // stderr, so a `--json` consumer's stdout keeps exactly the shape its
        // schema promises.
        eprintln!(
            "warning: could not prune finished job directories on {}: {}",
            failure.host, failure.error
        );
    }
}

/// Executes an ordinary matrix after preparation.
///
/// The claim/store half remains separate so `sync_before` runs after the
/// recoverable manifest is published and a replay runs no hook or launch.
async fn submit_matrix(
    context: &SubmitContext<'_>,
    prepared: &Prepared,
    submission: &PreparedSubmission,
    client: &JobClient<'_>,
    options: &SubmitOptions,
    authority: &TokenAuthority,
    run_id: &RunId,
) -> Result<(ExitCode, Placement), CliError> {
    let printer = Printer {
        json: context.cli.json,
        run_id: Some(run_id.as_str().to_owned()),
        placed: AtomicUsize::new(0),
    };
    let observer = drain::recorder(
        &printer,
        context.ledger.clone(),
        &prepared.manifest.manifest.name,
        context.config,
        &drain::warn_to_stderr,
    );
    let submitted = Box::pin(drain::drain_until_interrupted(
        schedule::submit_prepared_with_run_authority_and_hook(
            client,
            submission,
            options,
            authority,
            context.inventory,
            &observer,
            || async {
                transfer::run_sync_hooks(
                    context.cli,
                    context.config,
                    context.hosts_for,
                    &prepared.manifest.manifest.sync_before,
                    "sync_before",
                    true,
                )
                .await
                .map_err(|error| SubmitError::PreLaunchHook {
                    detail: error.message,
                })
            },
        ),
    ))
    .await;
    let code = match submitted {
        None => drain::interrupted(
            context.cli,
            "submit",
            &printer,
            &prepared.manifest.manifest.name,
        ),
        Some(Err(error)) => report_matrix_submit_failure(context.cli, &printer, &error),
        Some(Ok(submitted)) => {
            if submitted.run_id != *run_id {
                let code = report_uninterpretable_result(
                    context.cli,
                    &printer,
                    "coordinated submit returned a different run identity than its plan",
                );
                return Ok((code, Placement::of(&prepared.expression, &prepared.hosts)));
            }
            match submitted.outcome {
                SubmittedSubmission::AlreadyDone { owner } => {
                    report_idempotent(
                        context.cli,
                        context.args.token.as_deref().unwrap_or_default(),
                        &owner,
                        Some(submitted.run_id.as_str()),
                    );
                    ExitCode::Success
                }
                SubmittedSubmission::Matrix(report) => {
                    report_manifest_storage(
                        context.cli,
                        report.stored_on.as_deref(),
                        &report.prune_failed,
                    );
                    drain::summarise(
                        context.cli.json,
                        "submit",
                        &report.report,
                        prepared.planned.len(),
                        &prune_failed_names(&report.prune_failed),
                        Some(submitted.run_id.as_str()),
                    );
                    after_the_drain(context, prepared, context.args.drain).await;
                    drain::drain_exit_code(&report.report)
                }
                SubmittedSubmission::Gang(_) => report_uninterpretable_result(
                    context.cli,
                    &printer,
                    "core returned a gang result for a matrix manifest; refusing to interpret it",
                ),
            }
        }
    };
    Ok((code, Placement::of(&prepared.expression, &prepared.hosts)))
}

/// Closes a matrix submit on a core result this client cannot interpret.
///
/// Placement records may already be written, so the close is the failed
/// `summary` every drain failure gets; it used to be the bare error
/// envelope, and the stream did not end in a `summary`. What the targets
/// hold is unknown, so the failure is indeterminate and total.
fn report_uninterpretable_result(cli: &crate::Cli, printer: &Printer, message: &str) -> ExitCode {
    let error = CliError::total_failure(message.to_owned()).with_code(ErrorCode::Internal);
    if cli.json {
        let mut body = classify::failure_summary("submit", &error, printer.anything_placed(), true);
        drain::attach_run_id(&mut body, printer.run_id.as_deref());
        println!("{body}");
    } else {
        if let Some(run_id) = printer.run_id.as_deref() {
            eprintln!("run {run_id}");
        }
        eprintln!("spacedeck: {message}");
    }
    ExitCode::TotalFailure
}

fn report_matrix_submit_failure(
    cli: &crate::Cli,
    printer: &Printer,
    error: &SubmitError,
) -> ExitCode {
    if let SubmitError::Client(error) = error {
        return classify::drain_failure(cli, "submit", printer, error, true);
    }
    let indeterminate = submit_error_is_indeterminate(error);
    let classified = classify::classify_submit(error);
    if cli.json {
        let mut body = classify::failure_summary(
            "submit",
            &classified,
            printer.anything_placed(),
            indeterminate,
        );
        drain::attach_run_id(&mut body, printer.run_id.as_deref());
        println!("{body}");
    } else {
        if let Some(run_id) = printer.run_id.as_deref() {
            eprintln!("run {run_id}");
        }
        eprintln!("spacedeck: {error}");
        if indeterminate {
            eprintln!(
                "  execution or durable progress may differ; reconcile target state before retrying"
            );
        }
    }
    if indeterminate {
        ExitCode::TotalFailure
    } else {
        // A token refusal comes back before the claim and is the one exit 2
        // this seam still has; anything after the claim executed something.
        printer.failure_code(classified.exit)
    }
}

/// The `sync_after` half of a submit, which only a `--drain` can reach.
async fn after_the_drain(context: &SubmitContext<'_>, prepared: &Prepared, drained: bool) {
    let hooks = &prepared.manifest.manifest.sync_after;
    if drained {
        // After the last job reaches a terminal state, which is exactly where a
        // `--drain` returns. Reported, not fatal, and specifically never a
        // usage error: by this point the jobs have run, and 2 is reserved for
        // "nothing was executed". A `sync_after` that could not fetch
        // results leaves the drain's own outcome as the exit code.
        if let Err(error) = transfer::run_sync_hooks(
            context.cli,
            context.config,
            context.hosts_for,
            hooks,
            "sync_after",
            false,
        )
        .await
        {
            eprintln!("spacedeck: sync_after: {error}");
        }
    } else if !hooks.is_empty() && !context.cli.json {
        // Said rather than left to be noticed. `sync_after` fires when the last
        // job reaches a terminal state, and this path returns with the queue
        // live, so it cannot fire here — but a manifest that declares one was
        // written by somebody expecting their results to be fetched.
        eprintln!(
            "  sync_after ({}) runs when the queue finishes: `submit --drain`, or `resume`",
            hooks.join(", ")
        );
    }
}

/// Executes a gang through the shared core submission seam.
///
/// The core owns token claiming, manifest publication, caps-aware admission,
/// stable per-rank ids and launch/unwind. The CLI keeps only hooks, output and
/// optional client-attached supervision here.
async fn submit_gang_shared(
    context: &SubmitContext<'_>,
    prepared: &PreparedGang,
    submission: &PreparedSubmission,
    client: &JobClient<'_>,
    options: &SubmitOptions,
    authority: &TokenAuthority,
    run_id: &RunId,
) -> Result<(ExitCode, Placement), CliError> {
    // A drain listens from before the claim, the hook and the launch until
    // its watch, which detaches at once on a Ctrl-C received meanwhile. The
    // launch itself is never abandoned midway: the core owns its unwind.
    let interrupt = context.args.drain.then(Interrupt::listen);
    let observer = GangObserver::default();
    let submitted = schedule::submit_prepared_with_run_authority_and_hook(
        client,
        submission,
        options,
        authority,
        context.inventory,
        &observer,
        || gang_before_launch(context, prepared),
    )
    .await;
    let submitted = match submitted {
        Ok(submitted) => submitted,
        Err(error) => {
            return Ok(report_gang_failure(
                context,
                prepared,
                &observer,
                run_id.as_str(),
                &error,
            ));
        }
    };

    if submitted.run_id != *run_id {
        return Err(CliError::total_failure(
            "coordinated submit returned a different run identity than its plan".to_owned(),
        )
        .with_code(ErrorCode::Internal));
    }
    match submitted.outcome {
        SubmittedSubmission::AlreadyDone { owner } => {
            report_idempotent(
                context.cli,
                context.args.token.as_deref().unwrap_or_default(),
                &owner,
                Some(submitted.run_id.as_str()),
            );
            Ok((
                ExitCode::Success,
                Placement::of(&prepared.expression, &prepared.hosts),
            ))
        }
        // The claim has run by now, so this is never "nothing was executed".
        SubmittedSubmission::Matrix(_) => Err(CliError::total_failure(
            "core returned a matrix result for a gang manifest; refusing to interpret it"
                .to_owned(),
        )
        .with_code(ErrorCode::Internal)),
        SubmittedSubmission::Gang(report) => {
            finish_gang_submission(
                context,
                prepared,
                *report,
                authority,
                &submitted.run_id,
                interrupt,
            )
            .await
        }
    }
}

/// Runs the pre-launch sync hook with the scheduler's error boundary.
async fn gang_before_launch(
    context: &SubmitContext<'_>,
    prepared: &PreparedGang,
) -> Result<(), SubmitError> {
    transfer::run_sync_hooks(
        context.cli,
        context.config,
        context.hosts_for,
        &prepared.manifest.manifest.sync_before,
        "sync_before",
        true,
    )
    .await
    .map_err(|error| SubmitError::PreLaunchHook {
        detail: error.message,
    })
}

/// Converts a failed gang submission into the CLI's stable exit/report shape.
fn report_gang_failure(
    context: &SubmitContext<'_>,
    prepared: &PreparedGang,
    observer: &GangObserver,
    run_id: &str,
    error: &SubmitError,
) -> (ExitCode, Placement) {
    let indeterminate = submit_error_is_indeterminate(error);
    let placed = observer.anything_placed();
    let classified = classify::classify_submit(error);
    let code = if indeterminate || placed {
        // A gang is all-or-nothing: a rank that was placed is unwound by the
        // core before this reports, so a failure with ranks placed is total.
        ExitCode::TotalFailure
    } else {
        // Before the claim the error's own class stands (a token refusal is
        // exit 2); after it, something was executed and 2 is never true.
        classified.exit
    };
    if context.cli.json {
        let mut body = classify::failure_summary("submit", &classified, placed, indeterminate);
        if let Some(map) = body.as_object_mut() {
            map.insert("kind".to_owned(), serde_json::json!("gang"));
            map.insert("run_id".to_owned(), serde_json::json!(run_id));
        }
        println!("{body}");
    } else {
        eprintln!("run {run_id}");
        eprintln!("spacedeck: {error}");
        if indeterminate {
            eprintln!(
                "  execution or durable progress may differ; reconcile target state before retrying"
            );
        }
    }
    (code, Placement::of(&prepared.expression, &prepared.hosts))
}

/// Presents a successful gang admission and, given a drain's `interrupt`
/// listener, supervises its ranks.
async fn finish_gang_submission(
    context: &SubmitContext<'_>,
    prepared: &PreparedGang,
    report: GangSubmitReport,
    authority: &TokenAuthority,
    run_id: &RunId,
    interrupt: Option<Interrupt>,
) -> Result<(ExitCode, Placement), CliError> {
    admission::show_admission(
        context.cli,
        &prepared.manifest,
        &prepared.plan,
        &report.admission,
        None,
        false,
        Some(run_id.as_str()),
    )?;
    warn_prune_failures(&report.prune_failed);

    if context.cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": contract::SCHEMA,
                "ok": true,
                "command": "submit",
                "kind": "gang",
                "gang": prepared.manifest.manifest.name,
                "run_id": run_id.as_str(),
                "launched": report.launched.iter().map(|(rank, host, id)| serde_json::json!({
                    "rank": rank, "host": host, "job_id": id,
                })).collect::<Vec<_>>(),
                "supervised": context.args.drain,
                "note": if prepared.plan.on_worker_exit == OnWorkerExit::Kill && !context.args.drain {
                    "on_worker_exit = \"kill\" needs a live client; run `spacedeck watch` or this gang is unsupervised"
                } else {
                    ""
                },
            })
        );
    } else {
        // The rank rows are the gang's only human result; the supervision
        // warning below is guidance for what to do next.
        for (rank, host, id) in &report.launched {
            println!("placed  rank {rank}  {host}  {id}");
        }
        if prepared.plan.on_worker_exit == OnWorkerExit::Kill && !context.args.drain {
            eprintln!(
                "warning: on_worker_exit = \"kill\" needs a live client to enforce it. \
                 This gang is unsupervised until someone runs `spacedeck watch {}`.",
                prepared.manifest.manifest.name
            );
        }
    }

    let code = match interrupt {
        Some(interrupt) => {
            supervise_gang(
                context,
                &prepared.manifest,
                &prepared.hosts,
                authority,
                run_id,
                interrupt,
            )
            .await?
        }
        None => ExitCode::Success,
    };
    Ok((code, Placement::of(&prepared.expression, &prepared.hosts)))
}

/// Tracks gang rank placement without changing the gang's output shape.
#[derive(Default)]
struct GangObserver {
    placed: AtomicUsize,
}

impl GangObserver {
    fn placed_count(&self) -> usize {
        self.placed.load(atomic::Ordering::Relaxed)
    }

    fn anything_placed(&self) -> bool {
        self.placed_count() > 0
    }
}

impl DrainObserver for GangObserver {
    fn placed(&self, _outcome: &JobOutcome) {
        self.placed.fetch_add(1, atomic::Ordering::Relaxed);
    }
}

fn warn_prune_failures(failures: &[PruneFailure]) {
    for failure in failures {
        eprintln!(
            "warning: could not prune finished job directories on {}: {}",
            failure.host, failure.error
        );
    }
}

/// The deployment's half of a submit's options, which is the same for `submit`
/// and `resume`.
pub(super) fn submit_options(
    config: &spacedeck::Config,
    token: Option<String>,
    allow_degraded: bool,
    drain_to_completion: bool,
) -> SubmitOptions {
    SubmitOptions {
        token,
        run_id: None,
        allow_degraded,
        drain_to_completion,
        retention_days: config.defaults.job_retention_days,
        concurrency: config.defaults.max_concurrent,
        env_passthrough: config.defaults.env_passthrough.clone(),
        max_tenants: Some(config.limits.max_tenants),
        sampler: Some(Arc::new(placement_sampler(config))),
        wall_clock: None,
    }
}

/// The telemetry sampler placement reads with on this face: the deployment's
/// TTL and deadline, the shared ring, and the CLI's blocking-read admission.
/// `submit` drains and `run --pick` read through the same one.
pub(crate) fn placement_sampler(config: &spacedeck::Config) -> Sampler {
    Sampler::new(config.defaults.sampler_ttl)
        .with_deadline(config.defaults.telemetry_timeout)
        .with_ring(
            Ring::discover(config.defaults.ring_samples).map(|ring| ring.with_sampled_by("cli")),
        )
        .with_blocking_admission(crate::blocking_reads().clone())
}

/// The hosts a prune failed on, for the closing summary's `prune_failed` key.
fn prune_failed_names(failures: &[PruneFailure]) -> Vec<String> {
    failures.iter().map(|f| f.host.clone()).collect()
}

/// Says that an idempotency token had already been spent, and by whom.
fn report_idempotent(cli: &crate::Cli, token: &str, owner: &str, run_id: Option<&str>) {
    if cli.json {
        let mut body = serde_json::json!({
            "schema": contract::SCHEMA,
            "ok": true,
            "command": "submit",
            "idempotent": true,
            "token": token,
            "owner": owner,
        });
        drain::attach_run_id(&mut body, run_id);
        println!("{body}");
    } else {
        if let Some(run_id) = run_id {
            println!("run {run_id}");
        }
        println!("token {token} was already used by {owner}; nothing submitted");
    }
}

/// Shared inputs for the two submission kinds.
///
/// Keeping the face inputs together makes the matrix and gang execution seams
/// explicit without letting either seam grow a long positional argument list.
struct SubmitContext<'a> {
    cli: &'a crate::Cli,
    args: &'a SubmitArgs,
    hosts_for: &'a dyn Fn(&str) -> Result<Vec<Host>, CliError>,
    config: &'a spacedeck::Config,
    inventory: &'a [Host],
    ledger: Option<Ledger>,
}

/// A resolver as the core's preparation seams take it: the sentence alone.
///
/// The core resolves host sets through `Result<Vec<Host>, String>` and wraps
/// the sentence in its own `PrepareError::Hosts`, which this face classifies
/// as `invalid_host_set` before anything runs; the code and host the resolver
/// carried are kept on every path that stays in this module.
#[cfg(test)]
fn core_resolver(
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
) -> impl Fn(&str) -> Result<Vec<Host>, String> + '_ {
    move |expression| hosts_for(expression).map_err(|error| error.message)
}

/// Supervises a launched gang until it settles, then runs its `sync_after`
/// if it did.
///
/// `--drain` used to return having done nothing but launch, while reporting
/// `"supervised": true` and — worse — suppressing the unsupervised warning,
/// because that warning is printed only when `--drain` was *not* passed. So the
/// one caller who had asked for supervision was the one caller never told there
/// was none.
async fn supervise_gang(
    context: &SubmitContext<'_>,
    manifest: &Manifest,
    selected_hosts: &[Host],
    authority: &TokenAuthority,
    run_id: &RunId,
    mut interrupt: Interrupt,
) -> Result<ExitCode, CliError> {
    let watch_args = WatchArgs {
        gang_id: manifest.manifest.name.clone(),
        run_id: Some(run_id.as_str().to_owned()),
        on: context
            .args
            .on
            .clone()
            .unwrap_or_else(|| manifest.manifest.on.clone()),
        interval: DEFAULT_GANG_WATCH_INTERVAL_SECS,
    };
    // The gang's records are already written, so a failure to supervise it
    // closes the stream rather than leaving through the error envelope.
    let supervised = async {
        let transport = crate::transport_for(context.cli)?;
        let client = JobClient::with_authority(&transport, authority.clone());
        watch::watch_selected(
            context.cli,
            &watch_args,
            &client,
            authority,
            context.inventory,
            selected_hosts,
            run_id,
            ReadBounds::of(context.config),
            &mut interrupt,
        )
        .await
    }
    .await;
    let end = match supervised {
        Ok(end) => end,
        // The ranks were launched, so the exit is 1, as for a watch whose
        // polling failed, and never the error's own: its 2 would say that
        // nothing was executed.
        Err(error) => {
            watch::close_failed_supervision(
                context.cli,
                &watch_args.gang_id,
                run_id.as_str(),
                &error,
            );
            watch::note_skipped_sync_after(&manifest.manifest.sync_after, "polling_failed");
            return Ok(ExitCode::PartialFailure);
        }
    };
    watch::gang_sync_after(
        context.cli,
        context.config,
        context.hosts_for,
        &manifest.manifest.sync_after,
        end,
    )
    .await;
    Ok(end.exit)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
