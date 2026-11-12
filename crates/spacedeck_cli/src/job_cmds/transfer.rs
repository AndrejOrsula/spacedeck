//! `spacedeck sync`, `copy` and `fetch`: profile transfers, sync hooks and watch streams.

use super::classify::{attach_class, classify_sync};
use super::{CopyArgs, FetchArgs, Placement, SyncArgs, expand_tilde};
use crate::error::CliError;
use spacedeck::Host;
use spacedeck::contract::{ErrorCode, ExitCode};

/// `spacedeck copy`: a push with no profile behind it.
///
/// # Errors
///
/// A malformed destination, an unresolvable host set, or a failure to start
/// `rsync`.
pub async fn copy(
    cli: &crate::Cli,
    args: &CopyArgs,
    config: &spacedeck::Config,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
) -> Result<(ExitCode, Placement), CliError> {
    let (on, paths) = args.target()?;
    // `target` guarantees both halves exist, so the split cannot fail; it is
    // written as a split rather than an index so that it stays true if the
    // argument shape ever changes.
    let (destination, sources) = paths
        .split_last()
        .ok_or_else(|| "copy needs at least one source and a destination".to_owned())?;
    let mut profile = spacedeck::sync::SyncProfile::copy(on, sources.to_vec(), destination);
    profile.exclude.clone_from(&args.exclude);
    profile.mkpath = args.mkpath;
    transfer_once(cli, "copy", &profile, on, args.plan, config, hosts_for).await
}

/// `spacedeck fetch`: a pull with no profile behind it.
///
/// # Errors
///
/// As [`copy`], plus a destination that several hosts would share.
pub async fn fetch(
    cli: &crate::Cli,
    args: &FetchArgs,
    config: &spacedeck::Config,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
) -> Result<(ExitCode, Placement), CliError> {
    let (on, remote, into) = args.target()?;
    let mut profile = spacedeck::sync::SyncProfile::fetch(on, remote, into);
    profile.exclude.clone_from(&args.exclude);
    transfer_once(cli, "fetch", &profile, on, args.plan, config, hosts_for).await
}

/// The half `copy` and `fetch` share: resolve, check, run.
///
/// A one-off goes through the same `run_profile` a named profile does, which is
/// what keeps `copy` from being a second transfer implementation with its own
/// bugs.
async fn transfer_once(
    cli: &crate::Cli,
    verb: &str,
    profile: &spacedeck::sync::SyncProfile,
    expression: &str,
    plan: bool,
    config: &spacedeck::Config,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
) -> Result<(ExitCode, Placement), CliError> {
    profile.validate(verb).map_err(|e| classify_sync(&e))?;
    let hosts = hosts_for(expression)?;
    if hosts.is_empty() {
        return Err(CliError::usage(format!("{expression} matched no hosts"))
            .with_code(ErrorCode::MatchedNothing));
    }
    // Before the transfer and before the plan alike: a plan of a fetch that
    // cannot be run is not a useful thing to print.
    profile
        .check_one_destination_per_host(hosts.len())
        .map_err(|e| classify_sync(&e))?;
    let placement = Placement::of(expression, &hosts);
    let code = run_profile(
        cli,
        verb,
        verb,
        profile,
        &hosts,
        plan,
        config.defaults.max_concurrent,
    )
    .await?;
    Ok((code, placement))
}

/// `spacedeck sync`.
///
/// # Errors
///
/// A missing or malformed profile, or a failure to start `rsync`.
pub async fn sync(
    cli: &crate::Cli,
    args: &SyncArgs,
    config: &spacedeck::Config,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
) -> Result<(ExitCode, Placement), CliError> {
    let (profile, profile_expression) =
        valid_profile(config, &args.profile).map_err(|e| classify_sync(&e))?;
    let expression = args.on.as_deref().unwrap_or(&profile_expression).to_owned();
    let hosts = selected_hosts(args, &profile_expression, hosts_for)?;
    let placement = Placement::of(&expression, &hosts);

    if args.watch {
        let code = watch_profile(cli, args, config, profile, &hosts).await?;
        return Ok((code, placement));
    }

    if args.preview {
        let code = preview_profile(
            cli,
            &args.profile,
            profile,
            &hosts,
            config.defaults.max_concurrent,
        )
        .await
        .map_err(|e| classify_sync(&e))?;
        return Ok((code, placement));
    }

    let code = run_profile(
        cli,
        "sync",
        &args.profile,
        profile,
        &hosts,
        args.plan,
        config.defaults.max_concurrent,
    )
    .await?;
    Ok((code, placement))
}

/// The named profile, validated, with the host set it names.
fn valid_profile<'c>(
    config: &'c spacedeck::Config,
    name: &str,
) -> Result<(&'c spacedeck::sync::SyncProfile, String), spacedeck::sync::SyncError> {
    let profile = spacedeck::sync::lookup(&config.sync, name)?;
    profile.validate(name)?;
    let expression = profile.host_set(name)?;
    Ok((profile, expression))
}

/// The profile's hosts, narrowed by `--on`; refuses an empty selection.
fn selected_hosts(
    args: &SyncArgs,
    profile_expression: &str,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
) -> Result<Vec<Host>, CliError> {
    let profile_hosts = hosts_for(profile_expression)?;
    let hosts = match &args.on {
        Some(on) => {
            let requested_hosts = hosts_for(on)?;
            profile_hosts
                .into_iter()
                .filter(|host| {
                    requested_hosts
                        .iter()
                        .any(|selected| selected.name == host.name)
                })
                .collect::<Vec<_>>()
        }
        None => profile_hosts,
    };
    if hosts.is_empty() {
        return Err(CliError::usage(match &args.on {
            Some(on) => format!(
                "{on} matched no hosts in sync profile {:?} ({profile_expression})",
                args.profile
            ),
            None => format!("{profile_expression} matched no hosts"),
        })
        .with_code(ErrorCode::MatchedNothing));
    }
    Ok(hosts)
}

/// `sync --watch`: re-runs the profile on every change until Ctrl-C.
async fn watch_profile(
    cli: &crate::Cli,
    args: &SyncArgs,
    config: &spacedeck::Config,
    profile: &spacedeck::sync::SyncProfile,
    hosts: &[Host],
) -> Result<ExitCode, CliError> {
    use spacedeck::sync::{self, Direction};

    if profile.direction != Direction::Push {
        // A pull watch would mean watching a remote filesystem, which needs
        // something running there — and nothing runs on a target.
        return Err(CliError::usage(
            "--watch works on push profiles only: watching a remote tree would need an agent on it",
        ));
    }
    // `--plan` is a one-shot dry run. Starting the watcher first would
    // turn a read-only request into an unbounded transfer loop and would
    // ignore the caller's explicit plan flag on every callback.
    if args.plan {
        let code = run_profile(
            cli,
            "sync",
            &args.profile,
            profile,
            hosts,
            true,
            config.defaults.max_concurrent,
        )
        .await?;
        return Ok(code);
    }
    let paths: Vec<std::path::PathBuf> = profile
        .sources
        .iter()
        .map(|s| std::path::PathBuf::from(expand_tilde(s)))
        .collect();
    if !cli.json {
        eprintln!(
            "watching {} path(s) for {} host(s); Ctrl-C to stop",
            paths.len(),
            hosts.len()
        );
    }
    // Ctrl-C is how a watch ends, so it is an outcome rather than a
    // death: without this the default disposition killed the process, no
    // closing `summary` was written, and the exit code was the shell's 130
    // rather than the 4 that the CLI spec's table calls "cancelled by user/signal".
    let cancellation = sync::SyncCancellation::new();
    let callback_cancellation = cancellation.clone();
    let callback_hosts = hosts.to_vec();
    let mut watch = Box::pin(sync::watch_with_cancel(&paths, &cancellation, move || {
        let callback_cancellation = callback_cancellation.clone();
        let callback_hosts = callback_hosts.clone();
        async move {
            let code = run_profile_with_cancel(
                cli,
                "sync",
                &args.profile,
                profile,
                &callback_hosts,
                false,
                config.defaults.max_concurrent,
                &callback_cancellation,
            )
            .await?;
            if code == ExitCode::Success {
                Ok(())
            } else {
                Err(sync::SyncError::CallbackFailed {
                    message: format!(
                        "sync callback returned {} ({})",
                        code.name(),
                        i32::from(code)
                    ),
                })
            }
        }
    }));
    let (interrupted, result) = tokio::select! {
        result = &mut watch => (false, result),
        signal = tokio::signal::ctrl_c() => {
            let signal_error = signal.err().map(|error| sync::SyncError::NotRunnable {
                message: format!("could not listen for Ctrl-C: {error}"),
            });
            cancellation.cancel();
            let result = watch.await;
            (true, signal_error.map_or(result, Err))
        }
    };
    Ok(close_watch(cli, hosts.len(), interrupted, result))
}

/// Closes a finished watch's stream and gives its exit code.
fn close_watch(
    cli: &crate::Cli,
    hosts: usize,
    interrupted: bool,
    result: Result<(), spacedeck::sync::SyncError>,
) -> ExitCode {
    use spacedeck::sync::SyncError;

    match (interrupted, result) {
        (false, Ok(())) => ExitCode::Success,
        (true, Ok(())) => {
            close_sync_stream(cli, hosts, "cancelled", false, false);
            ExitCode::Cancelled
        }
        (
            true,
            Err(SyncError::Cancelled {
                remote_state_unknown,
            }),
        ) => {
            close_sync_stream(cli, hosts, "cancelled", false, remote_state_unknown);
            ExitCode::Cancelled
        }
        // The watch has been running: whatever ended it, work may have moved
        // bytes already, so this is never exit 2 — and the stream its
        // callbacks wrote closes with a `summary`.
        (_, Err(error)) => {
            let error = CliError::total_failure(error.to_string());
            watch_failed(cli, hosts, &error)
        }
    }
}

/// `sync --preview`: what the profile would delete on each host.
///
/// The dry run contacts the hosts and changes nothing. A host whose list is
/// not exact fails, so a short list is never mistaken for a complete one.
async fn preview_profile(
    cli: &crate::Cli,
    name: &str,
    profile: &spacedeck::sync::SyncProfile,
    hosts: &[Host],
    max_concurrent: usize,
) -> Result<ExitCode, spacedeck::sync::SyncError> {
    let mut transfers = Vec::with_capacity(hosts.len());
    for host in hosts {
        transfers.push(profile.preview_for_host(name, host)?);
    }
    let cancellation = spacedeck::sync::SyncCancellation::new();
    // No verify command: a dry run leaves nothing new to verify.
    let outcomes =
        spacedeck::sync::execute_all_with_cancel(&transfers, &[], max_concurrent, &cancellation)
            .await?;
    let previews: Vec<_> = outcomes
        .iter()
        .map(spacedeck::sync::TransferOutcome::deletion_preview)
        .collect();
    let failed = previews.iter().filter(|preview| !preview.exact).count();

    if cli.json {
        println!(
            "{}",
            preview_body(name, &profile.direction.to_string(), &outcomes, &previews)
        );
    } else {
        for (outcome, preview) in outcomes.iter().zip(&previews) {
            for line in preview_lines(outcome, preview) {
                println!("{line}");
            }
        }
        println!("  --preview changed nothing; these are the paths the same sync would delete now");
    }
    Ok(fan_out_code(failed, outcomes.len()))
}

/// The exit code of a fan-out in which `failed` of `total` hosts failed.
fn fan_out_code(failed: usize, total: usize) -> ExitCode {
    if failed == 0 {
        ExitCode::Success
    } else if failed == total {
        ExitCode::TotalFailure
    } else {
        ExitCode::PartialFailure
    }
}

/// The `--json` body of a preview. `summary.deletions` counts exact lists
/// only: a list that may be short is not part of a total anyone should act on.
fn preview_body(
    name: &str,
    direction: &str,
    outcomes: &[spacedeck::sync::TransferOutcome],
    previews: &[spacedeck::sync::DeletionPreview],
) -> serde_json::Value {
    let failed = previews.iter().filter(|preview| !preview.exact).count();
    let deletions: usize = previews
        .iter()
        .filter(|preview| preview.exact)
        .map(|preview| preview.deletions.len())
        .sum();
    serde_json::json!({
        "schema": spacedeck::contract::SCHEMA,
        "ok": failed == 0,
        "command": "sync",
        "preview": true,
        "profile": name,
        "direction": direction,
        "results": outcomes.iter().zip(previews).map(|(o, preview)| serde_json::json!({
            "host": o.host,
            "exit": o.exit,
            "exact": preview.exact,
            "deletions": preview.deletions,
            "stderr": o.stderr.trim(),
            "truncated": o.output_truncated(),
        })).collect::<Vec<_>>(),
        "summary": {
            "total": outcomes.len(),
            "ok": outcomes.len() - failed,
            "failed": failed,
            "deletions": deletions,
        },
    })
}

/// One host's lines of a human preview: its paths under a count when the
/// list is exact, and otherwise one line saying why there is no list.
fn preview_lines(
    outcome: &spacedeck::sync::TransferOutcome,
    preview: &spacedeck::sync::DeletionPreview,
) -> Vec<String> {
    if preview.exact {
        let mut lines = vec![format!(
            "{}: would delete {} path(s)",
            outcome.host,
            preview.deletions.len()
        )];
        lines.extend(preview.deletions.iter().map(|path| format!("  {path}")));
        return lines;
    }
    if outcome.unreachable() {
        return vec![format!(
            "{}: {}",
            outcome.host,
            outcome.unreachable_reason()
        )];
    }
    vec![format!(
        "{}: no exact deletion list, so nothing here says what would be deleted: {}",
        outcome.host,
        inexact_reason(outcome)
    )]
}

/// Why a reachable host's preview is not exact.
fn inexact_reason(outcome: &spacedeck::sync::TransferOutcome) -> String {
    if outcome.exit != 0 {
        format!("rsync exited {} {}", outcome.exit, outcome.stderr.trim())
    } else if outcome.output_truncated() {
        "its output was truncated".to_owned()
    } else {
        "rsync's deleted-file count does not match the list".to_owned()
    }
}

/// Closes a sync watch's NDJSON stream after its watcher and callback have
/// both stopped. The caller awaits the watch future before reaching here, so
/// no transfer can write after the terminal summary.
fn close_sync_stream(
    cli: &crate::Cli,
    total: usize,
    outcome: &str,
    ok: bool,
    remote_state_unknown: bool,
) {
    close_sync_stream_with(cli, total, outcome, ok, remote_state_unknown, None);
}

/// [`close_sync_stream`], with the error that ended the watch when one did.
fn close_sync_stream_with(
    cli: &crate::Cli,
    total: usize,
    outcome: &str,
    ok: bool,
    remote_state_unknown: bool,
    error: Option<&CliError>,
) {
    if !cli.json {
        return;
    }
    let mut body = serde_json::json!({
        "schema": spacedeck::contract::SCHEMA,
        "type": "summary",
        "ok": ok,
        "outcome": outcome,
        "remote_state_unknown": remote_state_unknown,
        "summary": {
            "total": total,
            "cancelled": if outcome == "cancelled" { total } else { 0 },
        },
    });
    if let Some(error) = error {
        if let Some(map) = body.as_object_mut() {
            map.insert("error".to_owned(), serde_json::json!(error.message));
        }
        attach_class(&mut body, error);
    }
    println!("{body}");
}

/// Ends a `sync --watch` that its watcher or a callback failed.
///
/// The callbacks have been writing to the NDJSON stream, so the failure closes
/// it with a `summary` line and the exit code says what the class says;
/// returning the error to `dispatch` would print a second, non-stream
/// envelope and leave the stream open.
fn watch_failed(cli: &crate::Cli, total: usize, error: &CliError) -> ExitCode {
    close_sync_stream_with(cli, total, "error", false, false, Some(error));
    if !cli.json {
        eprintln!("spacedeck: {}", error.message);
    }
    error.exit
}

/// Runs a manifest's `sync_before` or `sync_after` profiles.
///
/// These keys were parsed, defaulted and read by nothing. A manifest saying
/// `sync_before = ["push-code"]` was accepted without complaint and pushed no
/// code, so the sweep ran against whatever source happened to be on each host —
/// which is the worst shape a failure can take here, because every job succeeds
/// and every result is from the wrong revision.
///
/// A failing `sync_before` **stops the submit**. Placing work that was supposed
/// to run against freshly-pushed code, against code that was not pushed, is the
/// exact outcome the key exists to prevent. A failing `sync_after` is reported
/// and does not fail the run: the jobs have already finished, and their results
/// are on the fleet whether or not they were collected.
pub(super) async fn run_sync_hooks(
    cli: &crate::Cli,
    config: &spacedeck::Config,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
    names: &[String],
    when: &str,
    fatal: bool,
) -> Result<(), CliError> {
    let hook_error = |error: spacedeck::sync::SyncError| {
        let mut classified = classify_sync(&error);
        classified.message = format!("{when}: {error}");
        classified
    };
    for name in names {
        let profile = spacedeck::sync::lookup(&config.sync, name).map_err(hook_error)?;
        profile.validate(name).map_err(hook_error)?;
        let expression = profile.host_set(name).map_err(hook_error)?;
        let hosts = hosts_for(&expression)?;
        if hosts.is_empty() {
            let message = format!("{when}: profile {name:?} matched no hosts ({expression})");
            if fatal {
                return Err(CliError::usage(message).with_code(ErrorCode::MatchedNothing));
            }
            eprintln!("spacedeck: {message}");
            continue;
        }
        if !cli.json {
            eprintln!("{when}: sync {name} on {} host(s)", hosts.len());
        }
        let code = run_profile(
            cli,
            "sync",
            name,
            profile,
            &hosts,
            false,
            config.defaults.max_concurrent,
        )
        .await?;
        if code != ExitCode::Success {
            let message = format!("{when}: profile {name:?} did not complete");
            if fatal {
                // The transfers ran and some or all of them failed, which is
                // the exit `run_profile` already chose; it is never 2.
                return Err(CliError::total_failure(message).with_exit(code));
            }
            eprintln!("spacedeck: {message}");
        }
    }
    Ok(())
}

async fn run_profile(
    cli: &crate::Cli,
    // The verb that is running, which is `sync` for a profile and `copy` or
    // `fetch` for a one-off. A `--json` consumer reads it as `command`, and
    // reporting every transfer as a `sync` would make the one-offs invisible in
    // exactly the output written for a machine.
    verb: &str,
    name: &str,
    profile: &spacedeck::sync::SyncProfile,
    hosts: &[Host],
    plan_only: bool,
    max_concurrent: usize,
) -> Result<ExitCode, CliError> {
    let cancellation = spacedeck::sync::SyncCancellation::new();
    run_profile_with_cancel(
        cli,
        verb,
        name,
        profile,
        hosts,
        plan_only,
        max_concurrent,
        &cancellation,
    )
    .await
    .map_err(|e| classify_sync(&e))
}

/// Prints what `--plan` would transfer, and names a local source that is not
/// there.
fn print_transfer_plan(
    cli: &crate::Cli,
    verb: &str,
    name: &str,
    profile: &spacedeck::sync::SyncProfile,
    transfers: &[spacedeck::sync::Transfer],
) {
    // A push reads its sources from this machine, so the plan can check them
    // without contacting anyone. It used to exit 0 over a mistyped source and
    // leave the failure to the real run.
    let missing_sources = missing_sources(profile);

    if cli.json {
        let transfers = transfers
            .iter()
            .map(|transfer| {
                let (argv, argv_redacted) = safe_transfer_argv(profile, transfer, true);
                let mut body = serde_json::json!({
                    "host": transfer.host,
                    "argv": argv,
                    "destination": transfer.destination,
                    "mkpath": transfer.mkpath,
                });
                if argv_redacted {
                    body["argv_redacted"] = serde_json::json!(true);
                }
                body
            })
            .collect::<Vec<_>>();
        let mut body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": true,
            "command": verb,
            "plan": true,
            "profile": name,
            "direction": profile.direction.to_string(),
            "mkpath": profile.mkpath,
            "transfers": transfers,
        });
        // Additive, and present only when there is something to say.
        if !missing_sources.is_empty() {
            body["missing_sources"] = serde_json::json!(missing_sources);
        }
        println!("{body}");
        return;
    }
    println!("{}", profile.plan_summary(name, transfers));
    println!(
        "  --plan ran nothing; these are rsync --dry-run invocations, and the real \
         transfer is the same line without --dry-run"
    );
    for source in &missing_sources {
        eprintln!("warning: local source {source} does not exist; the transfer would fail");
    }
}

fn missing_sources(profile: &spacedeck::sync::SyncProfile) -> Vec<&str> {
    if profile.direction != spacedeck::sync::Direction::Push {
        return Vec::new();
    }
    profile
        .sources
        .iter()
        .map(String::as_str)
        .filter(|source| !std::path::Path::new(&expand_tilde(source)).exists())
        .collect()
}

/// Keeps the historical `argv` field useful without exposing profile escape
/// hatches or the generated remote-parent wrapper in a public plan.
fn safe_transfer_argv(
    profile: &spacedeck::sync::SyncProfile,
    transfer: &spacedeck::sync::Transfer,
    dry_run: bool,
) -> (Vec<String>, bool) {
    let mut argv = transfer.argv.clone();
    let path_count = match profile.direction {
        spacedeck::sync::Direction::Push => profile.sources.len().checked_add(1),
        spacedeck::sync::Direction::Pull => Some(2),
    };
    let Some(path_count) = path_count else {
        return (vec!["<redacted-transfer-argv>".to_owned()], true);
    };
    let Some(suffix_count) = path_count.checked_add(1) else {
        return (vec!["<redacted-transfer-argv>".to_owned()], true);
    };
    let Some(separator) = argv
        .len()
        .checked_sub(suffix_count)
        .filter(|index| argv.get(*index).is_some_and(|argument| argument == "--"))
    else {
        // A malformed transfer must never fall back to its opaque argv: the
        // caller may have put a secret in an option or a path-like argument.
        return (vec!["<redacted-transfer-argv>".to_owned()], true);
    };
    let mut option_end = separator;
    let mut redacted = false;

    // The wrapper is generated by core after profile options. Replace the
    // whole token, including its shell payload, so a path or private value
    // cannot escape through the plan's compatibility `argv` field.
    let wrapper_expected =
        profile.mkpath && profile.direction == spacedeck::sync::Direction::Push && !dry_run;
    if wrapper_expected {
        if option_end > 0
            && argv
                .get(option_end.saturating_sub(1))
                .is_some_and(|argument| argument.starts_with("--rsync-path="))
        {
            "<redacted-rsync-path>".clone_into(&mut argv[option_end - 1]);
            option_end -= 1;
            redacted = true;
        } else {
            return (vec!["<redacted-transfer-argv>".to_owned()], true);
        }
    }

    // `rsync_args` are appended as an opaque escape hatch immediately before
    // the final path separator. Preserve their count for review while hiding
    // every configured token, including split option values.
    let private_count = profile.rsync_args.len();
    if private_count > 0 {
        let Some(private_start) = option_end.checked_sub(private_count) else {
            return (vec!["<redacted-transfer-argv>".to_owned()], true);
        };
        if argv[private_start..option_end] != profile.rsync_args {
            return (vec!["<redacted-transfer-argv>".to_owned()], true);
        }
        for argument in &mut argv[private_start..option_end] {
            "<redacted-rsync-arg>".clone_into(argument);
        }
        redacted = true;
    }
    (argv, redacted)
}

/// Runs a profile while sharing the watch cancellation token with every
/// process in the callback. Errors stay typed until the CLI boundary so a
/// callback cannot turn a failed transfer into a healthy watch.
#[allow(clippy::too_many_arguments)]
async fn run_profile_with_cancel(
    cli: &crate::Cli,
    verb: &str,
    name: &str,
    profile: &spacedeck::sync::SyncProfile,
    hosts: &[Host],
    plan_only: bool,
    max_concurrent: usize,
    cancellation: &spacedeck::sync::SyncCancellation,
) -> Result<ExitCode, spacedeck::sync::SyncError> {
    let mut transfers = Vec::with_capacity(hosts.len());
    for host in hosts {
        transfers.push(profile.transfer_for_host(name, host, plan_only)?);
    }

    if plan_only {
        print_transfer_plan(cli, verb, name, profile, &transfers);
        return Ok(ExitCode::Success);
    }

    let outcomes = spacedeck::sync::execute_all_with_cancel(
        &transfers,
        &profile.verify,
        max_concurrent,
        cancellation,
    )
    .await?;

    // A source that is not there is separated from a transfer that went wrong.
    // It is only a fault when it is *every* host, which is what a mistyped
    // path in the profile looks like and what a fleet that has simply not run
    // the workload yet does not.
    let absent = outcomes.iter().filter(|o| o.source_absent()).count();
    let all_absent = spacedeck::sync::every_source_absent(&outcomes);
    let failed = outcomes
        .iter()
        .filter(|o| o.fails_fan_out(all_absent))
        .count();
    if cli.json {
        println!(
            "{}",
            serde_json::json!({
                "schema": spacedeck::contract::SCHEMA,
                "ok": failed == 0,
                "command": verb,
                "profile": name,
                "output_truncated": outcomes
                    .iter()
                    .any(spacedeck::sync::TransferOutcome::output_truncated),
                "results": outcomes.iter().map(|o| serde_json::json!({
                    "host": o.host,
                    "exit": o.exit,
                    "files": o.files_transferred(),
                    "verify_exit": o.verify_exit,
                    "stderr": o.stderr.trim(),
                    "truncated": o.output_truncated(),
                })).collect::<Vec<_>>(),
                "summary": {
                    "total": outcomes.len(),
                    "ok": outcomes.len() - failed,
                    "failed": failed,
                    "source_absent": absent,
                },
            })
        );
    } else {
        report_transfers(&outcomes, all_absent);
    }

    Ok(if failed == 0 {
        ExitCode::Success
    } else if failed == outcomes.len() {
        ExitCode::TotalFailure
    } else {
        ExitCode::PartialFailure
    })
}

/// Prints one line per transfer, human-facing.
///
/// `all_absent` decides how a missing source reads: on one host among several
/// it is an idle machine, and on every host it is a profile pointing at a path
/// that does not exist anywhere — so the second case keeps rsync's own words
/// rather than being softened into "nothing there yet".
fn report_transfers(outcomes: &[spacedeck::sync::TransferOutcome], all_absent: bool) {
    // Parsed at most once, and only if some host's failure turns out to be a
    // name rather than a machine. A fan-out where every host is off would
    // otherwise re-read and re-parse `~/.ssh/config` once per host to print a
    // hint that depends on none of them.
    let mut ssh_config: Option<(std::path::PathBuf, spacedeck::ssh::SshConfigFile)> = None;
    for outcome in outcomes {
        let truncated = if outcome.output_truncated() {
            " [output truncated]"
        } else {
            ""
        };
        if outcome.ok() {
            let files = outcome
                .files_transferred()
                .map_or_else(|| "?".to_owned(), |n| n.to_string());
            println!("{}: {files} file(s){truncated}", outcome.host);
        } else if outcome.source_absent() && !all_absent {
            println!("{}: nothing there yet{truncated}", outcome.host);
        } else if outcome.unreachable() {
            // One line, like every other verb gives for a machine that is off.
            println!(
                "{}: {}{truncated}",
                outcome.host,
                outcome.unreachable_reason()
            );
            // Except when the failure was a name, not a machine. Then the fact
            // worth printing is that spacedeck's own host table has an answer
            // and rsync's does not, which is otherwise invisible: `run` reaches
            // the host, `sync` does not, and ssh's message blames the name.
            if let Some(alias) = outcome.alias_unresolved()
                && let Some(path) = spacedeck::ssh::user_config_path()
            {
                let (path, ssh) = ssh_config.get_or_insert_with(|| {
                    let parsed = spacedeck::ssh::SshConfigFile::load(&path);
                    (path, parsed)
                });
                if let Some(hint) = spacedeck::sync::alias_resolution_hint(alias, ssh, path) {
                    println!("{}: {hint}", outcome.host);
                }
            }
        } else {
            println!(
                "{}: rsync exited {} {}{}",
                outcome.host,
                outcome.exit,
                outcome.stderr.trim(),
                truncated
            );
        }
    }
    if all_absent {
        println!(
            "every host is missing the source, which is what a wrong path in the \
             profile looks like rather than an idle fleet"
        );
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
