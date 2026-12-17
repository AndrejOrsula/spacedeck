//! `spacedeck sync`, `copy` and `fetch`: profile transfers, sync hooks and watch streams.

use super::classify::classify_sync;
use super::{CopyArgs, FetchArgs, Placement, SyncArgs, classify};
use crate::error::CliError;
use crate::stdio;
use spacedeck::contract::{ErrorCode, ExitCode};
use spacedeck::ssh::SshConfigFile;
use spacedeck::sync::{
    DeletionPreview, Direction, SyncCancellation, SyncError, SyncProfile, Transfer, TransferOutcome,
};
use spacedeck::{Host, contract, ssh, sync};
use std::path::{Path, PathBuf};
use tokio::signal;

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
    let mut profile = SyncProfile::copy(on, sources.to_vec(), destination);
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
    let mut profile = SyncProfile::fetch(on, remote, into);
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
    profile: &SyncProfile,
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
) -> Result<(&'c SyncProfile, String), SyncError> {
    let profile = sync::lookup(&config.sync, name)?;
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
    profile: &SyncProfile,
    hosts: &[Host],
) -> Result<ExitCode, CliError> {
    use spacedeck::sync;
    use spacedeck::sync::Direction;

    if profile.direction != Direction::Push {
        // A pull watch would mean watching a remote filesystem, which needs
        // something running there — and nothing runs on a target.
        return Err(CliError::usage(
            "--watch works on push profiles only: watching a remote tree would need an agent on it"
                .to_owned(),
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
    let paths: Vec<PathBuf> = profile
        .sources
        .iter()
        .map(|s| PathBuf::from(super::expand_tilde(s)))
        .collect();
    if !cli.json {
        errln!(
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
            if code != ExitCode::Success {
                return Err(sync::SyncError::CallbackFailed {
                    message: format!(
                        "sync callback returned {} ({})",
                        code.name(),
                        i32::from(code)
                    ),
                });
            }
            if stdio::stdout_stopped() {
                callback_cancellation.cancel();
            }
            Ok(())
        }
    }));
    let (interrupted, result) = tokio::select! {
        result = &mut watch => (false, result),
        signal = signal::ctrl_c() => {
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
    result: Result<(), SyncError>,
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
    profile: &SyncProfile,
    hosts: &[Host],
    max_concurrent: usize,
) -> Result<ExitCode, SyncError> {
    let mut transfers = Vec::with_capacity(hosts.len());
    for host in hosts {
        transfers.push(profile.preview_for_host(name, host)?);
    }
    let cancellation = SyncCancellation::new();
    // No verify command: a dry run leaves nothing new to verify.
    let outcomes =
        sync::execute_all_with_cancel(&transfers, &[], max_concurrent, &cancellation).await?;
    let previews: Vec<_> = outcomes
        .iter()
        .map(TransferOutcome::deletion_preview)
        .collect();
    let failed = previews.iter().filter(|preview| !preview.exact).count();

    if cli.json {
        outln!(
            "{}",
            preview_body(name, &profile.direction.to_string(), &outcomes, &previews)
        );
    } else {
        for (outcome, preview) in outcomes.iter().zip(&previews) {
            for line in preview_lines(outcome, preview) {
                outln!("{line}");
            }
        }
        outln!("  --preview changed nothing; these are the paths the same sync would delete now");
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
    outcomes: &[TransferOutcome],
    previews: &[DeletionPreview],
) -> serde_json::Value {
    let failed = previews.iter().filter(|preview| !preview.exact).count();
    let deletions: usize = previews
        .iter()
        .filter(|preview| preview.exact)
        .map(|preview| preview.deletions.len())
        .sum();
    serde_json::json!({
        "schema": contract::SCHEMA,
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
fn preview_lines(outcome: &TransferOutcome, preview: &DeletionPreview) -> Vec<String> {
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
fn inexact_reason(outcome: &TransferOutcome) -> String {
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
        "schema": contract::SCHEMA,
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
        classify::attach_class(&mut body, error);
    }
    outln!("{body}");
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
        errln!("spacedeck: {}", error.message);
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
    for name in names {
        run_sync_hook(cli, config, hosts_for, name, when, fatal).await?;
    }
    Ok(())
}

/// Runs one `sync_before` or `sync_after` profile; see [`run_sync_hooks`].
async fn run_sync_hook(
    cli: &crate::Cli,
    config: &spacedeck::Config,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
    name: &str,
    when: &str,
    fatal: bool,
) -> Result<(), CliError> {
    let (profile, expression, hosts) = hook_profile(config, hosts_for, name, when)?;
    if hosts.is_empty() {
        let message = format!("{when}: profile {name:?} matched no hosts ({expression})");
        if fatal {
            return Err(CliError::usage(message).with_code(ErrorCode::MatchedNothing));
        }
        errln!("spacedeck: {message}");
        return Ok(());
    }
    if !cli.json {
        errln!("{when}: sync {name} on {} host(s)", hosts.len());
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
        errln!("spacedeck: {message}");
    }
    Ok(())
}

/// A hook's profile, validated, with its host-set expression and the hosts it
/// matches.
fn hook_profile<'a>(
    config: &'a spacedeck::Config,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
    name: &str,
    when: &str,
) -> Result<(&'a SyncProfile, String, Vec<Host>), CliError> {
    let hook_error = |error: SyncError| {
        let mut classified = classify_sync(&error);
        classified.message = format!("{when}: {error}");
        classified
    };
    let profile = sync::lookup(&config.sync, name).map_err(hook_error)?;
    profile.validate(name).map_err(hook_error)?;
    let expression = profile.host_set(name).map_err(hook_error)?;
    let hosts = hosts_for(&expression)?;
    Ok((profile, expression, hosts))
}

async fn run_profile(
    cli: &crate::Cli,
    // The verb that is running, which is `sync` for a profile and `copy` or
    // `fetch` for a one-off. A `--json` consumer reads it as `command`, and
    // reporting every transfer as a `sync` would make the one-offs invisible in
    // exactly the output written for a machine.
    verb: &str,
    name: &str,
    profile: &SyncProfile,
    hosts: &[Host],
    plan_only: bool,
    max_concurrent: usize,
) -> Result<ExitCode, CliError> {
    let cancellation = SyncCancellation::new();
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
    profile: &SyncProfile,
    transfers: &[Transfer],
) {
    // A push reads its sources from this machine, so the plan can check them
    // without contacting anyone. It used to exit 0 over a mistyped source and
    // leave the failure to the real run.
    let missing_sources = missing_sources(profile);

    if cli.json {
        let transfers: Vec<_> = transfers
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
            .collect();
        let mut body = serde_json::json!({
            "schema": contract::SCHEMA,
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
        outln!("{body}");
        return;
    }
    outln!("{}", profile.plan_summary(name, transfers));
    outln!(
        "  --plan ran nothing; these are rsync --dry-run invocations, and the real \
         transfer is the same line without --dry-run"
    );
    for source in &missing_sources {
        errln!("warning: local source {source} does not exist; the transfer would fail");
    }
}

fn missing_sources(profile: &SyncProfile) -> Vec<&str> {
    if profile.direction != Direction::Push {
        return Vec::new();
    }
    profile
        .sources
        .iter()
        .map(String::as_str)
        .filter(|source| !Path::new(&super::expand_tilde(source)).exists())
        .collect()
}

/// Keeps the historical `argv` field useful without exposing profile escape
/// hatches or the generated remote-parent wrapper in a public plan.
fn safe_transfer_argv(
    profile: &SyncProfile,
    transfer: &Transfer,
    dry_run: bool,
) -> (Vec<String>, bool) {
    let mut argv = transfer.argv.clone();
    let Some(separator) = path_separator(profile, &argv) else {
        // A malformed transfer must never fall back to its opaque argv: the
        // caller may have put a secret in an option or a path-like argument.
        return (vec!["<redacted-transfer-argv>".to_owned()], true);
    };
    let mut option_end = separator;
    let mut redacted = false;

    // The wrapper is generated by core after profile options. Replace the
    // whole token, including its shell payload, so a path or private value
    // cannot escape through the plan's compatibility `argv` field.
    let wrapper_expected = profile.mkpath && profile.direction == Direction::Push && !dry_run;
    if wrapper_expected {
        let Some(end) = redact_rsync_path(&mut argv, option_end) else {
            return (vec!["<redacted-transfer-argv>".to_owned()], true);
        };
        option_end = end;
        redacted = true;
    }

    // `rsync_args` are appended as an opaque escape hatch immediately before
    // the final path separator. Preserve their count for review while hiding
    // every configured token, including split option values.
    let private_count = profile.rsync_args.len();
    if private_count > 0 {
        if !redact_rsync_args(&mut argv, &profile.rsync_args, option_end) {
            return (vec!["<redacted-transfer-argv>".to_owned()], true);
        }
        redacted = true;
    }
    (argv, redacted)
}

/// The index of the `--` that separates a transfer's options from its paths,
/// when the argv has the shape the profile's direction implies.
fn path_separator(profile: &SyncProfile, argv: &[String]) -> Option<usize> {
    let path_count = match profile.direction {
        Direction::Push => profile.sources.len().checked_add(1),
        Direction::Pull => Some(2),
    }?;
    let suffix_count = path_count.checked_add(1)?;
    argv.len()
        .checked_sub(suffix_count)
        .filter(|index| argv.get(*index).is_some_and(|argument| argument == "--"))
}

/// Replaces the `--rsync-path=` wrapper just before `option_end`, answering the
/// new end of the options, or `None` when the wrapper is not there.
fn redact_rsync_path(argv: &mut [String], option_end: usize) -> Option<usize> {
    if option_end > 0
        && argv
            .get(option_end.saturating_sub(1))
            .is_some_and(|argument| argument.starts_with("--rsync-path="))
    {
        "<redacted-rsync-path>".clone_into(&mut argv[option_end - 1]);
        Some(option_end - 1)
    } else {
        None
    }
}

/// Hides the profile's `rsync_args`, which end at `option_end`; `false` when
/// they are not where they should be.
fn redact_rsync_args(argv: &mut [String], rsync_args: &[String], option_end: usize) -> bool {
    let Some(private_start) = option_end.checked_sub(rsync_args.len()) else {
        return false;
    };
    if argv[private_start..option_end] != *rsync_args {
        return false;
    }
    for argument in &mut argv[private_start..option_end] {
        "<redacted-rsync-arg>".clone_into(argument);
    }
    true
}

/// Runs a profile while sharing the watch cancellation token with every
/// process in the callback. Errors stay typed until the CLI boundary so a
/// callback cannot turn a failed transfer into a healthy watch.
#[allow(clippy::too_many_arguments)]
async fn run_profile_with_cancel(
    cli: &crate::Cli,
    verb: &str,
    name: &str,
    profile: &SyncProfile,
    hosts: &[Host],
    plan_only: bool,
    max_concurrent: usize,
    cancellation: &SyncCancellation,
) -> Result<ExitCode, SyncError> {
    let mut transfers = Vec::with_capacity(hosts.len());
    for host in hosts {
        transfers.push(profile.transfer_for_host(name, host, plan_only)?);
    }

    if plan_only {
        print_transfer_plan(cli, verb, name, profile, &transfers);
        return Ok(ExitCode::Success);
    }

    let outcomes =
        sync::execute_all_with_cancel(&transfers, &profile.verify, max_concurrent, cancellation)
            .await?;

    // A source that is not there is separated from a transfer that went wrong.
    // It is only a fault when it is *every* host, which is what a mistyped
    // path in the profile looks like and what a fleet that has not run
    // the workload yet does not.
    let absent = outcomes.iter().filter(|o| o.source_absent()).count();
    let all_absent = sync::every_source_absent(&outcomes);
    let failed = outcomes
        .iter()
        .filter(|o| o.fails_fan_out(all_absent))
        .count();
    if cli.json {
        outln!(
            "{}",
            serde_json::json!({
                "schema": contract::SCHEMA,
                "ok": failed == 0,
                "command": verb,
                "profile": name,
                "output_truncated": outcomes
                    .iter()
                    .any(TransferOutcome::output_truncated),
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
fn report_transfers(outcomes: &[TransferOutcome], all_absent: bool) {
    // Parsed at most once, and only if some host's failure turns out to be a
    // name rather than a machine. A fan-out where every host is off would
    // otherwise re-read and re-parse `~/.ssh/config` once per host to print a
    // hint that depends on none of them.
    let mut ssh_config: Option<(PathBuf, SshConfigFile)> = None;
    for outcome in outcomes {
        for line in transfer_lines(outcome, all_absent, &mut ssh_config) {
            outln!("{line}");
        }
    }
    if all_absent {
        outln!(
            "every host is missing the source, which is what a wrong path in the \
             profile looks like rather than an idle fleet"
        );
    }
}

/// One transfer's human lines: what it moved, or why it moved nothing.
fn transfer_lines(
    outcome: &TransferOutcome,
    all_absent: bool,
    ssh_config: &mut Option<(PathBuf, SshConfigFile)>,
) -> Vec<String> {
    let truncated = if outcome.output_truncated() {
        " [output truncated]"
    } else {
        ""
    };
    if outcome.ok() {
        let files = outcome
            .files_transferred()
            .map_or_else(|| "?".to_owned(), |n| n.to_string());
        vec![format!("{}: {files} file(s){truncated}", outcome.host)]
    } else if outcome.source_absent() && !all_absent {
        vec![format!("{}: nothing there yet{truncated}", outcome.host)]
    } else if outcome.unreachable() {
        // One line, like every other verb gives for a machine that is off.
        let mut lines = vec![format!(
            "{}: {}{truncated}",
            outcome.host,
            outcome.unreachable_reason()
        )];
        lines.extend(alias_hint(outcome, ssh_config));
        lines
    } else {
        vec![format!(
            "{}: rsync exited {} {}{}",
            outcome.host,
            outcome.exit,
            outcome.stderr.trim(),
            truncated
        )]
    }
}

/// The hint for an unreachable transfer whose failure was a name, not a
/// machine, when spacedeck's own host table can answer it.
fn alias_hint(
    outcome: &TransferOutcome,
    ssh_config: &mut Option<(PathBuf, SshConfigFile)>,
) -> Option<String> {
    // Except when the failure was a name, not a machine. Then the fact
    // worth printing is that spacedeck's own host table has an answer
    // and rsync's does not, which is otherwise invisible: `run` reaches
    // the host, `sync` does not, and ssh's message blames the name.
    if let Some(alias) = outcome.alias_unresolved()
        && let Some(path) = ssh::user_config_path()
    {
        let (path, ssh) = ssh_config.get_or_insert_with(|| {
            let parsed = SshConfigFile::load(&path);
            (path, parsed)
        });
        if let Some(hint) = sync::alias_resolution_hint(alias, ssh, path) {
            return Some(format!("{}: {hint}", outcome.host));
        }
    }
    None
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
