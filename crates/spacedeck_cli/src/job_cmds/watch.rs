//! `spacedeck watch`: supervising a gang until it settles.

use super::classify::classify_submit;
use super::drain::Interrupt;
use super::{GangWatchEvent, GangWatchSummary, WatchArgs, classify, drain, transfer};
use crate::error::CliError;
use crate::stdio;
use spacedeck::contract::{ErrorCode, ExitCode};
use spacedeck::jobs::JobClient;
use spacedeck::manifest::ManifestKind;
use spacedeck::ops::{
    GangWatchSnapshot, GangWatchSpec, ReadBounds, WatchLifecycle, WatchPolicy, WatchWorkerExit,
};
use spacedeck::run::RunId;
use spacedeck::schedule::{ResumeError, SubmitError};
use spacedeck::token::TokenAuthority;
use spacedeck::{Host, contract, gang, launch, ops, schedule, transport};
use std::time::Duration;
use tokio::sync::watch;

/// The `summary` that closes a `watch`.
///
/// Every terminal path had one under `--json`: none. The verb emits
/// `worker_exited` events, so it is a stream, and the design says a stream is "closed
/// by a final `summary`" — a reader got the events and then silence, which is
/// what a broken pipe looks like too.
#[allow(clippy::too_many_arguments)]
fn close_gang_stream(
    cli: &crate::Cli,
    gang_id: &str,
    total: usize,
    outcome: &str,
    ok: bool,
    run_id: Option<&str>,
    failure: Option<&CliError>,
    detail: Option<&str>,
) {
    if !cli.json {
        return;
    }
    outln!(
        "{}",
        gang_summary_body(gang_id, total, outcome, ok, run_id, failure, detail)
    );
}

/// The closing `summary` record of a gang stream. A failure travels with
/// its class, as the verb's error envelope would carry it; the
/// record had only `outcome: polling_failed` and the sentence went to
/// stderr alone.
///
/// `detail` is core's closing sentence for a watch that did not complete.
/// It was printed for a person and dropped under `--json`, so a reader of
/// the stream could not tell which host went unread when policy acted on a
/// partial membership poll.
fn gang_summary_body(
    gang_id: &str,
    total: usize,
    outcome: &str,
    ok: bool,
    run_id: Option<&str>,
    failure: Option<&CliError>,
    detail: Option<&str>,
) -> serde_json::Value {
    let event = GangWatchEvent::Summary {
        schema: contract::SCHEMA.to_owned(),
        ok,
        gang_id: gang_id.to_owned(),
        outcome: outcome.to_owned(),
        summary: GangWatchSummary { total },
        error: failure.map(|error| error.message.clone()),
        code: failure.and_then(|error| error.code),
        host: failure.and_then(|error| error.host.clone()),
        retryable: failure.and_then(|error| error.retryable),
        detail: detail.map(str::to_owned),
    };
    let mut body = serde_json::json!(event);
    drain::attach_run_id(&mut body, run_id);
    body
}

/// Closes a gang stream whose supervision failed after the stream had
/// begun: `submit --drain` and `resume` have already written the gang's
/// records when the watch's first read fails.
///
/// The close is the one a failed poll gets, `outcome: polling_failed` with
/// the failure's class, and the sentence also goes to stderr. The failure
/// used to leave through the error envelope, which is not a `summary`, so
/// the stream did not end in one. The caller chooses the exit, because
/// only it knows whether this run launched anything.
pub(super) fn close_failed_supervision(
    cli: &crate::Cli,
    gang_id: &str,
    run_id: &str,
    error: &CliError,
) {
    errln!("spacedeck: {}", error.message);
    close_gang_stream(
        cli,
        gang_id,
        0,
        "polling_failed",
        false,
        Some(run_id),
        Some(error),
        None,
    );
}

/// The label a worker's exit is announced under.
///
/// The `Kill` policy only requests cancellation when somebody is still running.
/// A worker event alone does not prove that cancellation happened; core emits
/// the policy and cancellation outcomes separately. A fully finished gang still
/// retains any nonzero worker result in its final summary.
fn death_event(policy: gang::OnWorkerExit, survivors: usize) -> &'static str {
    use spacedeck::gang::OnWorkerExit;

    match policy {
        OnWorkerExit::Kill if survivors > 0 => "worker_exited (killing the gang)",
        OnWorkerExit::Kill => "worker_exited",
        OnWorkerExit::Notify => "worker_exited (survivors left running)",
        OnWorkerExit::Ignore => "worker_exited (ignored)",
    }
}

/// Projects a core worker event into the existing CLI record.
fn report_worker_exit(
    cli: &crate::Cli,
    gang_id: &str,
    worker: WatchWorkerExit,
    policy: WatchPolicy,
    run_id: Option<&str>,
) {
    if cli.json {
        let event = GangWatchEvent::WorkerExited {
            schema: contract::SCHEMA.to_owned(),
            gang_id: gang_id.to_owned(),
            job_id: worker.job_id,
            host: worker.host,
            rank: worker.rank.map(|rank| rank.to_string()),
            status: worker.status,
            policy: format!("{policy:?}"),
        };
        let mut body = serde_json::json!(event);
        drain::attach_run_id(&mut body, run_id);
        outln!("{body}");
    } else {
        let policy = match policy {
            WatchPolicy::Kill => gang::OnWorkerExit::Kill,
            WatchPolicy::Notify => gang::OnWorkerExit::Notify,
            WatchPolicy::Ignore => gang::OnWorkerExit::Ignore,
        };
        outln!(
            "{}: rank {} on {} is {}",
            death_event(policy, 0),
            worker
                .rank
                .map_or_else(|| "?".to_owned(), |rank| rank.to_string()),
            worker.host,
            worker.status,
        );
    }
}

/// `spacedeck watch` — attaches supervision to a running gang.
///
/// Supervision is client-attached, so a job is watched only while a client
/// is polling. The target runs no daemon, and the application exposes no
/// health RPC; without a watcher, nobody notices a worker exit or acts on it.
/// `on_worker_exit`
/// means "while someone is watching", and this is the someone.
///
/// # Errors
///
/// When the gang cannot be found on any host in the set.
pub async fn watch(
    cli: &crate::Cli,
    args: &WatchArgs,
    selected_hosts: &[Host],
    config: &spacedeck::Config,
    inventory: &[Host],
) -> Result<ExitCode, CliError> {
    let requested_run_id = args.coordinated_run_id()?;
    let authority = config
        .token_authority
        .as_ref()
        .ok_or_else(|| classify_submit(&SubmitError::RunCoordinationRequired))?;
    let transport = crate::transport_for(cli)?;
    let client = JobClient::with_authority(&transport, authority.clone());
    // Selection and snapshot are reads before supervision starts, each under
    // the configured deadline.
    let bounds = ReadBounds::of(config);
    let selected = match transport::within(
        &authority.locator,
        bounds.deadline,
        schedule::select_coordinated_run(
            &client,
            authority,
            inventory,
            &args.gang_id,
            requested_run_id.as_ref(),
        ),
    )
    .await
    {
        Ok(selected) => selected,
        Err(ResumeError::LegacyPlacementRefused { .. }) if requested_run_id.is_none() => {
            return watch_legacy_gang(cli, args, selected_hosts, &client, bounds).await;
        }
        Err(error) => return Err(classify::classify_resume(error, &args.on)),
    };
    if selected.record.kind != ManifestKind::Gang {
        return Err(CliError::classified(
            format!("manifest {:?} is not a gang run", args.gang_id),
            ErrorCode::InvalidManifest,
        ));
    }
    // Listening from the first line written, as a gang resume does.
    let mut interrupt = Interrupt::listen();
    if !cli.json {
        outln!("run {}", selected.record.run_id.as_str());
        if stdio::stdout_stopped() {
            return Ok(ExitCode::Success);
        }
    }
    watch_selected(
        cli,
        args,
        &client,
        authority,
        inventory,
        selected_hosts,
        &selected.record.run_id,
        bounds,
        &mut interrupt,
    )
    .await
    .map(|end| end.exit)
}

/// Watches a gang launched before run coordination, which has no run record
/// to select, from its ranks' snapshot alone.
async fn watch_legacy_gang(
    cli: &crate::Cli,
    args: &WatchArgs,
    selected_hosts: &[Host],
    client: &JobClient<'_>,
    bounds: ReadBounds,
) -> Result<ExitCode, CliError> {
    let spec = GangWatchSpec {
        gang_id: args.gang_id.clone(),
        run_id: None,
        on: args.on.clone(),
        interval_secs: args.interval.max(1),
        grace_secs: launch::DEFAULT_KILL_GRACE_SECS,
    };
    let snapshot = ops::snapshot_gang_watch(client, selected_hosts, &spec, bounds)
        .await
        .map_err(classify::classify_gang_watch)?;
    watch_snapshot(
        cli,
        args,
        selected_hosts,
        client,
        snapshot,
        &mut Interrupt::listen(),
    )
    .await
    .map(|end| end.exit)
}

/// How a supervised gang watch ended, for a caller with work after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct WatchEnd {
    /// The closing summary's `outcome`.
    pub(super) outcome: &'static str,
    /// The exit the watch alone would return.
    pub(super) exit: ExitCode,
    /// Every rank is known to have reached a terminal state, which is where
    /// a manifest's `sync_after` is documented to run. A detached,
    /// uncertainly cancelled or unpolled gang may still be running.
    pub(super) settled: bool,
}

/// Runs a supervised gang's `sync_after` once its watch has ended.
///
/// Only a settled gang has reached the point the hook is documented for. A
/// Ctrl-C detaches from ranks that keep running, and an uncertain cancellation
/// or a watch that stopped polling leaves them unknown, so collecting results
/// then would copy a run that may still be writing them. Not fatal
/// either way: the ranks were launched, and 2 is reserved for "nothing was
/// executed", so the watch's own exit stands.
pub(super) async fn gang_sync_after(
    cli: &crate::Cli,
    config: &spacedeck::Config,
    hosts_for: &dyn Fn(&str) -> Result<Vec<Host>, CliError>,
    hooks: &[String],
    end: WatchEnd,
) {
    if !end.settled {
        note_skipped_sync_after(hooks, end.outcome);
        return;
    }
    if let Err(error) =
        transfer::run_sync_hooks(cli, config, hosts_for, hooks, "sync_after", false).await
    {
        errln!("spacedeck: sync_after: {error}");
    }
}

/// Says on stderr that a gang's `sync_after` did not run because its watch
/// ended with `outcome` before every rank was known to be terminal.
pub(super) fn note_skipped_sync_after(hooks: &[String], outcome: &str) {
    if !hooks.is_empty() {
        errln!(
            "spacedeck: sync_after ({}) skipped: the gang watch ended {outcome}; run `spacedeck sync <profile>` once its ranks finish",
            hooks.join(", ")
        );
    }
}

/// Maps a watch's lifecycle, or its polling failure as `None`, to its end.
fn watch_end(
    lifecycle: Option<WatchLifecycle>,
    uncertain_cancellation: bool,
    requested_cancellation: bool,
) -> WatchEnd {
    use spacedeck::ops::WatchLifecycle;

    let (outcome, exit, settled) = match lifecycle {
        Some(WatchLifecycle::Completed) => ("complete", ExitCode::Success, true),
        Some(WatchLifecycle::Detached | WatchLifecycle::Cancelled) => {
            ("cancelled", ExitCode::Cancelled, false)
        }
        Some(_) if uncertain_cancellation => {
            ("cancellation_incomplete", ExitCode::PartialFailure, false)
        }
        Some(_) if requested_cancellation => {
            ("cancellation_completed", ExitCode::PartialFailure, true)
        }
        Some(_) => ("finished_with_failures", ExitCode::PartialFailure, true),
        None => ("polling_failed", ExitCode::PartialFailure, false),
    };
    WatchEnd {
        outcome,
        exit,
        settled,
    }
}

/// Starts supervision from one selected coordinated run. `interrupt` is the
/// caller's listener, so a Ctrl-C it has already received detaches at once.
#[allow(clippy::too_many_arguments)]
pub(super) async fn watch_selected(
    cli: &crate::Cli,
    args: &WatchArgs,
    client: &JobClient<'_>,
    authority: &TokenAuthority,
    inventory: &[Host],
    selected_hosts: &[Host],
    run_id: &RunId,
    bounds: ReadBounds,
    interrupt: &mut Interrupt,
) -> Result<WatchEnd, CliError> {
    let spec = GangWatchSpec {
        gang_id: args.gang_id.clone(),
        run_id: Some(run_id.clone()),
        on: args.on.clone(),
        interval_secs: args.interval.max(1),
        grace_secs: launch::DEFAULT_KILL_GRACE_SECS,
    };
    let snapshot = ops::snapshot_gang_watch_with_authority(
        client,
        authority,
        inventory,
        selected_hosts,
        &spec,
        bounds,
    )
    .await
    .map_err(classify::classify_gang_watch)?;
    watch_snapshot(cli, args, selected_hosts, client, snapshot, interrupt).await
}

/// Runs a core-validated fixed-membership watch snapshot.
async fn watch_snapshot(
    cli: &crate::Cli,
    args: &WatchArgs,
    hosts: &[Host],
    client: &JobClient<'_>,
    snapshot: GangWatchSnapshot,
    interrupt: &mut Interrupt,
) -> Result<WatchEnd, CliError> {
    // Keep output identity independent of the snapshot moved into the watch
    // future. The closure needs this stable borrow for its full polling life.
    let selected_run_id = snapshot.run_id.clone();
    let run_id = selected_run_id.as_ref().map(RunId::as_str);
    let total = snapshot.members.len();
    let policy = snapshot.policy;
    let (cancel, mut cancelled) = watch::channel(false);
    let mut requested_cancellation = false;
    let mut uncertain_cancellation = false;
    let mut interrupted = false;
    let result = {
        let operation = ops::run_gang_watch(
            client,
            hosts.to_vec(),
            snapshot,
            Duration::from_secs(args.interval.max(1)),
            &mut cancelled,
            |event| {
                if !stdio::stdout_stopped() {
                    if let Some(worker) = event.worker_exit {
                        report_worker_exit(cli, &args.gang_id, worker, policy, run_id);
                    } else if !cli.json {
                        outln!("{}", event.text);
                    }
                }
                requested_cancellation |= event.survivor_cancellation.is_some();
                uncertain_cancellation |= matches!(
                    event.kind.as_str(),
                    "cancellation_error" | "cancellation_indeterminate" | "survivor_uncancelled"
                );
                if stdio::stdout_stopped() {
                    let _ = cancel.send(true);
                }
                Ok(())
            },
        );
        tokio::pin!(operation);
        tokio::select! {
            result = &mut operation => result,
            () = interrupt.received() => {
                interrupted = true;
                let _ = cancel.send(true);
                operation.await
            }
        }
    };
    let mut failure = None;
    let mut detail = None;
    let lifecycle = match result {
        Ok(result) => {
            if result.lifecycle != WatchLifecycle::Completed {
                detail = Some(result.summary);
            }
            Some(result.lifecycle)
        }
        Err(error) => {
            // The sentence keeps its "gang watch polling failed" context;
            // the class is the inner failure's.
            let sentence = error.to_string();
            let mut error = classify::classify_gang_watch(error);
            error.message = sentence;
            errln!("spacedeck: {}", error.message);
            failure = Some(error);
            None
        }
    };
    if lifecycle == Some(WatchLifecycle::Detached) && !interrupted && stdio::stdout_stopped() {
        return Ok(WatchEnd {
            outcome: "detached",
            exit: ExitCode::Success,
            settled: false,
        });
    }
    let end = watch_end(lifecycle, uncertain_cancellation, requested_cancellation);
    close_gang_stream(
        cli,
        &args.gang_id,
        total,
        end.outcome,
        end.exit == ExitCode::Success,
        run_id,
        failure.as_ref(),
        detail.as_deref(),
    );
    Ok(end)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
