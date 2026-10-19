//! `spacedeck watch`: supervising a gang until it settles.

use super::classify::{classify_gang_watch, classify_resume, classify_submit};
use super::drain::attach_run_id;
use super::{GangWatchEvent, GangWatchSummary, WatchArgs};
use crate::error::CliError;
use spacedeck::Host;
use spacedeck::contract::{ErrorCode, ExitCode};
use spacedeck::jobs::JobClient;
use spacedeck::ops::run_gang_watch;

/// The `summary` that closes a `watch`.
///
/// Every terminal path had one under `--json`: none. The verb emits
/// `worker_exited` events, so it is a stream, and the design says a stream is "closed
/// by a final `summary`" — a reader got the events and then silence, which is
/// what a broken pipe looks like too.
fn close_gang_stream(
    cli: &crate::Cli,
    gang_id: &str,
    total: usize,
    outcome: &str,
    ok: bool,
    run_id: Option<&str>,
) {
    if !cli.json {
        return;
    }
    let event = GangWatchEvent::Summary {
        schema: spacedeck::contract::SCHEMA.to_owned(),
        ok,
        gang_id: gang_id.to_owned(),
        outcome: outcome.to_owned(),
        summary: GangWatchSummary { total },
    };
    let mut body = serde_json::json!(event);
    attach_run_id(&mut body, run_id);
    println!("{body}");
}

/// The label a worker's exit is announced under.
///
/// The `Kill` policy only requests cancellation when somebody is still running.
/// A worker event alone does not prove that cancellation happened; core emits
/// the policy and cancellation outcomes separately. A fully finished gang still
/// retains any nonzero worker result in its final summary.
fn death_event(policy: spacedeck::gang::OnWorkerExit, survivors: usize) -> &'static str {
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
    worker: spacedeck::ops::WatchWorkerExit,
    policy: spacedeck::ops::WatchPolicy,
    run_id: Option<&str>,
) {
    if cli.json {
        let event = GangWatchEvent::WorkerExited {
            schema: spacedeck::contract::SCHEMA.to_owned(),
            gang_id: gang_id.to_owned(),
            job_id: worker.job_id,
            host: worker.host,
            rank: worker.rank.map(|rank| rank.to_string()),
            status: worker.status,
            policy: format!("{policy:?}"),
        };
        let mut body = serde_json::json!(event);
        attach_run_id(&mut body, run_id);
        println!("{body}");
    } else {
        let policy = match policy {
            spacedeck::ops::WatchPolicy::Kill => spacedeck::gang::OnWorkerExit::Kill,
            spacedeck::ops::WatchPolicy::Notify => spacedeck::gang::OnWorkerExit::Notify,
            spacedeck::ops::WatchPolicy::Ignore => spacedeck::gang::OnWorkerExit::Ignore,
        };
        println!(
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
    let authority = config.token_authority.as_ref().ok_or_else(|| {
        classify_submit(&spacedeck::schedule::SubmitError::RunCoordinationRequired)
    })?;
    let transport = crate::transport_for(cli)?;
    let client = JobClient::with_authority(&transport, authority.clone());
    // Selection and snapshot are reads before supervision starts, each under
    // the configured deadline.
    let bounds = spacedeck::ops::ReadBounds::of(config);
    let selected = match spacedeck::transport::within(
        &authority.locator,
        bounds.deadline,
        spacedeck::schedule::select_coordinated_run(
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
        Err(spacedeck::schedule::ResumeError::LegacyPlacementRefused { .. })
            if requested_run_id.is_none() =>
        {
            let spec = spacedeck::ops::GangWatchSpec {
                gang_id: args.gang_id.clone(),
                run_id: None,
                on: args.on.clone(),
                interval_secs: args.interval.max(1),
                grace_secs: spacedeck::launch::DEFAULT_KILL_GRACE_SECS,
            };
            let snapshot =
                spacedeck::ops::snapshot_gang_watch(&client, selected_hosts, &spec, bounds)
                    .await
                    .map_err(classify_gang_watch)?;
            return watch_snapshot(cli, args, selected_hosts, &client, snapshot).await;
        }
        Err(error) => return Err(classify_resume(error, &args.on)),
    };
    if selected.record.kind != spacedeck::manifest::ManifestKind::Gang {
        return Err(CliError::classified(
            format!("manifest {:?} is not a gang run", args.gang_id),
            ErrorCode::InvalidManifest,
        ));
    }
    if !cli.json {
        println!("run {}", selected.record.run_id.as_str());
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
    )
    .await
}

/// Starts supervision from one selected coordinated run.
#[allow(clippy::too_many_arguments)]
pub(super) async fn watch_selected(
    cli: &crate::Cli,
    args: &WatchArgs,
    client: &JobClient<'_>,
    authority: &spacedeck::token::TokenAuthority,
    inventory: &[Host],
    selected_hosts: &[Host],
    run_id: &spacedeck::run::RunId,
    bounds: spacedeck::ops::ReadBounds,
) -> Result<ExitCode, CliError> {
    let spec = spacedeck::ops::GangWatchSpec {
        gang_id: args.gang_id.clone(),
        run_id: Some(run_id.clone()),
        on: args.on.clone(),
        interval_secs: args.interval.max(1),
        grace_secs: spacedeck::launch::DEFAULT_KILL_GRACE_SECS,
    };
    let snapshot = spacedeck::ops::snapshot_gang_watch_with_authority(
        client,
        authority,
        inventory,
        selected_hosts,
        &spec,
        bounds,
    )
    .await
    .map_err(classify_gang_watch)?;
    watch_snapshot(cli, args, selected_hosts, client, snapshot).await
}

/// Runs a core-validated fixed-membership watch snapshot.
async fn watch_snapshot(
    cli: &crate::Cli,
    args: &WatchArgs,
    hosts: &[Host],
    client: &JobClient<'_>,
    snapshot: spacedeck::ops::GangWatchSnapshot,
) -> Result<ExitCode, CliError> {
    use spacedeck::ops::WatchLifecycle;

    // Keep output identity independent of the snapshot moved into the watch
    // future. The closure needs this stable borrow for its full polling life.
    let selected_run_id = snapshot.run_id.clone();
    let run_id = selected_run_id.as_ref().map(spacedeck::run::RunId::as_str);
    let total = snapshot.members.len();
    let policy = snapshot.policy;
    let (cancel, mut cancelled) = tokio::sync::watch::channel(false);
    let mut requested_cancellation = false;
    let mut uncertain_cancellation = false;
    let result = {
        let operation = run_gang_watch(
            client,
            hosts.to_vec(),
            snapshot,
            std::time::Duration::from_secs(args.interval.max(1)),
            &mut cancelled,
            |event| {
                if let Some(worker) = event.worker_exit {
                    report_worker_exit(cli, &args.gang_id, worker, policy, run_id);
                } else if !cli.json {
                    println!("{}", event.text);
                }
                requested_cancellation |= event.survivor_cancellation.is_some();
                uncertain_cancellation |= matches!(
                    event.kind.as_str(),
                    "cancellation_error" | "cancellation_indeterminate" | "survivor_uncancelled"
                );
                Ok(())
            },
        );
        tokio::pin!(operation);
        tokio::select! {
            result = &mut operation => result,
            _ = tokio::signal::ctrl_c() => {
                let _ = cancel.send(true);
                operation.await
            }
        }
    };
    let (outcome, code) = match result {
        Ok(result) => match result.lifecycle {
            WatchLifecycle::Completed => ("complete", ExitCode::Success),
            WatchLifecycle::Detached | WatchLifecycle::Cancelled => {
                ("cancelled", ExitCode::Cancelled)
            }
            _ if uncertain_cancellation => ("cancellation_incomplete", ExitCode::PartialFailure),
            _ if requested_cancellation => ("cancellation_completed", ExitCode::PartialFailure),
            _ => ("finished_with_failures", ExitCode::PartialFailure),
        },
        Err(error) => {
            eprintln!("spacedeck: {error}");
            ("polling_failed", ExitCode::PartialFailure)
        }
    };
    close_gang_stream(
        cli,
        &args.gang_id,
        total,
        outcome,
        code == ExitCode::Success,
        run_id,
    );
    Ok(code)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
