//! Applying a browser answer to the app.

use spacedeck_tui::{App, Effect, View};

use super::BROWSER_MANIFEST;
use crate::execute::{BrowserAnswer, validate_gang_watch_snapshot};
use crate::frame::monotonic_ms;
use crate::plans::stale_plan_error;

/// A server plan as a person reads it — the safe summary and resolved hosts
/// every face confirms.
pub(super) fn plan_text<R>(plan: &spacedeck_tui::ops::Plan<R>) -> String {
    spacedeck_tui::app::plan_text_with_jobs(
        &plan.summary,
        &plan.hosts,
        plan.jobs.as_deref().unwrap_or(&[]),
    )
}

fn watch_profile_name(
    app: &App,
    snapshot: Option<&spacedeck_tui::ops::GangWatchSnapshot>,
) -> String {
    snapshot.map_or_else(
        || {
            app.watch_gang_id
                .clone()
                .or_else(|| app.selected_profile().map(|profile| profile.name.clone()))
                .unwrap_or_else(|| "watch".to_owned())
        },
        |snapshot| snapshot.manifest_id.clone(),
    )
}

pub(super) fn absorb_watch_status(app: &mut App, status: spacedeck_tui::ops::WatchStatus) {
    if app.watch_operation.as_deref() != Some(status.operation_id.as_str()) {
        return;
    }
    if app.watch_kind.is_some_and(|kind| kind != status.kind) {
        app.fail(spacedeck_tui::ops::OpsError::refused(
            "watch status changed operation kind",
        ));
        return;
    }
    if status.kind == spacedeck_tui::ops::WatchKind::Gang {
        let valid = status.snapshot.as_ref().is_some_and(|snapshot| {
            snapshot.manifest_id == app.watch_gang_id.as_deref().unwrap_or_default()
                && snapshot.run_id.as_ref().map(spacedeck::run::RunId::as_str)
                    == app.watch_run_id.as_deref()
        });
        if !valid {
            app.fail(spacedeck_tui::ops::OpsError::refused(
                "gang watch status belongs to a different coordinated run",
            ));
            return;
        }
    }
    app.watch_operation = Some(status.operation_id);
    app.watch_kind = Some(status.kind);
    app.watch_lifecycle = Some(status.lifecycle);
    app.watch_events = status.events;
    app.watch_dropped_events = status.dropped_events;
    let profile = watch_profile_name(app, status.snapshot.as_ref());
    app.sync_state.insert(
        profile,
        spacedeck_tui::adapter::watch_lifecycle_text(status.lifecycle).to_owned(),
    );
    let event = app.watch_events.last().map(|event| event.text.as_str());
    let run = app
        .watch_run_id
        .as_deref()
        .map_or_else(String::new, |run_id| format!(" · run {run_id}"));
    app.status = match event {
        Some(event) if !event.is_empty() => format!(
            "watch {}{}: {}",
            spacedeck_tui::adapter::watch_lifecycle_text(status.lifecycle),
            run,
            event
        ),
        _ => format!(
            "watch {}{run}",
            spacedeck_tui::adapter::watch_lifecycle_text(status.lifecycle)
        ),
    };
}

#[allow(clippy::too_many_lines)]
pub(super) fn absorb_browser_answer(
    app: &mut App,
    fresh: &mut spacedeck_tui::adapter::Freshness,
    answer: BrowserAnswer,
) {
    app.alarm = false;
    let now = monotonic_ms();
    match answer {
        BrowserAnswer::Fleet(result, trends) => match result {
            Ok(hosts) => {
                let count = hosts.len();
                let down = hosts.iter().filter(|host| !host.reachable).count();
                app.trends = trends;
                app.absorb_fleet(hosts);
                app.status = format!("{count} host(s), {down} unreachable");
                fresh.mark(View::Fleet, now);
            }
            // Kept against the view as well as on the status line, so an
            // empty table says it could not ask rather than that there is
            // nothing — the terminal cockpit's rule — and with the age
            // of the rows still shown, as the terminal says it.
            Err(error) => {
                app.load_failed(View::Fleet, fresh.stale(View::Fleet, error.message, now));
            }
        },
        BrowserAnswer::Jobs(result) => match result {
            Ok(listing) => {
                app.status = spacedeck_tui::app::jobs_summary(&listing.listing);
                app.absorb_jobs_with_diagnostics(listing);
                fresh.mark(View::Jobs, now);
            }
            Err(error) => app.load_failed(View::Jobs, fresh.stale(View::Jobs, error.message, now)),
        },
        BrowserAnswer::Logs { job, result } => {
            if app.log_job.as_deref() != Some(job.as_str()) {
                return;
            }
            match result {
                Ok(chunk) => {
                    app.absorb_logs(&chunk);
                    fresh.mark(View::Logs, now);
                }
                Err(error) => app.fail(fresh.stale(View::Logs, error.message, now)),
            }
        }
        BrowserAnswer::Sessions(result) => match result {
            Ok(result) => {
                app.status = spacedeck_tui::app::sessions_summary(&result.listing);
                app.absorb_sessions_with_diagnostics(result);
                fresh.mark(View::Sessions, now);
            }
            Err(error) => {
                app.load_failed(
                    View::Sessions,
                    fresh.stale(View::Sessions, error.message, now),
                );
            }
        },
        BrowserAnswer::Peek {
            host,
            session,
            backend,
            result,
        } => match result {
            Ok(text) => {
                app.show_detail(
                    format!("{host}/{session}"),
                    text.lines().map(ToOwned::to_owned).collect(),
                );
                app.last_peek = Some((host, session, backend));
            }
            Err(error) => app.fail(error),
        },
        BrowserAnswer::Run {
            result,
            outcomes,
            host_set,
            command,
            cwd,
            env,
        } => absorb_run(app, result, &outcomes, host_set, command, cwd, env),
        BrowserAnswer::Cancel { result } => match result {
            Ok(spacedeck_tui::ops::Gated::Plan(plan)) => {
                let mut request = plan.request.clone();
                request.plan_only = false;
                request.plan_token = Some(plan.token.clone());
                app.set_pending_plan(spacedeck_tui::PendingPlan::Cancel(request.clone()));
                app.show_confirmation(
                    plan_text(&plan),
                    Effect::Cancel { job: request.job },
                    Some(plan.token),
                    Some(plan.expires_at),
                    Some(plan.action),
                );
            }
            Ok(spacedeck_tui::ops::Gated::Completed(answer)) => {
                app.pending_plan = None;
                spacedeck_tui::adapter::show_cancelled(app, &answer);
            }
            Err(error) => {
                app.pending_plan = None;
                app.fail(error);
            }
        },
        BrowserAnswer::Ping(result) => match result {
            Ok(message) => app.status = message,
            Err(error) => app.fail(error),
        },
        BrowserAnswer::Wake { result } => match result {
            Ok(spacedeck_tui::ops::Gated::Plan(plan)) => {
                let mut request = plan.request.clone();
                request.plan_only = false;
                request.plan_token = Some(plan.token.clone());
                app.set_pending_plan(spacedeck_tui::PendingPlan::Wake(request.clone()));
                app.show_confirmation(
                    plan_text(&plan),
                    Effect::Wake { host: request.host },
                    Some(plan.token),
                    Some(plan.expires_at),
                    Some(plan.action),
                );
            }
            Ok(spacedeck_tui::ops::Gated::Completed(answer)) => {
                app.pending_plan = None;
                spacedeck_tui::adapter::show_woken(app, &answer);
            }
            Err(error) => {
                app.pending_plan = None;
                app.fail(error);
            }
        },
        BrowserAnswer::Resume { result, .. } => match result {
            Ok(spacedeck_tui::ops::Gated::Plan(plan)) => {
                let mut request = plan.request.clone();
                if request.run_id.is_none() || plan.run_id.as_deref() != request.run_id.as_deref() {
                    app.pending_plan = None;
                    app.fail(spacedeck_tui::ops::OpsError::refused(
                        "resume preview did not resolve a coordinated run id; request a fresh preview",
                    ));
                    return;
                }
                request.plan_only = false;
                request.plan_token = Some(plan.token.clone());
                let then = Effect::Resume {
                    manifest: request.manifest_id.clone(),
                    run_id: request.run_id.clone(),
                    on: request.on.clone(),
                };
                app.set_pending_plan(spacedeck_tui::PendingPlan::Resume(request));
                app.show_confirmation(
                    plan_text(&plan),
                    then,
                    Some(plan.token),
                    Some(plan.expires_at),
                    Some(plan.action),
                );
            }
            Ok(spacedeck_tui::ops::Gated::Completed(answer)) => {
                app.pending_plan = None;
                app.status = spacedeck_tui::adapter::resume_status(&answer);
            }
            Err(error) => {
                app.pending_plan = None;
                app.fail(error);
            }
        },
        BrowserAnswer::Submit { request, result } => match result {
            Ok(spacedeck_tui::ops::Gated::Plan(plan)) => {
                if plan.request.run_id.is_none()
                    || plan.run_id.as_deref() != plan.request.run_id.as_deref()
                {
                    app.pending_plan = None;
                    app.fail(spacedeck_tui::ops::OpsError::refused(
                        "submit preview did not resolve a coordinated run id; request a fresh preview",
                    ));
                    return;
                }
                // The confirming effect carries what was planned: the inline
                // TOML when that is what was sent, the page-field label
                // otherwise.
                let manifest = match (&request.manifest, app.submit_text_mode) {
                    (spacedeck_tui::ops::ManifestInput::Text(text), true) => text.clone(),
                    _ => BROWSER_MANIFEST.to_owned(),
                };
                let then = Effect::Submit {
                    manifest,
                    token: request.idempotency_token.clone(),
                    on: request.on.clone(),
                    plan: false,
                };
                let preview = plan_text(&plan);
                let token = plan.token.clone();
                let expires_at = plan.expires_at;
                let mut request = plan.request.clone();
                request.plan_only = false;
                request.plan_token = Some(token.clone());
                app.set_pending_plan(spacedeck_tui::PendingPlan::Submit(request));
                app.show_submit_plan(
                    preview.lines().map(ToOwned::to_owned).collect(),
                    Some(token.clone()),
                    Some(expires_at),
                );
                if matches!(app.overlay, spacedeck_tui::app::Overlay::Submit) {
                    "plan ready; press enter to approve the submission".clone_into(&mut app.status);
                } else {
                    app.show_confirmation(
                        preview,
                        then,
                        Some(token),
                        Some(expires_at),
                        Some(plan.action),
                    );
                }
            }
            Ok(spacedeck_tui::ops::Gated::Completed(answer)) => {
                app.pending_plan = None;
                app.status = spacedeck_tui::adapter::submit_status(&answer);
                app.overlay = spacedeck_tui::app::Overlay::None;
            }
            Err(error) => {
                app.pending_plan = None;
                app.fail(error);
            }
        },
        BrowserAnswer::FreeSlots(result) => match result {
            Ok(slots) => {
                let free: u32 = slots.values().map(|row| row.free).sum();
                app.free_slots = slots;
                app.status = format!("{free} slot(s) free across the fleet");
            }
            Err(error) => app.fail(error),
        },
        BrowserAnswer::IdleGpus(result) => match result {
            Ok(idle) => {
                let cards: usize = idle.values().sum();
                app.idle_gpus = idle;
                app.status = if cards == 0 {
                    "no card was idle for the whole window".to_owned()
                } else {
                    format!("{cards} idle card(s)")
                };
            }
            Err(error) => app.fail(error),
        },
        BrowserAnswer::Ledger(result) => match result {
            Ok(read) => {
                app.status = spacedeck_tui::counted_status(
                    format!("{} manifest(s) in the ledger", read.rows.len()),
                    read.skipped,
                );
                app.ledger = read.rows;
            }
            Err(error) => app.fail(error),
        },
        BrowserAnswer::Checks(result) => match result {
            Ok(rows) => {
                let bad = rows.iter().filter(|row| row.verdict != "ok").count();
                app.status = if bad == 0 {
                    "every check passed".to_owned()
                } else {
                    format!("{bad} check(s) want attention")
                };
                app.checks = rows;
            }
            Err(error) => app.fail(error),
        },
        BrowserAnswer::HostDetail { host, result } => match result {
            Ok(facts) => app.show_host_detail(host, facts),
            Err(error) => app.fail(error),
        },
        BrowserAnswer::JobDetail(result) => match result {
            Ok(detail) => app.show_job_detail(&detail),
            Err(error) => app.fail(error),
        },
        BrowserAnswer::History(result) => match result {
            Ok(read) => {
                app.history = read.rows;
                app.status = spacedeck_tui::counted_status(
                    format!("{} record(s) of history", app.history.len()),
                    read.skipped,
                );
            }
            Err(error) => app.fail(error),
        },
        BrowserAnswer::Sync { request, result } => match result {
            Ok(spacedeck_tui::ops::Gated::Plan(plan)) => {
                let then = Effect::Sync {
                    profile: request.profile,
                    on: request.on,
                    plan: false,
                };
                let mut request = plan.request.clone();
                request.plan_only = false;
                request.plan_token = Some(plan.token.clone());
                app.set_pending_plan(spacedeck_tui::PendingPlan::Sync(request));
                app.show_confirmation(
                    plan_text(&plan),
                    then,
                    Some(plan.token),
                    Some(plan.expires_at),
                    Some(plan.action),
                );
            }
            Ok(spacedeck_tui::ops::Gated::Completed(answer)) => {
                app.pending_plan = None;
                app.absorb_sync_result(answer);
            }
            Err(error) => {
                app.pending_plan = None;
                app.fail(error);
            }
        },
        BrowserAnswer::WatchStart { request, result } => match result {
            Ok(spacedeck_tui::ops::WatchStartAnswer::Planned {
                plan_token,
                expires_at,
                summary,
                request: planned,
            }) => {
                if request.spec.kind() != planned.spec.kind() {
                    app.pending_plan = None;
                    app.fail(stale_plan_error("watch"));
                    return;
                }
                let then = match &planned.spec {
                    spacedeck_tui::ops::WatchSpec::Sync(spec) => Effect::WatchStart {
                        profile: spec.profile.clone(),
                        on: spec.on.clone(),
                        plan: false,
                    },
                    spacedeck_tui::ops::WatchSpec::Gang(spec) => Effect::WatchGangStart {
                        gang_id: spec.gang_id.clone(),
                        run_id: spec
                            .run_id
                            .as_ref()
                            .map(|run_id| run_id.as_str().to_owned()),
                        on: spec.on.clone(),
                        plan: false,
                    },
                };
                if let spacedeck_tui::ops::WatchSpec::Gang(spec) = &planned.spec {
                    let Some(snapshot) = planned.snapshot.as_ref() else {
                        app.pending_plan = None;
                        app.fail(spacedeck_tui::ops::OpsError::refused(
                            "gang watch plan omitted its run snapshot",
                        ));
                        return;
                    };
                    if let Err(error) = validate_gang_watch_snapshot(spec, snapshot, None) {
                        app.pending_plan = None;
                        app.fail(error);
                        return;
                    }
                    if let spacedeck_tui::ops::WatchSpec::Gang(requested) = &request.spec
                        && requested.run_id.is_some()
                        && requested.run_id != spec.run_id
                    {
                        app.pending_plan = None;
                        app.fail(stale_plan_error("watch"));
                        return;
                    }
                }
                let mut canonical = planned;
                canonical.plan_only = false;
                canonical.plan_token = Some(plan_token.clone());
                app.watch_control_id = Some(canonical.control_id.clone());
                let run = match &canonical.spec {
                    spacedeck_tui::ops::WatchSpec::Gang(spec) => spec
                        .run_id
                        .as_ref()
                        .map_or_else(String::new, |run_id| format!("\nrun {}", run_id.as_str())),
                    spacedeck_tui::ops::WatchSpec::Sync(_) => String::new(),
                };
                app.set_pending_plan(spacedeck_tui::PendingPlan::Watch(canonical));
                app.show_confirmation(
                    format!("{summary}{run}\n\nplan token {plan_token}"),
                    then,
                    Some(plan_token),
                    Some(expires_at),
                    Some("watch".to_owned()),
                );
            }
            Ok(spacedeck_tui::ops::WatchStartAnswer::Started(started)) => {
                let valid = started.kind == request.spec.kind()
                    && match &request.spec {
                        spacedeck_tui::ops::WatchSpec::Gang(spec) => {
                            started.snapshot.as_ref().is_some_and(|snapshot| {
                                validate_gang_watch_snapshot(
                                    spec,
                                    snapshot,
                                    request.snapshot.as_ref(),
                                )
                                .is_ok()
                            })
                        }
                        spacedeck_tui::ops::WatchSpec::Sync(_) => started.snapshot.is_none(),
                    };
                if !valid {
                    app.pending_plan = None;
                    app.fail(stale_plan_error("watch"));
                    return;
                }
                app.watch_operation = Some(started.operation_id);
                app.watch_control_id = Some(request.control_id);
                app.watch_kind = Some(started.kind);
                app.watch_gang_id = started
                    .snapshot
                    .as_ref()
                    .map(|snapshot| snapshot.manifest_id.clone());
                app.watch_run_id = started.snapshot.as_ref().and_then(|snapshot| {
                    snapshot
                        .run_id
                        .as_ref()
                        .map(|run_id| run_id.as_str().to_owned())
                });
                app.watch_lifecycle = Some(started.lifecycle);
                app.watch_summary = Some(started.summary.clone());
                app.watch_events.clear();
                app.watch_dropped_events = 0;
                let profile = watch_profile_name(app, started.snapshot.as_ref());
                app.sync_state.insert(
                    profile,
                    spacedeck_tui::adapter::watch_lifecycle_text(started.lifecycle).to_owned(),
                );
                app.status = started.summary;
                if let Some(run_id) = &app.watch_run_id {
                    let _ = std::fmt::Write::write_fmt(
                        &mut app.status,
                        format_args!(" · run {run_id}"),
                    );
                }
            }
            Err(error) => {
                app.pending_plan = None;
                app.fail(error);
            }
        },
        BrowserAnswer::WatchStartUnavailable(error) => {
            app.pending_plan = None;
            app.fail(error);
        }
        BrowserAnswer::WatchHeartbeat(result) => match result {
            Ok(answer) => {
                if app.watch_operation.as_deref() != Some(answer.operation_id.as_str()) {
                    return;
                }
                app.watch_lifecycle = Some(answer.lifecycle);
                app.status = format!(
                    "watch heartbeat: {}{} ({}s lease)",
                    spacedeck_tui::adapter::watch_lifecycle_text(answer.lifecycle),
                    app.watch_run_id
                        .as_deref()
                        .map_or_else(String::new, |run_id| format!(" · run {run_id}")),
                    answer.lease_secs
                );
            }
            Err(error) => app.fail(error),
        },
        BrowserAnswer::WatchStatus(result) => match result {
            Ok(status) => absorb_watch_status(app, status),
            Err(error) => app.fail(error),
        },
        BrowserAnswer::WatchStop(result) => match result {
            Ok(stopped) => {
                if app.watch_operation.as_deref() != Some(stopped.operation_id.as_str()) {
                    return;
                }
                let profile = watch_profile_name(app, None);
                app.watch_lifecycle = Some(stopped.lifecycle);
                app.watch_operation = None;
                app.watch_control_id = None;
                app.watch_kind = None;
                app.watch_gang_id = None;
                app.watch_run_id = None;
                app.watch_summary = Some(stopped.summary.clone());
                app.sync_state.insert(
                    profile,
                    spacedeck_tui::adapter::watch_lifecycle_text(stopped.lifecycle).to_owned(),
                );
                app.status = stopped.summary;
            }
            Err(error) => app.fail(error),
        },
        BrowserAnswer::Plans(result) => match result {
            Ok(plans) => app.config_plans = plans,
            Err(error) => app.fail(error),
        },
        BrowserAnswer::RevokePlan { result, plans } => {
            match result {
                Ok(message) => app.status = message,
                Err(error) => app.fail(error),
            }
            if let Ok(plans) = plans {
                app.config_plans = plans;
            }
        }
        BrowserAnswer::Profiles(result) => match result {
            Ok(profiles) => {
                app.profiles = profiles;
                app.load_errors.remove(&View::Sync);
            }
            Err(error) => app.load_failed(View::Sync, error.message),
        },
    }
}

/// Absorbs what a run came back with, gate included.
///
/// Shared by the first call and the confirming one, because they answer with
/// the same two shapes and a browser that handled only one of them would drop
/// either the results or the plan.
fn absorb_run(
    app: &mut App,
    answer: Result<spacedeck_tui::ops::RunAnswer, spacedeck_tui::ops::OpsError>,
    outcomes: &[spacedeck::contract::HostResult],
    host_set: String,
    command: Vec<String>,
    cwd: Option<String>,
    env: Vec<String>,
) {
    match answer {
        Ok(spacedeck_tui::ops::RunAnswer::Rows(results)) => app.absorb_run_rows(results, outcomes),
        Ok(spacedeck_tui::ops::RunAnswer::NeedsConfirmation {
            token,
            expires_at,
            summary,
        }) => {
            app.show_confirmation(
                format!("{summary}\n\nplan token {token}"),
                Effect::ConfirmRun {
                    host_set,
                    command,
                    cwd,
                    env,
                    plan_token: token.clone(),
                },
                Some(token),
                Some(expires_at),
                Some("run".to_owned()),
            );
        }
        Err(error) => app.fail(error),
    }
}
