//! Applying a browser answer to the app.

use std::collections::BTreeMap;
use std::fmt::Write;

use super::BROWSER_MANIFEST;
use crate::execute::BrowserAnswer;
use crate::{execute, frame, plans};
use spacedeck::contract::HostResult;
use spacedeck::run::RunId;
use spacedeck::session::Backend;
use spacedeck::telemetry::HostSample;
use spacedeck_tui::adapter::Freshness;
use spacedeck_tui::app::Overlay;
use spacedeck_tui::ops::{
    CancelAnswer, CapacityRow, CheckRow, Counted, GangWatchSnapshot, Gated, HistoryRow, JobListing,
    LedgerRow, LogChunk, ManifestInput, OpsError, Plan, ResumeAnswer, ResumeRequest, RunAnswer,
    SessionListing, SubmitAnswer, SubmitRequest, SyncAnswer, SyncRequest, SyncRow, Trends,
    WakeAnswer, WatchHeartbeat, WatchKind, WatchSpec, WatchStartAnswer, WatchStartRequest,
    WatchStarted, WatchStatus, WatchStopped,
};
use spacedeck_tui::{App, Effect, PendingPlan, View, adapter, app};

/// A server plan as a person reads it — the safe summary and resolved hosts
/// confirmed by both terminal and browser.
pub(super) fn plan_text<R>(plan: &Plan<R>) -> String {
    app::plan_text_with_jobs(
        &plan.summary,
        &plan.hosts,
        plan.jobs.as_deref().unwrap_or(&[]),
    )
}

fn watch_profile_name(app: &App, snapshot: Option<&GangWatchSnapshot>) -> String {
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

pub(super) fn absorb_watch_status(app: &mut App, status: WatchStatus) {
    if app.watch_operation.as_deref() != Some(status.operation_id.as_str()) {
        return;
    }
    if app.watch_kind.is_some_and(|kind| kind != status.kind) {
        app.fail(OpsError::refused("watch status changed operation kind"));
        return;
    }
    if status.kind == WatchKind::Gang {
        let valid = status.snapshot.as_ref().is_some_and(|snapshot| {
            snapshot.manifest_id == app.watch_gang_id.as_deref().unwrap_or_default()
                && snapshot.run_id.as_ref().map(RunId::as_str) == app.watch_run_id.as_deref()
        });
        if !valid {
            app.fail(OpsError::refused(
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
        adapter::watch_lifecycle_text(status.lifecycle).to_owned(),
    );
    let event = app.watch_events.last().map(|event| event.text.as_str());
    let run = app
        .watch_run_id
        .as_deref()
        .map_or_else(String::new, |run_id| format!(" · run {run_id}"));
    app.status = match event {
        Some(event) if !event.is_empty() => format!(
            "watch {}{}: {}",
            adapter::watch_lifecycle_text(status.lifecycle),
            run,
            event
        ),
        _ => format!(
            "watch {}{run}",
            adapter::watch_lifecycle_text(status.lifecycle)
        ),
    };
}

/// Applies a completed browser operation answer to the app and view freshness.
pub(super) fn absorb_browser_answer(app: &mut App, fresh: &mut Freshness, answer: BrowserAnswer) {
    app.alarm = false;
    let now = frame::monotonic_ms();
    let Some(answer) = absorb_view_answer(app, fresh, now, answer) else {
        return;
    };
    let Some(answer) = absorb_detail_answer(app, answer) else {
        return;
    };
    let Some(answer) = absorb_query_answer(app, answer) else {
        return;
    };
    let Some(answer) = absorb_gated_answer(app, answer) else {
        return;
    };
    let Some(answer) = absorb_watch_answer(app, answer) else {
        return;
    };
    absorb_plan_answer(app, answer);
}

/// Applies view-refresh and profile-listing answers, returning unhandled variants.
fn absorb_view_answer(
    app: &mut App,
    fresh: &mut Freshness,
    now: u64,
    answer: BrowserAnswer,
) -> Option<BrowserAnswer> {
    match answer {
        BrowserAnswer::Fleet(result, trends) => {
            absorb_fleet_answer(app, fresh, now, result, trends);
        }
        BrowserAnswer::Jobs(result) => absorb_jobs_answer(app, fresh, now, result),
        BrowserAnswer::Logs { job, result } => absorb_logs_answer(app, fresh, now, &job, result),
        BrowserAnswer::Sessions(result) => absorb_sessions_answer(app, fresh, now, result),
        BrowserAnswer::Profiles(result) => absorb_profiles_answer(app, result),
        other => return Some(other),
    }
    None
}

/// Applies a fleet sample answer and records fleet freshness.
fn absorb_fleet_answer(
    app: &mut App,
    fresh: &mut Freshness,
    now: u64,
    result: Result<Vec<HostSample>, OpsError>,
    trends: Trends,
) {
    match result {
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
    }
}

/// Applies a jobs listing answer and records jobs freshness.
fn absorb_jobs_answer(
    app: &mut App,
    fresh: &mut Freshness,
    now: u64,
    result: Result<JobListing, OpsError>,
) {
    match result {
        Ok(listing) => {
            app.status = app::jobs_summary(&listing.listing);
            app.absorb_jobs_with_diagnostics(listing);
            fresh.mark(View::Jobs, now);
        }
        Err(error) => app.load_failed(View::Jobs, fresh.stale(View::Jobs, error.message, now)),
    }
}

/// Applies a log chunk answer when it still matches the selected log job.
fn absorb_logs_answer(
    app: &mut App,
    fresh: &mut Freshness,
    now: u64,
    job: &str,
    result: Result<LogChunk, OpsError>,
) {
    if app.log_job.as_deref() != Some(job) {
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

/// Applies a sessions listing answer and records sessions freshness.
fn absorb_sessions_answer(
    app: &mut App,
    fresh: &mut Freshness,
    now: u64,
    result: Result<SessionListing, OpsError>,
) {
    match result {
        Ok(result) => {
            app.status = app::sessions_summary(&result.listing);
            app.absorb_sessions_with_diagnostics(result);
            fresh.mark(View::Sessions, now);
        }
        Err(error) => {
            app.load_failed(
                View::Sessions,
                fresh.stale(View::Sessions, error.message, now),
            );
        }
    }
}

/// Applies the sync profiles list answer.
fn absorb_profiles_answer(app: &mut App, result: Result<Vec<SyncRow>, OpsError>) {
    match result {
        Ok(profiles) => {
            app.profiles = profiles;
            app.load_errors.remove(&View::Sync);
        }
        Err(error) => app.load_failed(View::Sync, error.message),
    }
}

/// Applies detail, ping, and run answers, returning unhandled variants.
fn absorb_detail_answer(app: &mut App, answer: BrowserAnswer) -> Option<BrowserAnswer> {
    match answer {
        BrowserAnswer::Peek {
            host,
            session,
            backend,
            result,
        } => absorb_peek_answer(app, host, session, backend, result),
        BrowserAnswer::Run {
            result,
            outcomes,
            host_set,
            command,
            cwd,
            env,
        } => absorb_run(app, result, &outcomes, host_set, command, cwd, env),
        BrowserAnswer::Ping(result) => absorb_status_or_fail(app, result),
        BrowserAnswer::HostDetail { host, result } => app.apply_host_detail(host, result),
        BrowserAnswer::JobDetail(result) => app.apply_job_detail(result),
        other => return Some(other),
    }
    None
}

/// Applies a session peek answer or reports its failure.
fn absorb_peek_answer(
    app: &mut App,
    host: String,
    session: String,
    backend: Backend,
    result: Result<String, OpsError>,
) {
    match result {
        Ok(text) => {
            app.show_detail(
                format!("{host}/{session}"),
                text.lines().map(ToOwned::to_owned).collect(),
            );
            app.last_peek = Some((host, session, backend));
        }
        Err(error) => app.fail(error),
    }
}

/// Sets the status line from an `Ok(message)` or fails with the `Err`.
fn absorb_status_or_fail(app: &mut App, result: Result<String, OpsError>) {
    match result {
        Ok(message) => app.status = message,
        Err(error) => app.fail(error),
    }
}

/// Applies fleet-wide read query answers, returning unhandled variants.
fn absorb_query_answer(app: &mut App, answer: BrowserAnswer) -> Option<BrowserAnswer> {
    match answer {
        BrowserAnswer::FreeSlots(result) => absorb_free_slots(app, result),
        BrowserAnswer::IdleGpus(result) => absorb_idle_gpus(app, result),
        BrowserAnswer::Ledger(result) => absorb_ledger(app, result),
        BrowserAnswer::Checks(result) => absorb_checks(app, result),
        BrowserAnswer::History(result) => absorb_history(app, result),
        other => return Some(other),
    }
    None
}

/// Applies a free-slots answer.
fn absorb_free_slots(app: &mut App, result: Result<BTreeMap<String, CapacityRow>, OpsError>) {
    match result {
        Ok(slots) => {
            let free: u32 = slots.values().map(|row| row.free).sum();
            app.free_slots = slots;
            app.status = format!("{free} slot(s) free across the fleet");
        }
        Err(error) => app.fail(error),
    }
}

/// Applies an idle-GPUs answer.
fn absorb_idle_gpus(app: &mut App, result: Result<BTreeMap<String, usize>, OpsError>) {
    match result {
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
    }
}

/// Applies a manifest ledger answer.
fn absorb_ledger(app: &mut App, result: Result<Counted<LedgerRow>, OpsError>) {
    match result {
        Ok(read) => {
            app.status = spacedeck_tui::counted_status(
                format!("{} manifest(s) in the ledger", read.rows.len()),
                read.skipped,
            );
            app.ledger = read.rows;
        }
        Err(error) => app.fail(error),
    }
}

/// Applies a fleet checks answer.
fn absorb_checks(app: &mut App, result: Result<Vec<CheckRow>, OpsError>) {
    match result {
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
    }
}

/// Applies a fleet history answer.
fn absorb_history(app: &mut App, result: Result<Counted<HistoryRow>, OpsError>) {
    match result {
        Ok(read) => {
            app.history = read.rows;
            app.status = spacedeck_tui::counted_status(
                format!("{} record(s) of history", app.history.len()),
                read.skipped,
            );
        }
        Err(error) => app.fail(error),
    }
}

/// Applies mutation answers that may need confirmation, returning other variants.
fn absorb_gated_answer(app: &mut App, answer: BrowserAnswer) -> Option<BrowserAnswer> {
    match answer {
        BrowserAnswer::Cancel { result } => absorb_cancel(app, result),
        BrowserAnswer::Wake { result } => absorb_wake(app, result),
        BrowserAnswer::Resume { result, .. } => absorb_resume(app, result),
        BrowserAnswer::Sync { request, result } => absorb_sync(app, request, result),
        BrowserAnswer::Submit { request, result } => absorb_submit(app, request, result),
        other => return Some(other),
    }
    None
}

/// Applies a cancel plan or completion answer.
fn absorb_cancel(app: &mut App, result: Result<CancelAnswer, OpsError>) {
    match result {
        Ok(Gated::Plan(plan)) => {
            let mut request = plan.request.clone();
            request.plan_only = false;
            request.plan_token = Some(plan.token.clone());
            app.set_pending_plan(PendingPlan::Cancel(request.clone()));
            app.show_confirmation(
                plan_text(&plan),
                Effect::Cancel { job: request.job },
                Some(plan.token),
                Some(plan.expires_at),
                Some(plan.action),
            );
        }
        Ok(Gated::Completed(answer)) => {
            app.pending_plan = None;
            adapter::show_cancelled(app, &answer);
        }
        Err(error) => {
            app.pending_plan = None;
            app.fail(error);
        }
    }
}

/// Applies a wake plan or completion answer.
fn absorb_wake(app: &mut App, result: Result<WakeAnswer, OpsError>) {
    match result {
        Ok(Gated::Plan(plan)) => {
            let mut request = plan.request.clone();
            request.plan_only = false;
            request.plan_token = Some(plan.token.clone());
            app.set_pending_plan(PendingPlan::Wake(request.clone()));
            app.show_confirmation(
                plan_text(&plan),
                Effect::Wake { host: request.host },
                Some(plan.token),
                Some(plan.expires_at),
                Some(plan.action),
            );
        }
        Ok(Gated::Completed(answer)) => {
            app.pending_plan = None;
            adapter::show_woken(app, &answer);
        }
        Err(error) => {
            app.pending_plan = None;
            app.fail(error);
        }
    }
}

/// Applies a resume plan or completion answer.
fn absorb_resume(app: &mut App, result: Result<Gated<ResumeAnswer, ResumeRequest>, OpsError>) {
    match result {
        Ok(Gated::Plan(plan)) => {
            let mut request = plan.request.clone();
            if request.run_id.is_none() || plan.run_id.as_deref() != request.run_id.as_deref() {
                app.pending_plan = None;
                app.fail(OpsError::refused(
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
            app.set_pending_plan(PendingPlan::Resume(request));
            app.show_confirmation(
                plan_text(&plan),
                then,
                Some(plan.token),
                Some(plan.expires_at),
                Some(plan.action),
            );
        }
        Ok(Gated::Completed(answer)) => {
            app.pending_plan = None;
            app.status = adapter::resume_status(&answer);
        }
        Err(error) => {
            app.pending_plan = None;
            app.fail(error);
        }
    }
}

/// Applies a sync plan or completion answer.
fn absorb_sync(
    app: &mut App,
    request: SyncRequest,
    result: Result<Gated<SyncAnswer, SyncRequest>, OpsError>,
) {
    match result {
        Ok(Gated::Plan(plan)) => {
            let then = Effect::Sync {
                profile: request.profile,
                on: request.on,
                plan: false,
            };
            let mut request = plan.request.clone();
            request.plan_only = false;
            request.plan_token = Some(plan.token.clone());
            app.set_pending_plan(PendingPlan::Sync(request));
            app.show_confirmation(
                plan_text(&plan),
                then,
                Some(plan.token),
                Some(plan.expires_at),
                Some(plan.action),
            );
        }
        Ok(Gated::Completed(answer)) => {
            app.pending_plan = None;
            app.absorb_sync_result(answer);
        }
        Err(error) => {
            app.pending_plan = None;
            app.fail(error);
        }
    }
}

/// Applies a submit plan or completion answer.
fn absorb_submit(
    app: &mut App,
    request: SubmitRequest,
    result: Result<Gated<SubmitAnswer, SubmitRequest>, OpsError>,
) {
    match result {
        Ok(Gated::Plan(plan)) => absorb_submit_plan(app, request, plan),
        Ok(Gated::Completed(answer)) => {
            app.pending_plan = None;
            app.status = adapter::submit_status(&answer);
            app.overlay = Overlay::None;
        }
        Err(error) => {
            app.pending_plan = None;
            app.fail(error);
        }
    }
}

/// Installs a validated submit plan into the modal or confirmation overlay.
fn absorb_submit_plan(app: &mut App, request: SubmitRequest, plan: Plan<SubmitRequest>) {
    if plan.request.run_id.is_none() || plan.run_id.as_deref() != plan.request.run_id.as_deref() {
        app.pending_plan = None;
        app.fail(OpsError::refused(
            "submit preview did not resolve a coordinated run id; request a fresh preview",
        ));
        return;
    }
    // The confirming effect carries what was planned: the inline
    // TOML when that is what was sent, the page-field label
    // otherwise.
    let manifest = match (&request.manifest, app.submit_text_mode) {
        (ManifestInput::Text(text), true) => text.clone(),
        _ => BROWSER_MANIFEST.to_owned(),
    };
    let then = Effect::Submit {
        manifest,
        token: request.idempotency_token.clone(),
        on: request.on,
        plan: false,
    };
    let preview = plan_text(&plan);
    let token = plan.token.clone();
    let expires_at = plan.expires_at;
    let mut request = plan.request.clone();
    request.plan_only = false;
    request.plan_token = Some(token.clone());
    app.set_pending_plan(PendingPlan::Submit(request));
    app.show_submit_plan(
        preview.lines().map(ToOwned::to_owned).collect(),
        Some(token.clone()),
        Some(expires_at),
    );
    if matches!(app.overlay, Overlay::Submit) {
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

/// Applies watch lifecycle answers, returning unhandled variants.
fn absorb_watch_answer(app: &mut App, answer: BrowserAnswer) -> Option<BrowserAnswer> {
    match answer {
        BrowserAnswer::WatchStart { request, result } => absorb_watch_start(app, request, result),
        BrowserAnswer::WatchStartUnavailable(error) => {
            app.pending_plan = None;
            app.fail(error);
        }
        BrowserAnswer::WatchHeartbeat(result) => absorb_watch_heartbeat(app, result),
        BrowserAnswer::WatchStatus(result) => absorb_watch_status_result(app, result),
        BrowserAnswer::WatchStop(result) => absorb_watch_stop(app, result),
        other => return Some(other),
    }
    None
}

/// Applies a watch start plan, started admission, or failure.
fn absorb_watch_start(
    app: &mut App,
    request: WatchStartRequest,
    result: Result<WatchStartAnswer, OpsError>,
) {
    match result {
        Ok(WatchStartAnswer::Planned {
            plan_token,
            expires_at,
            summary,
            request: planned,
        }) => absorb_watch_planned(app, &request, plan_token, expires_at, &summary, planned),
        Ok(WatchStartAnswer::Started(started)) => absorb_watch_started(app, request, started),
        Err(error) => {
            app.pending_plan = None;
            app.fail(error);
        }
    }
}

/// Validates and stores a planned watch start confirmation.
fn absorb_watch_planned(
    app: &mut App,
    request: &WatchStartRequest,
    plan_token: String,
    expires_at: u64,
    summary: &str,
    planned: WatchStartRequest,
) {
    if let Err(error) = validate_planned_watch(request, &planned) {
        app.pending_plan = None;
        app.fail(error);
        return;
    }
    let then = watch_plan_then(&planned.spec);
    let mut canonical = planned;
    canonical.plan_only = false;
    canonical.plan_token = Some(plan_token.clone());
    app.watch_control_id = Some(canonical.control_id.clone());
    let run = match &canonical.spec {
        WatchSpec::Gang(spec) => spec
            .run_id
            .as_ref()
            .map_or_else(String::new, |run_id| format!("\nrun {}", run_id.as_str())),
        WatchSpec::Sync(_) => String::new(),
    };
    app.set_pending_plan(PendingPlan::Watch(canonical));
    app.show_confirmation(
        format!("{summary}{run}\n\nplan token {plan_token}"),
        then,
        Some(plan_token),
        Some(expires_at),
        Some("watch".to_owned()),
    );
}

/// Checks that a planned watch reply matches the requested kind and gang run.
fn validate_planned_watch(
    request: &WatchStartRequest,
    planned: &WatchStartRequest,
) -> Result<(), OpsError> {
    if request.spec.kind() != planned.spec.kind() {
        return Err(plans::stale_plan_error("watch"));
    }
    if let WatchSpec::Gang(spec) = &planned.spec {
        let Some(snapshot) = planned.snapshot.as_ref() else {
            return Err(OpsError::refused(
                "gang watch plan omitted its run snapshot",
            ));
        };
        execute::validate_gang_watch_snapshot(spec, snapshot, None)?;
        if let WatchSpec::Gang(requested) = &request.spec
            && requested.run_id.is_some()
            && requested.run_id != spec.run_id
        {
            return Err(plans::stale_plan_error("watch"));
        }
    }
    Ok(())
}

/// Builds the confirming effect for a planned watch specification.
fn watch_plan_then(spec: &WatchSpec) -> Effect {
    match spec {
        WatchSpec::Sync(spec) => Effect::WatchStart {
            profile: spec.profile.clone(),
            on: spec.on.clone(),
            plan: false,
        },
        WatchSpec::Gang(spec) => Effect::WatchGangStart {
            gang_id: spec.gang_id.clone(),
            run_id: spec
                .run_id
                .as_ref()
                .map(|run_id| run_id.as_str().to_owned()),
            on: spec.on.clone(),
            plan: false,
        },
    }
}

/// Applies an admitted watch start reply when its kind and snapshot match.
fn absorb_watch_started(app: &mut App, request: WatchStartRequest, started: WatchStarted) {
    if !valid_started_watch(&request, &started) {
        app.pending_plan = None;
        app.fail(plans::stale_plan_error("watch"));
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
        adapter::watch_lifecycle_text(started.lifecycle).to_owned(),
    );
    app.status = started.summary;
    if let Some(run_id) = &app.watch_run_id {
        let _ = Write::write_fmt(&mut app.status, format_args!(" · run {run_id}"));
    }
}

/// Returns whether a started watch reply matches the approved request.
fn valid_started_watch(request: &WatchStartRequest, started: &WatchStarted) -> bool {
    if started.kind != request.spec.kind() {
        return false;
    }
    match &request.spec {
        WatchSpec::Gang(spec) => started.snapshot.as_ref().is_some_and(|snapshot| {
            execute::validate_gang_watch_snapshot(spec, snapshot, request.snapshot.as_ref()).is_ok()
        }),
        WatchSpec::Sync(_) => started.snapshot.is_none(),
    }
}

/// Applies a watch heartbeat answer.
fn absorb_watch_heartbeat(app: &mut App, result: Result<WatchHeartbeat, OpsError>) {
    match result {
        Ok(answer) => {
            if app.watch_operation.as_deref() != Some(answer.operation_id.as_str()) {
                return;
            }
            app.watch_lifecycle = Some(answer.lifecycle);
            app.status = format!(
                "watch heartbeat: {}{} ({}s lease)",
                adapter::watch_lifecycle_text(answer.lifecycle),
                app.watch_run_id
                    .as_deref()
                    .map_or_else(String::new, |run_id| format!(" · run {run_id}")),
                answer.lease_secs
            );
        }
        Err(error) => app.fail(error),
    }
}

/// Applies a watch status answer or reports its failure.
fn absorb_watch_status_result(app: &mut App, result: Result<WatchStatus, OpsError>) {
    match result {
        Ok(status) => absorb_watch_status(app, status),
        Err(error) => app.fail(error),
    }
}

/// Applies a watch stop answer.
fn absorb_watch_stop(app: &mut App, result: Result<WatchStopped, OpsError>) {
    match result {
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
                adapter::watch_lifecycle_text(stopped.lifecycle).to_owned(),
            );
            app.status = stopped.summary;
        }
        Err(error) => app.fail(error),
    }
}

/// Applies plan-listing and plan-revocation answers.
fn absorb_plan_answer(app: &mut App, answer: BrowserAnswer) {
    match answer {
        BrowserAnswer::Plans(result) => match result {
            Ok(plans) => app.config_plans = plans,
            Err(error) => app.fail(error),
        },
        BrowserAnswer::RevokePlan { result, plans } => {
            absorb_status_or_fail(app, result);
            if let Ok(plans) = plans {
                app.config_plans = plans;
            }
        }
        _ => {}
    }
}

/// Applies a run answer, including any confirmation request.
///
/// Shared by the first call and the confirming one, because they answer with
/// the same two shapes and a browser that handled only one of them would drop
/// either the results or the plan.
fn absorb_run(
    app: &mut App,
    answer: Result<RunAnswer, OpsError>,
    outcomes: &[HostResult],
    host_set: String,
    command: Vec<String>,
    cwd: Option<String>,
    env: Vec<String>,
) {
    match answer {
        Ok(RunAnswer::Rows(results)) => app.absorb_run_rows(results, outcomes),
        Ok(RunAnswer::NeedsConfirmation {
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
