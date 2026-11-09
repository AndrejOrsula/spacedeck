//! Running one effect through the `FleetOps` seam, and the answers that produces.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use spacedeck_tui::{Effect, FleetOps};
use wasm_bindgen::JsCast;
use wasm_bindgen::closure::Closure;

use super::{WATCH_CLEANUP_TIMEOUT_MS, WATCH_START_TIMEOUT_MS};
use crate::page::browser_watch_control_id;
use crate::plans::{
    PendingPlans, take_cancel_plan, take_resume_plan, take_run_plan, take_submit_plan,
    take_sync_plan, take_wake_plan, take_watch_plan,
};
use crate::requests::{SelectionFlags, SelectionSnapshot};

/// Every answer produced by the browser executor. The request identity is held
/// outside this enum, so no result can accidentally be applied to a new row.
pub(super) enum BrowserAnswer {
    Fleet(
        Result<Vec<spacedeck::telemetry::HostSample>, spacedeck_tui::ops::OpsError>,
        spacedeck_tui::ops::Trends,
    ),
    Jobs(Result<spacedeck_tui::ops::JobListing, spacedeck_tui::ops::OpsError>),
    Logs {
        job: String,
        result: Result<spacedeck_tui::ops::LogChunk, spacedeck_tui::ops::OpsError>,
    },
    Sessions(
        Result<
            spacedeck_tui::ops::Listing<spacedeck_tui::ops::SessionRow>,
            spacedeck_tui::ops::OpsError,
        >,
    ),
    Peek {
        host: String,
        session: String,
        backend: spacedeck::session::Backend,
        result: Result<String, spacedeck_tui::ops::OpsError>,
    },
    Run {
        result: Result<spacedeck_tui::ops::RunAnswer, spacedeck_tui::ops::OpsError>,
        /// The hosts that did not run, taken from the source with the answer.
        outcomes: Vec<spacedeck::contract::HostResult>,
        host_set: String,
        command: Vec<String>,
        cwd: Option<String>,
        env: Vec<String>,
    },
    Cancel {
        result: Result<spacedeck_tui::ops::CancelAnswer, spacedeck_tui::ops::OpsError>,
    },
    Ping(Result<String, spacedeck_tui::ops::OpsError>),
    FreeSlots(
        Result<BTreeMap<String, spacedeck_tui::ops::CapacityRow>, spacedeck_tui::ops::OpsError>,
    ),
    IdleGpus(Result<BTreeMap<String, usize>, spacedeck_tui::ops::OpsError>),
    Wake {
        result: Result<spacedeck_tui::ops::WakeAnswer, spacedeck_tui::ops::OpsError>,
    },
    Ledger(
        Result<
            spacedeck_tui::ops::Counted<spacedeck_tui::ops::LedgerRow>,
            spacedeck_tui::ops::OpsError,
        >,
    ),
    Checks(Result<Vec<spacedeck_tui::ops::CheckRow>, spacedeck_tui::ops::OpsError>),
    HostDetail {
        host: String,
        result: Result<Vec<(String, String)>, spacedeck_tui::ops::OpsError>,
    },
    JobDetail(Result<spacedeck_tui::ops::JobDetail, spacedeck_tui::ops::OpsError>),
    History(
        Result<
            spacedeck_tui::ops::Counted<spacedeck_tui::ops::HistoryRow>,
            spacedeck_tui::ops::OpsError,
        >,
    ),
    Sync {
        request: spacedeck_tui::ops::SyncRequest,
        result: Result<
            spacedeck_tui::ops::Gated<
                spacedeck_tui::ops::SyncAnswer,
                spacedeck_tui::ops::SyncRequest,
            >,
            spacedeck_tui::ops::OpsError,
        >,
    },
    WatchStart {
        request: spacedeck_tui::ops::WatchStartRequest,
        result: Result<spacedeck_tui::ops::WatchStartAnswer, spacedeck_tui::ops::OpsError>,
    },
    WatchStartUnavailable(spacedeck_tui::ops::OpsError),
    WatchHeartbeat(Result<spacedeck_tui::ops::WatchHeartbeat, spacedeck_tui::ops::OpsError>),
    WatchStatus(Result<spacedeck_tui::ops::WatchStatus, spacedeck_tui::ops::OpsError>),
    WatchStop(Result<spacedeck_tui::ops::WatchStopped, spacedeck_tui::ops::OpsError>),
    Submit {
        request: spacedeck_tui::ops::SubmitRequest,
        result: Result<
            spacedeck_tui::ops::Gated<
                spacedeck_tui::ops::SubmitAnswer,
                spacedeck_tui::ops::SubmitRequest,
            >,
            spacedeck_tui::ops::OpsError,
        >,
    },
    Resume {
        result: Result<
            spacedeck_tui::ops::Gated<
                spacedeck_tui::ops::ResumeAnswer,
                spacedeck_tui::ops::ResumeRequest,
            >,
            spacedeck_tui::ops::OpsError,
        >,
    },
    Plans(Result<Vec<spacedeck_tui::ops::PlanRow>, spacedeck_tui::ops::OpsError>),
    RevokePlan {
        result: Result<String, spacedeck_tui::ops::OpsError>,
        plans: Result<Vec<spacedeck_tui::ops::PlanRow>, spacedeck_tui::ops::OpsError>,
    },
    Profiles(Result<Vec<spacedeck_tui::ops::SyncRow>, spacedeck_tui::ops::OpsError>),
}

/// Cancels its browser timer on every exit, including when the operation wins.
struct BrowserTimer {
    window: web_sys::Window,
    id: i32,
    _callback: Closure<dyn FnMut()>,
}

impl Drop for BrowserTimer {
    fn drop(&mut self) {
        self.window.clear_timeout_with_handle(self.id);
    }
}

pub(super) async fn browser_timeout<F: std::future::Future>(
    future: F,
    timeout_ms: i32,
) -> Option<F::Output> {
    let window = web_sys::window()?;
    let (send, receive) = futures::channel::oneshot::channel();
    let callback = Closure::once(move || {
        let _ = send.send(());
    });
    let id = window
        .set_timeout_with_callback_and_timeout_and_arguments_0(
            callback.as_ref().unchecked_ref(),
            timeout_ms,
        )
        .ok()?;
    let _timer = BrowserTimer {
        window,
        id,
        _callback: callback,
    };
    futures::pin_mut!(future, receive);
    match futures::future::select(future, receive).await {
        futures::future::Either::Left((answer, _)) => Some(answer),
        futures::future::Either::Right(_) => None,
    }
}

pub(super) struct EffectContext {
    pub(super) all: bool,
    pub(super) log_job: Option<String>,
    pub(super) log_offset: u64,
    pub(super) log_stderr: bool,
    pub(super) submit_drain: bool,
    pub(super) pending: Rc<RefCell<PendingPlans>>,
    pub(super) selection: SelectionSnapshot,
}

pub(super) async fn execute_effect(
    ops: Rc<dyn FleetOps>,
    effect: Effect,
    context: EffectContext,
) -> BrowserAnswer {
    match effect {
        Effect::RefreshFleet => {
            let result = ops.fleet().await;
            let trends = ops.trends().await.unwrap_or_default();
            BrowserAnswer::Fleet(result, trends)
        }
        Effect::RefreshJobs => BrowserAnswer::Jobs(ops.jobs_with_diagnostics(context.all).await),
        Effect::FetchLogs => execute_logs(ops, &context).await,
        Effect::RefreshSessions => BrowserAnswer::Sessions(ops.sessions().await),
        Effect::Peek {
            host,
            session,
            backend,
        } => {
            let result = ops.peek_for_backend(&host, &session, backend).await;
            BrowserAnswer::Peek {
                host,
                session,
                backend,
                result,
            }
        }
        Effect::Run {
            host_set,
            command,
            cwd,
            env,
        } => execute_run(ops, host_set, command, cwd, env).await,
        Effect::ConfirmRun {
            host_set,
            command,
            cwd,
            env,
            plan_token,
        } => execute_confirm_run(ops, &context, host_set, command, cwd, env, plan_token).await,
        Effect::Cancel { job } => execute_cancel(ops, &context, job).await,
        Effect::Ping { host } => BrowserAnswer::Ping(ops.ping(&host).await),
        Effect::FreeSlots => BrowserAnswer::FreeSlots(ops.free_slots().await),
        Effect::IdleGpus => BrowserAnswer::IdleGpus(ops.idle_gpus().await),
        Effect::Wake { host } => execute_wake(ops, &context, host).await,
        Effect::Ledger => BrowserAnswer::Ledger(ops.ledger().await),
        Effect::Checks => BrowserAnswer::Checks(ops.checks().await),
        Effect::HostDetail { host } => {
            let result = ops.host_detail(&host).await;
            BrowserAnswer::HostDetail { host, result }
        }
        Effect::JobDetail { job } => BrowserAnswer::JobDetail(ops.job_detail(&job).await),
        Effect::History => BrowserAnswer::History(ops.history().await),
        Effect::Sync { profile, on, plan } => execute_sync(ops, &context, profile, on, plan).await,
        Effect::WatchStart { profile, on, plan } => {
            execute_watch_start(ops, &context, profile, on, plan).await
        }
        Effect::WatchGangStart {
            gang_id,
            run_id,
            on,
            plan,
        } => execute_watch_gang_start(ops, &context, gang_id, run_id, on, plan).await,
        Effect::WatchHeartbeat => {
            execute_watch_control(ops, &context, WatchControlAction::Heartbeat).await
        }
        Effect::WatchStatus => {
            execute_watch_control(ops, &context, WatchControlAction::Status).await
        }
        Effect::WatchStop => execute_watch_control(ops, &context, WatchControlAction::Stop).await,
        Effect::Submit {
            manifest,
            token,
            on,
            plan,
        } => execute_submit(ops, &context, manifest, token, on, plan).await,
        Effect::Resume {
            manifest,
            run_id,
            on,
        } => execute_resume(ops, &context, manifest, run_id, on).await,
        Effect::Plans => BrowserAnswer::Plans(ops.plans().await),
        Effect::RevokePlan { token } => {
            let result = ops.revoke_plan(&token).await;
            let plans = ops.plans().await;
            BrowserAnswer::RevokePlan { result, plans }
        }
        Effect::None
        | Effect::Quit
        | Effect::Exec { .. }
        | Effect::Confirm { .. }
        | Effect::Yank(_)
        | Effect::ProposeHost { .. }
        | Effect::WriteHost { .. } => BrowserAnswer::History(Err(
            spacedeck_tui::ops::OpsError::unsupported("browser effect"),
        )),
    }
}

async fn execute_watch_gang_start(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    gang_id: String,
    run_id: Option<String>,
    on: String,
    plan: bool,
) -> BrowserAnswer {
    let run_id = match run_id.map(spacedeck::run::RunId::parse).transpose() {
        Ok(run_id) => run_id,
        Err(error) => {
            return BrowserAnswer::WatchStartUnavailable(spacedeck_tui::ops::OpsError::refused(
                format!("invalid coordinated run selector: {error}"),
            ));
        }
    };
    execute_watch_start_spec(
        ops,
        context,
        spacedeck_tui::ops::WatchSpec::Gang(spacedeck_tui::ops::GangWatchSpec {
            gang_id,
            run_id,
            on,
            interval_secs: 2,
            grace_secs: spacedeck::launch::DEFAULT_KILL_GRACE_SECS,
        }),
        plan,
    )
    .await
}

async fn execute_logs(ops: Rc<dyn FleetOps>, context: &EffectContext) -> BrowserAnswer {
    let Some(job) = context.log_job.clone() else {
        return BrowserAnswer::Logs {
            job: String::new(),
            result: Err(spacedeck_tui::ops::OpsError::unsupported(
                "no selected log job",
            )),
        };
    };
    let result = ops.logs(&job, context.log_offset, context.log_stderr).await;
    BrowserAnswer::Logs { job, result }
}

async fn execute_run(
    ops: Rc<dyn FleetOps>,
    host_set: String,
    command: Vec<String>,
    cwd: Option<String>,
    env: Vec<String>,
) -> BrowserAnswer {
    let result = if env.is_empty() {
        ops.run(&host_set, &command, cwd.as_deref(), &env).await
    } else {
        match browser_environment(&env) {
            Ok(environment) => {
                ops.run_with_explicit_environment(&host_set, &command, cwd.as_deref(), &environment)
                    .await
            }
            Err(error) => Err(error),
        }
    };
    BrowserAnswer::Run {
        result,
        outcomes: ops.take_run_outcomes(),
        host_set,
        command,
        cwd,
        env,
    }
}

async fn execute_confirm_run(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    host_set: String,
    command: Vec<String>,
    cwd: Option<String>,
    env: Vec<String>,
    plan_token: String,
) -> BrowserAnswer {
    if let Err(error) = take_run_plan(
        &context.pending,
        &host_set,
        &command,
        cwd.as_deref(),
        &env,
        &plan_token,
        &context.selection,
    ) {
        return BrowserAnswer::Run {
            result: Err(error),
            outcomes: Vec::new(),
            host_set,
            command,
            cwd,
            env,
        };
    }
    let result = if env.is_empty() {
        ops.confirm_run_with_context(&host_set, &command, cwd.as_deref(), &env, &plan_token)
            .await
    } else {
        match browser_environment(&env) {
            Ok(environment) => {
                ops.confirm_run_with_explicit_environment(
                    &host_set,
                    &command,
                    cwd.as_deref(),
                    &environment,
                    &plan_token,
                )
                .await
            }
            Err(error) => Err(error),
        }
    };
    BrowserAnswer::Run {
        result,
        outcomes: ops.take_run_outcomes(),
        host_set,
        command,
        cwd,
        env,
    }
}

/// Decodes the canonical private entries produced by the browser Run form.
/// Values never enter an error string or a public plan projection.
pub(super) fn browser_environment(
    entries: &[String],
) -> Result<spacedeck::env::SecretEnvironment, spacedeck_tui::ops::OpsError> {
    let assignments = entries
        .iter()
        .map(|entry| {
            entry
                .split_once('=')
                .map(|(name, value)| (name.to_owned(), value.to_owned()))
                .ok_or_else(|| {
                    spacedeck_tui::ops::OpsError::refused(spacedeck_tui::BROWSER_ENV_INVALID)
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    spacedeck::env::SecretEnvironment::new(assignments)
        .map_err(|_| spacedeck_tui::ops::OpsError::refused(spacedeck_tui::BROWSER_ENV_INVALID))
}

async fn execute_cancel(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    job: String,
) -> BrowserAnswer {
    let mut request = spacedeck_tui::ops::CancelRequest::new(job);
    match take_cancel_plan(&context.pending, &request, &context.selection) {
        Ok(Some(token)) => request.plan_token = Some(token),
        Ok(None) => {}
        Err(error) => return BrowserAnswer::Cancel { result: Err(error) },
    }
    let result = ops.cancel(&request).await;
    BrowserAnswer::Cancel { result }
}

async fn execute_wake(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    host: String,
) -> BrowserAnswer {
    let request = match wake_request(&context.pending, host, &context.selection) {
        Ok(request) => request,
        Err(error) => return BrowserAnswer::Wake { result: Err(error) },
    };
    let result = ops.wake(&request).await;
    BrowserAnswer::Wake { result }
}

/// The wake request `W` or its confirming `y` sends.
pub(super) fn wake_request(
    pending: &RefCell<PendingPlans>,
    host: String,
    selection: &SelectionSnapshot,
) -> Result<spacedeck_tui::ops::WakeRequest, spacedeck_tui::ops::OpsError> {
    let mut request = spacedeck_tui::ops::WakeRequest::new(host);
    match take_wake_plan(pending, &request, selection)? {
        Some(token) => request.plan_token = Some(token),
        // No approved plan: this is the plan request. `W` asks the server
        // first, as the terminal cockpit does, so the confirmation is the
        // server's plan — a host with no `mac` is refused before anything asks
        // "wake it?" — and a packet is only ever sent by the `y` that follows.
        None => request.plan_only = true,
    }
    Ok(request)
}

async fn execute_sync(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    profile: String,
    on: Option<String>,
    plan: bool,
) -> BrowserAnswer {
    let mut request = spacedeck_tui::ops::SyncRequest {
        profile,
        on,
        plan_only: plan,
        plan_token: None,
    };
    if !plan {
        match take_sync_plan(&context.pending, &request, &context.selection) {
            Ok(Some(token)) => request.plan_token = Some(token),
            Ok(None) => request.plan_only = true,
            Err(error) => {
                return BrowserAnswer::Sync {
                    request,
                    result: Err(error),
                };
            }
        }
    }
    let result = ops.sync(&request).await;
    BrowserAnswer::Sync { request, result }
}

async fn execute_watch_start(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    profile: String,
    on: Option<String>,
    plan: bool,
) -> BrowserAnswer {
    execute_watch_start_spec(
        ops,
        context,
        spacedeck_tui::ops::WatchSpec::Sync(spacedeck_tui::ops::SyncWatchSpec { profile, on }),
        plan,
    )
    .await
}

async fn execute_watch_start_spec(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    spec: spacedeck_tui::ops::WatchSpec,
    plan: bool,
) -> BrowserAnswer {
    let Some(control_id) = context
        .selection
        .watch_control_id
        .clone()
        .or_else(|| browser_watch_control_id().ok())
    else {
        return BrowserAnswer::WatchStartUnavailable(spacedeck_tui::ops::OpsError::unsupported(
            "browser watch identity is unavailable",
        ));
    };
    let mut request = spacedeck_tui::ops::WatchStartRequest {
        control_id,
        spec,
        plan_only: plan,
        plan_token: None,
        snapshot: None,
    };
    if plan {
        context.pending.borrow_mut().watch = None;
    } else {
        match take_watch_plan(&context.pending, &request, &context.selection) {
            Ok(Some(planned)) => request = planned,
            Ok(None) => request.plan_only = true,
            Err(error) => {
                return BrowserAnswer::WatchStart {
                    request,
                    result: Err(error),
                };
            }
        }
    }
    let mut result = browser_timeout(ops.watch_start(&request), WATCH_START_TIMEOUT_MS)
        .await
        .unwrap_or_else(|| {
            Err(spacedeck_tui::ops::OpsError::refused(
                "watch start unconfirmed; any admitted watch will expire without heartbeats",
            ))
        });
    let invalid_started_watch = match (&result, &request.spec) {
        (Ok(spacedeck_tui::ops::WatchStartAnswer::Started(started)), spec)
            if started.kind != spec.kind() =>
        {
            true
        }
        (
            Ok(spacedeck_tui::ops::WatchStartAnswer::Started(started)),
            spacedeck_tui::ops::WatchSpec::Gang(spec),
        ) => started.snapshot.as_ref().is_none_or(|snapshot| {
            validate_gang_watch_snapshot(spec, snapshot, request.snapshot.as_ref()).is_err()
        }),
        // A sync watch has no run snapshot; one in its reply is malformed.
        (
            Ok(spacedeck_tui::ops::WatchStartAnswer::Started(started)),
            spacedeck_tui::ops::WatchSpec::Sync(_),
        ) => started.snapshot.is_some(),
        _ => false,
    };
    if invalid_started_watch {
        if let Ok(spacedeck_tui::ops::WatchStartAnswer::Started(started)) = &result {
            // A mismatched admission may already own a server watch. Stop it
            // with the request's private control identity before refusing.
            if let Ok(control) = spacedeck_tui::ops::WatchControlRequest::new(
                started.operation_id.clone(),
                request.control_id.clone(),
            ) {
                let _ = browser_timeout(ops.watch_stop(&control), WATCH_CLEANUP_TIMEOUT_MS).await;
            }
        }
        result = Err(spacedeck_tui::ops::OpsError::refused(
            "watch start returned an unexpected operation or run snapshot; request a fresh plan",
        ));
    }
    BrowserAnswer::WatchStart { request, result }
}

pub(super) fn validate_gang_watch_snapshot(
    spec: &spacedeck_tui::ops::GangWatchSpec,
    snapshot: &spacedeck_tui::ops::GangWatchSnapshot,
    expected: Option<&spacedeck_tui::ops::GangWatchSnapshot>,
) -> Result<(), spacedeck_tui::ops::OpsError> {
    if snapshot.manifest_id != spec.gang_id {
        return Err(spacedeck_tui::ops::OpsError::refused(
            "gang watch snapshot manifest changed; request a fresh plan",
        ));
    }
    if snapshot.run_id != spec.run_id {
        return Err(spacedeck_tui::ops::OpsError::refused(
            "gang watch snapshot did not match the selected coordinated run; request a fresh plan",
        ));
    }
    if expected.is_some_and(|expected| expected != snapshot) {
        return Err(spacedeck_tui::ops::OpsError::refused(
            "gang watch snapshot changed after approval; request a fresh plan",
        ));
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum WatchControlAction {
    Heartbeat,
    Status,
    Stop,
}

fn watch_control_error(
    action: WatchControlAction,
    error: spacedeck_tui::ops::OpsError,
) -> BrowserAnswer {
    match action {
        WatchControlAction::Heartbeat => BrowserAnswer::WatchHeartbeat(Err(error)),
        WatchControlAction::Status => BrowserAnswer::WatchStatus(Err(error)),
        WatchControlAction::Stop => BrowserAnswer::WatchStop(Err(error)),
    }
}

async fn execute_watch_control(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    action: WatchControlAction,
) -> BrowserAnswer {
    let Some(operation_id) = context.selection.watch_operation.clone() else {
        return watch_control_error(
            action,
            spacedeck_tui::ops::OpsError::unsupported("no backend watch is active"),
        );
    };
    let Some(control_id) = context.selection.watch_control_id.clone() else {
        return watch_control_error(
            action,
            spacedeck_tui::ops::OpsError::unsupported(
                "backend watch control identity is unavailable",
            ),
        );
    };
    let request = match spacedeck_tui::ops::WatchControlRequest::new(operation_id, control_id) {
        Ok(request) => request,
        Err(error) => {
            return watch_control_error(
                action,
                spacedeck_tui::ops::OpsError::refused(error.to_string()),
            );
        }
    };
    match action {
        WatchControlAction::Heartbeat => match ops.watch_heartbeat(&request).await {
            Ok(_) => BrowserAnswer::WatchStatus(ops.watch_status(&request).await),
            Err(error) => match ops.watch_status(&request).await {
                Ok(status) => BrowserAnswer::WatchStatus(Ok(status)),
                Err(_) => BrowserAnswer::WatchHeartbeat(Err(error)),
            },
        },
        WatchControlAction::Status => BrowserAnswer::WatchStatus(ops.watch_status(&request).await),
        WatchControlAction::Stop => BrowserAnswer::WatchStop(ops.watch_stop(&request).await),
    }
}

async fn execute_submit(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    manifest: String,
    token: String,
    on: Option<String>,
    plan: bool,
) -> BrowserAnswer {
    // In the modal's inline mode the effect carries the TOML typed into the
    // grid; the selection the request was started from says which mode it was.
    let inline = context
        .selection
        .flags
        .contains(SelectionFlags::SUBMIT_TEXT_MODE);
    let manifest = match browser_manifest(&manifest, inline) {
        Ok(manifest) => manifest,
        Err(error) => {
            let request = spacedeck_tui::ops::SubmitRequest {
                manifest: spacedeck_tui::ops::ManifestInput::Text(String::new()),
                idempotency_token: token,
                on,
                drain: context.submit_drain,
                plan_only: plan,
                plan_token: None,
                run_id: None,
                content_identity: None,
            };
            return BrowserAnswer::Submit {
                request,
                result: Err(error),
            };
        }
    };
    let mut request = spacedeck_tui::ops::SubmitRequest {
        manifest: spacedeck_tui::ops::ManifestInput::Text(manifest),
        idempotency_token: token,
        on,
        drain: context.submit_drain,
        plan_only: plan,
        plan_token: None,
        run_id: None,
        content_identity: None,
    };
    if !plan {
        match take_submit_plan(&context.pending, &mut request, &context.selection) {
            Ok(Some(token)) => request.plan_token = Some(token),
            Ok(None) => request.plan_only = true,
            Err(error) => {
                return BrowserAnswer::Submit {
                    request,
                    result: Err(error),
                };
            }
        }
    }
    let result = ops.submit(&request).await;
    BrowserAnswer::Submit { request, result }
}

async fn execute_resume(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    manifest: String,
    run_id: Option<String>,
    on: Option<String>,
) -> BrowserAnswer {
    let mut request = spacedeck_tui::ops::ResumeRequest::new(manifest);
    request.run_id = run_id;
    request.on = on;
    match take_resume_plan(&context.pending, &request, &context.selection) {
        Ok(Some(token)) => request.plan_token = Some(token),
        Ok(None) => request.plan_only = true,
        Err(error) => {
            return BrowserAnswer::Resume { result: Err(error) };
        }
    }
    let result = ops.resume(&request).await;
    BrowserAnswer::Resume { result }
}

/// The manifest text a browser submits.
///
/// In the modal's inline mode the effect carries the TOML typed into the grid,
/// and that is what is sent: reading the page's text box instead planned a
/// manifest that was not the one on screen. Otherwise only the page's text box
/// (filled by typing or from a local file) is admissible — the effect's string
/// is then a picker label, and a browser must never treat one as a path.
#[cfg(target_arch = "wasm32")]
pub(super) fn browser_manifest(
    manifest: &str,
    inline: bool,
) -> Result<String, spacedeck_tui::ops::OpsError> {
    if inline {
        return if manifest.trim().is_empty() {
            Err(spacedeck_tui::ops::OpsError::refused(
                "the inline manifest is empty: i to edit it",
            ))
        } else {
            Ok(manifest.to_owned())
        };
    }
    let text = web_sys::window()
        .and_then(|window| window.document())
        .and_then(|document| document.get_element_by_id("manifest-text"))
        .and_then(|element| element.dyn_into::<web_sys::HtmlTextAreaElement>().ok())
        .map(|textarea| textarea.value())
        .unwrap_or_default();
    if text.trim().is_empty() {
        // `Effect::Submit` carries a string because native callers carry a
        // selected path. A browser must never reinterpret that string as a
        // server filesystem path; only text explicitly present in this page's
        // control is admissible.
        Err(spacedeck_tui::ops::OpsError::refused(
            "enter manifest TOML in the browser manifest field or choose a file",
        ))
    } else {
        Ok(text)
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub(super) fn browser_manifest(
    manifest: &str,
    inline: bool,
) -> Result<String, spacedeck_tui::ops::OpsError> {
    if inline && !manifest.trim().is_empty() {
        return Ok(manifest.to_owned());
    }
    Err(spacedeck_tui::ops::OpsError::refused(
        "enter manifest TOML in the browser manifest field or choose a file",
    ))
}
