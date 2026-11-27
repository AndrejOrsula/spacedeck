//! Runs one effect through `FleetOps` and describes its answer.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::Future;
use std::ops::ControlFlow;
use std::rc::Rc;

use spacedeck_tui::{Effect, FleetOps};
use wasm_bindgen::JsCast;
use wasm_bindgen::closure::Closure;
#[cfg(target_arch = "wasm32")]
use web_sys::HtmlTextAreaElement;
use web_sys::Window;

use super::{WATCH_CLEANUP_TIMEOUT_MS, WATCH_START_TIMEOUT_MS};
use crate::page::browser_watch_control_id;
use crate::plans;
use crate::plans::PendingPlans;
use crate::requests::{SelectionFlags, SelectionSnapshot};
use futures::channel::oneshot;
use futures::future;
use futures::future::Either;
use spacedeck::contract::HostResult;
use spacedeck::env::SecretEnvironment;
use spacedeck::launch;
use spacedeck::run::RunId;
use spacedeck::session::Backend;
use spacedeck::telemetry::HostSample;
use spacedeck_tui::ops::{
    CancelAnswer, CancelRequest, CapacityRow, CheckRow, Counted, GangWatchSnapshot, GangWatchSpec,
    Gated, HistoryRow, JobDetail, JobListing, LedgerRow, LogChunk, ManifestInput, OpsError,
    PlanRow, ResumeAnswer, ResumeRequest, RunAnswer, SessionListing, SubmitAnswer, SubmitRequest,
    SyncAnswer, SyncRequest, SyncRow, SyncWatchSpec, Trends, WakeAnswer, WakeRequest,
    WatchControlRequest, WatchHeartbeat, WatchSpec, WatchStartAnswer, WatchStartRequest,
    WatchStatus, WatchStopped,
};

/// Every answer produced by the browser executor. The request identity is held
/// outside this enum, so no result can accidentally be applied to a new row.
pub(super) enum BrowserAnswer {
    Fleet(Result<Vec<HostSample>, OpsError>, Trends),
    Jobs(Result<JobListing, OpsError>),
    Logs {
        job: String,
        result: Result<LogChunk, OpsError>,
    },
    Sessions(Result<SessionListing, OpsError>),
    Peek {
        host: String,
        session: String,
        backend: Backend,
        result: Result<String, OpsError>,
    },
    Run {
        result: Result<RunAnswer, OpsError>,
        /// The hosts that did not run, taken from the source with the answer.
        outcomes: Vec<HostResult>,
        host_set: String,
        command: Vec<String>,
        cwd: Option<String>,
        env: Vec<String>,
    },
    Cancel {
        result: Result<CancelAnswer, OpsError>,
    },
    Ping(Result<String, OpsError>),
    FreeSlots(Result<BTreeMap<String, CapacityRow>, OpsError>),
    IdleGpus(Result<BTreeMap<String, usize>, OpsError>),
    Wake {
        result: Result<WakeAnswer, OpsError>,
    },
    Ledger(Result<Counted<LedgerRow>, OpsError>),
    Checks(Result<Vec<CheckRow>, OpsError>),
    HostDetail {
        host: String,
        result: Result<Vec<(String, String)>, OpsError>,
    },
    JobDetail(Result<JobDetail, OpsError>),
    History(Result<Counted<HistoryRow>, OpsError>),
    Sync {
        request: SyncRequest,
        result: Result<Gated<SyncAnswer, SyncRequest>, OpsError>,
    },
    WatchStart {
        request: WatchStartRequest,
        result: Result<WatchStartAnswer, OpsError>,
    },
    WatchStartUnavailable(OpsError),
    WatchHeartbeat(Result<WatchHeartbeat, OpsError>),
    WatchStatus(Result<WatchStatus, OpsError>),
    WatchStop(Result<WatchStopped, OpsError>),
    Submit {
        request: SubmitRequest,
        result: Result<Gated<SubmitAnswer, SubmitRequest>, OpsError>,
    },
    Resume {
        result: Result<Gated<ResumeAnswer, ResumeRequest>, OpsError>,
    },
    Plans(Result<Vec<PlanRow>, OpsError>),
    RevokePlan {
        result: Result<String, OpsError>,
        plans: Result<Vec<PlanRow>, OpsError>,
    },
    Profiles(Result<Vec<SyncRow>, OpsError>),
}

/// Cancels its browser timer on every exit, including when the operation wins.
struct BrowserTimer {
    window: Window,
    id: i32,
    _callback: Closure<dyn FnMut()>,
}

impl BrowserTimer {
    /// Starts the timeout and returns the receiver that becomes ready when it fires.
    fn start(window: Window, timeout_ms: i32) -> Option<(Self, oneshot::Receiver<()>)> {
        let (send, receive) = oneshot::channel();
        let callback = Closure::once(move || {
            let _ = send.send(());
        });
        let id = window
            .set_timeout_with_callback_and_timeout_and_arguments_0(
                callback.as_ref().unchecked_ref(),
                timeout_ms,
            )
            .ok()?;
        let timer = Self {
            window,
            id,
            _callback: callback,
        };
        Some((timer, receive))
    }
}

impl Drop for BrowserTimer {
    fn drop(&mut self) {
        self.window.clear_timeout_with_handle(self.id);
    }
}

pub(super) async fn browser_timeout<F: Future>(future: F, timeout_ms: i32) -> Option<F::Output> {
    let (_timer, receive) =
        web_sys::window().and_then(|window| BrowserTimer::start(window, timeout_ms))?;
    before_deadline(future, receive).await
}

/// Returns the operation's value if it wins the race, including when both are ready.
async fn before_deadline<F: Future>(future: F, deadline: impl Future) -> Option<F::Output> {
    futures::pin_mut!(future, deadline);
    match future::select(future, deadline).await {
        Either::Left((answer, _)) => Some(answer),
        Either::Right(_) => None,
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

/// Dispatches one browser effect through the `FleetOps` interface.
pub(super) async fn execute_effect(
    ops: Rc<dyn FleetOps>,
    effect: Effect,
    context: EffectContext,
) -> BrowserAnswer {
    match execute_read_group(Rc::clone(&ops), &context, effect).await {
        Ok(answer) => answer,
        Err(effect) => match execute_action_group(ops, &context, effect).await {
            Ok(answer) => answer,
            Err(_) => BrowserAnswer::History(Err(OpsError::unsupported("browser effect"))),
        },
    }
}

/// Executes view, query, and catalog read effects, returning unhandled effects.
async fn execute_read_group(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    effect: Effect,
) -> Result<BrowserAnswer, Effect> {
    let effect = match execute_view_effect(Rc::clone(&ops), context, effect).await {
        Ok(answer) => return Ok(answer),
        Err(effect) => effect,
    };
    let effect = match execute_query_effect(Rc::clone(&ops), effect).await {
        Ok(answer) => return Ok(answer),
        Err(effect) => effect,
    };
    execute_catalog_effect(ops, effect).await
}

/// Executes host action, manifest, and watch effects, returning unhandled effects.
async fn execute_action_group(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    effect: Effect,
) -> Result<BrowserAnswer, Effect> {
    let effect = match execute_host_action_effect(Rc::clone(&ops), context, effect).await {
        Ok(answer) => return Ok(answer),
        Err(effect) => effect,
    };
    let effect = match execute_manifest_effect(Rc::clone(&ops), context, effect).await {
        Ok(answer) => return Ok(answer),
        Err(effect) => effect,
    };
    execute_watch_effect(ops, context, effect).await
}

/// Executes view-listing, log-tail, and session-peek effects.
async fn execute_view_effect(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    effect: Effect,
) -> Result<BrowserAnswer, Effect> {
    match effect {
        Effect::RefreshFleet => {
            let result = ops.fleet().await;
            let trends = ops.trends().await.unwrap_or_default();
            Ok(BrowserAnswer::Fleet(result, trends))
        }
        Effect::RefreshJobs => Ok(BrowserAnswer::Jobs(
            ops.jobs_with_diagnostics(context.all).await,
        )),
        Effect::FetchLogs => Ok(execute_logs(ops, context).await),
        Effect::RefreshSessions => Ok(BrowserAnswer::Sessions(
            ops.sessions_with_diagnostics().await,
        )),
        Effect::Peek {
            host,
            session,
            backend,
        } => {
            let result = ops.peek_for_backend(&host, &session, backend).await;
            Ok(BrowserAnswer::Peek {
                host,
                session,
                backend,
                result,
            })
        }
        other => Err(other),
    }
}

/// Executes host, job, ping, capacity, and history query effects.
async fn execute_query_effect(
    ops: Rc<dyn FleetOps>,
    effect: Effect,
) -> Result<BrowserAnswer, Effect> {
    match effect {
        Effect::Ping { host } => Ok(BrowserAnswer::Ping(ops.ping(&host).await)),
        Effect::FreeSlots => Ok(BrowserAnswer::FreeSlots(ops.free_slots().await)),
        Effect::IdleGpus => Ok(BrowserAnswer::IdleGpus(ops.idle_gpus().await)),
        Effect::HostDetail { host } => {
            let result = ops.host_detail(&host).await;
            Ok(BrowserAnswer::HostDetail { host, result })
        }
        Effect::JobDetail { job } => Ok(BrowserAnswer::JobDetail(ops.job_detail(&job).await)),
        Effect::History => Ok(BrowserAnswer::History(ops.history().await)),
        other => Err(other),
    }
}

/// Executes ledger, check, and plan-management query/revocation effects.
async fn execute_catalog_effect(
    ops: Rc<dyn FleetOps>,
    effect: Effect,
) -> Result<BrowserAnswer, Effect> {
    match effect {
        Effect::Ledger => Ok(BrowserAnswer::Ledger(ops.ledger().await)),
        Effect::Checks => Ok(BrowserAnswer::Checks(ops.checks().await)),
        Effect::Plans => Ok(BrowserAnswer::Plans(ops.plans().await)),
        Effect::RevokePlan { token } => {
            let result = ops.revoke_plan(&token).await;
            let plans = ops.plans().await;
            Ok(BrowserAnswer::RevokePlan { result, plans })
        }
        other => Err(other),
    }
}

/// Executes direct command run, cancel, and wake effects.
async fn execute_host_action_effect(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    effect: Effect,
) -> Result<BrowserAnswer, Effect> {
    match effect {
        Effect::Run {
            host_set,
            command,
            cwd,
            env,
        } => Ok(execute_run(ops, host_set, command, cwd, env, None).await),
        Effect::ConfirmRun {
            host_set,
            command,
            cwd,
            env,
            plan_token,
        } => Ok(execute_confirm_run(ops, context, host_set, command, cwd, env, plan_token).await),
        Effect::Cancel { job } => Ok(execute_cancel(ops, context, job).await),
        Effect::Wake { host } => Ok(execute_wake(ops, context, host).await),
        other => Err(other),
    }
}

/// Executes sync, submit, and resume effects.
async fn execute_manifest_effect(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    effect: Effect,
) -> Result<BrowserAnswer, Effect> {
    match effect {
        Effect::Sync { profile, on, plan } => {
            Ok(execute_sync(ops, context, profile, on, plan).await)
        }
        Effect::Submit {
            manifest,
            token,
            on,
            plan,
        } => Ok(execute_submit(ops, context, manifest, token, on, plan).await),
        Effect::Resume {
            manifest,
            run_id,
            on,
        } => Ok(execute_resume(ops, context, manifest, run_id, on).await),
        other => Err(other),
    }
}

/// Executes watch start and watch lifecycle control effects.
async fn execute_watch_effect(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    effect: Effect,
) -> Result<BrowserAnswer, Effect> {
    match effect {
        Effect::WatchStart { profile, on, plan } => {
            Ok(execute_watch_start(ops, context, profile, on, plan).await)
        }
        Effect::WatchGangStart {
            gang_id,
            run_id,
            on,
            plan,
        } => Ok(execute_watch_gang_start(ops, context, gang_id, run_id, on, plan).await),
        Effect::WatchHeartbeat => {
            Ok(execute_watch_control(ops, context, WatchControlAction::Heartbeat).await)
        }
        Effect::WatchStatus => {
            Ok(execute_watch_control(ops, context, WatchControlAction::Status).await)
        }
        Effect::WatchStop => {
            Ok(execute_watch_control(ops, context, WatchControlAction::Stop).await)
        }
        other => Err(other),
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
    let run_id = match run_id.map(RunId::parse).transpose() {
        Ok(run_id) => run_id,
        Err(error) => {
            return BrowserAnswer::WatchStartUnavailable(OpsError::refused(format!(
                "invalid coordinated run selector: {error}"
            )));
        }
    };
    execute_watch_start_spec(
        ops,
        context,
        WatchSpec::Gang(GangWatchSpec {
            gang_id,
            run_id,
            on,
            interval_secs: 2,
            grace_secs: launch::DEFAULT_KILL_GRACE_SECS,
        }),
        plan,
    )
    .await
}

async fn execute_logs(ops: Rc<dyn FleetOps>, context: &EffectContext) -> BrowserAnswer {
    let Some(job) = context.log_job.clone() else {
        return BrowserAnswer::Logs {
            job: String::new(),
            result: Err(OpsError::unsupported("no selected log job")),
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
    plan_token: Option<&str>,
) -> BrowserAnswer {
    let result = execute_run_request(
        ops.as_ref(),
        &host_set,
        &command,
        cwd.as_deref(),
        &env,
        plan_token,
    )
    .await;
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
    if let Err(error) = plans::take_run_plan(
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
    execute_run(ops, host_set, command, cwd, env, Some(&plan_token)).await
}

/// Runs a command, preserving inherited-environment operations for an empty
/// browser field and choosing the matching preview or confirmation operation.
async fn execute_run_request(
    ops: &dyn FleetOps,
    host_set: &str,
    command: &[String],
    cwd: Option<&str>,
    entries: &[String],
    plan_token: Option<&str>,
) -> Result<RunAnswer, OpsError> {
    let environment = if entries.is_empty() {
        None
    } else {
        Some(browser_environment(entries)?)
    };
    match (plan_token, environment) {
        (None, None) => ops.run(host_set, command, cwd, entries).await,
        (Some(token), None) => {
            ops.confirm_run_with_context(host_set, command, cwd, entries, token)
                .await
        }
        (None, Some(environment)) => {
            ops.run_with_explicit_environment(host_set, command, cwd, &environment)
                .await
        }
        (Some(token), Some(environment)) => {
            ops.confirm_run_with_explicit_environment(host_set, command, cwd, &environment, token)
                .await
        }
    }
}

/// Decodes the canonical private entries produced by the browser Run form.
/// Values never enter an error string or a public plan projection.
pub(super) fn browser_environment(entries: &[String]) -> Result<SecretEnvironment, OpsError> {
    let assignments: Vec<_> = entries
        .iter()
        .map(|entry| {
            entry
                .split_once('=')
                .map(|(name, value)| (name.to_owned(), value.to_owned()))
                .ok_or_else(|| OpsError::refused(spacedeck_tui::BROWSER_ENV_INVALID))
        })
        .collect::<Result<_, _>>()?;
    SecretEnvironment::new(assignments)
        .map_err(|_| OpsError::refused(spacedeck_tui::BROWSER_ENV_INVALID))
}

async fn execute_cancel(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    job: String,
) -> BrowserAnswer {
    let mut request = CancelRequest::new(job);
    match plans::take_cancel_plan(&context.pending, &request, &context.selection) {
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
) -> Result<WakeRequest, OpsError> {
    let mut request = WakeRequest::new(host);
    match plans::take_wake_plan(pending, &request, selection)? {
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
    let mut request = SyncRequest {
        profile,
        on,
        plan_only: plan,
        plan_token: None,
    };
    if !plan {
        match plans::take_sync_plan(&context.pending, &request, &context.selection) {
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
        WatchSpec::Sync(SyncWatchSpec { profile, on }),
        plan,
    )
    .await
}

/// Prepares a watch start request from the browser identity and any approved plan.
pub(super) fn prepare_watch_start_request(
    context: &EffectContext,
    spec: WatchSpec,
    plan: bool,
) -> ControlFlow<BrowserAnswer, WatchStartRequest> {
    let Some(control_id) = context
        .selection
        .watch_control_id
        .clone()
        .or_else(|| browser_watch_control_id().ok())
    else {
        return ControlFlow::Break(BrowserAnswer::WatchStartUnavailable(OpsError::unsupported(
            "browser watch identity is unavailable",
        )));
    };
    let mut request = WatchStartRequest {
        control_id,
        spec,
        plan_only: plan,
        plan_token: None,
        snapshot: None,
    };
    if plan {
        context.pending.borrow_mut().watch = None;
    } else {
        match plans::take_watch_plan(&context.pending, &request, &context.selection) {
            Ok(Some(planned)) => request = planned,
            Ok(None) => request.plan_only = true,
            Err(error) => {
                return ControlFlow::Break(BrowserAnswer::WatchStart {
                    request,
                    result: Err(error),
                });
            }
        }
    }
    ControlFlow::Continue(request)
}

/// Returns whether a watch start reply carries a mismatched kind or snapshot.
pub(super) fn invalid_started_watch(
    result: &Result<WatchStartAnswer, OpsError>,
    request: &WatchStartRequest,
) -> bool {
    match (result, &request.spec) {
        (Ok(WatchStartAnswer::Started(started)), spec) if started.kind != spec.kind() => true,
        (Ok(WatchStartAnswer::Started(started)), WatchSpec::Gang(spec)) => {
            started.snapshot.as_ref().is_none_or(|snapshot| {
                validate_gang_watch_snapshot(spec, snapshot, request.snapshot.as_ref()).is_err()
            })
        }
        // A sync watch has no run snapshot; one in its reply is malformed.
        (Ok(WatchStartAnswer::Started(started)), WatchSpec::Sync(_)) => started.snapshot.is_some(),
        _ => false,
    }
}

async fn execute_watch_start_spec(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    spec: WatchSpec,
    plan: bool,
) -> BrowserAnswer {
    match prepare_watch_start_request(context, spec, plan) {
        ControlFlow::Continue(request) => send_watch_start(ops, request).await,
        ControlFlow::Break(answer) => answer,
    }
}

/// Sends a prepared watch start and stops any mismatched admission before reporting it.
async fn send_watch_start(ops: Rc<dyn FleetOps>, request: WatchStartRequest) -> BrowserAnswer {
    let reply = browser_timeout(ops.watch_start(&request), WATCH_START_TIMEOUT_MS).await;
    let (result, cleanup) = watch_start_result(&request, reply);
    if let Some(control) = cleanup {
        let _ = browser_timeout(ops.watch_stop(&control), WATCH_CLEANUP_TIMEOUT_MS).await;
    }
    BrowserAnswer::WatchStart { request, result }
}

/// Validates a start reply and identifies any mismatched admission that needs stopping.
fn watch_start_result(
    request: &WatchStartRequest,
    reply: Option<Result<WatchStartAnswer, OpsError>>,
) -> (
    Result<WatchStartAnswer, OpsError>,
    Option<WatchControlRequest>,
) {
    let result = reply.unwrap_or_else(|| {
        Err(OpsError::refused(
            "watch start unconfirmed; any admitted watch will expire without heartbeats",
        ))
    });
    if let Ok(WatchStartAnswer::Started(started)) = &result
        && invalid_started_watch(&result, request)
    {
        // A mismatched admission may already own a server watch. Stop it
        // with the request's private control identity before refusing.
        let cleanup =
            WatchControlRequest::new(started.operation_id.clone(), request.control_id.clone()).ok();
        return (
            Err(OpsError::refused(
                "watch start returned an unexpected operation or run snapshot; request a fresh plan",
            )),
            cleanup,
        );
    }
    (result, None)
}

pub(super) fn validate_gang_watch_snapshot(
    spec: &GangWatchSpec,
    snapshot: &GangWatchSnapshot,
    expected: Option<&GangWatchSnapshot>,
) -> Result<(), OpsError> {
    if snapshot.manifest_id != spec.gang_id {
        return Err(OpsError::refused(
            "gang watch snapshot manifest changed; request a fresh plan",
        ));
    }
    if snapshot.run_id != spec.run_id {
        return Err(OpsError::refused(
            "gang watch snapshot did not match the selected coordinated run; request a fresh plan",
        ));
    }
    if expected.is_some_and(|expected| expected != snapshot) {
        return Err(OpsError::refused(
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

fn watch_control_error(action: WatchControlAction, error: OpsError) -> BrowserAnswer {
    match action {
        WatchControlAction::Heartbeat => BrowserAnswer::WatchHeartbeat(Err(error)),
        WatchControlAction::Status => BrowserAnswer::WatchStatus(Err(error)),
        WatchControlAction::Stop => BrowserAnswer::WatchStop(Err(error)),
    }
}

/// Builds a watch control request from the current selection's watch identity.
fn prepare_watch_control_request(context: &EffectContext) -> Result<WatchControlRequest, OpsError> {
    let Some(operation_id) = context.selection.watch_operation.clone() else {
        return Err(OpsError::unsupported("no backend watch is active"));
    };
    let Some(control_id) = context.selection.watch_control_id.clone() else {
        return Err(OpsError::unsupported(
            "backend watch control identity is unavailable",
        ));
    };
    WatchControlRequest::new(operation_id, control_id)
        .map_err(|error| OpsError::refused(error.to_string()))
}

/// Sends a watch heartbeat and falls back to watch status if heartbeat fails.
async fn execute_watch_heartbeat(
    ops: Rc<dyn FleetOps>,
    request: &WatchControlRequest,
) -> BrowserAnswer {
    match ops.watch_heartbeat(request).await {
        Ok(_) => BrowserAnswer::WatchStatus(ops.watch_status(request).await),
        Err(error) => match ops.watch_status(request).await {
            Ok(status) => BrowserAnswer::WatchStatus(Ok(status)),
            Err(_) => BrowserAnswer::WatchHeartbeat(Err(error)),
        },
    }
}

async fn execute_watch_control(
    ops: Rc<dyn FleetOps>,
    context: &EffectContext,
    action: WatchControlAction,
) -> BrowserAnswer {
    let request = match prepare_watch_control_request(context) {
        Ok(request) => request,
        Err(error) => return watch_control_error(action, error),
    };
    match action {
        WatchControlAction::Heartbeat => execute_watch_heartbeat(ops, &request).await,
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
            let request = SubmitRequest {
                manifest: ManifestInput::Text(String::new()),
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
    let mut request = SubmitRequest {
        manifest: ManifestInput::Text(manifest),
        idempotency_token: token,
        on,
        drain: context.submit_drain,
        plan_only: plan,
        plan_token: None,
        run_id: None,
        content_identity: None,
    };
    if !plan {
        match plans::take_submit_plan(&context.pending, &mut request, &context.selection) {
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
    let mut request = ResumeRequest::new(manifest);
    request.run_id = run_id;
    request.on = on;
    match plans::take_resume_plan(&context.pending, &request, &context.selection) {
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
pub(super) fn browser_manifest(manifest: &str, inline: bool) -> Result<String, OpsError> {
    manifest_text(manifest, inline, read_manifest_text)
}

/// Chooses the manifest text and refuses an empty input for the chosen mode.
#[cfg(any(test, target_arch = "wasm32"))]
fn manifest_text(
    manifest: &str,
    inline: bool,
    read_page: impl FnOnce() -> String,
) -> Result<String, OpsError> {
    if inline {
        return if manifest.trim().is_empty() {
            Err(OpsError::refused(
                "the inline manifest is empty: i to edit it",
            ))
        } else {
            Ok(manifest.to_owned())
        };
    }
    let text = read_page();
    if text.trim().is_empty() {
        // `Effect::Submit` carries a string because native callers carry a
        // selected path. A browser must never reinterpret that string as a
        // server filesystem path; only text explicitly present in this page's
        // control is admissible.
        Err(OpsError::refused(
            "enter manifest TOML in the browser manifest field or choose a file",
        ))
    } else {
        Ok(text)
    }
}

/// Reads the page's explicit manifest field, if one is present.
#[cfg(target_arch = "wasm32")]
fn read_manifest_text() -> String {
    web_sys::window()
        .and_then(|window| window.document())
        .and_then(|document| document.get_element_by_id("manifest-text"))
        .and_then(|element| element.dyn_into::<HtmlTextAreaElement>().ok())
        .map(|textarea| textarea.value())
        .unwrap_or_default()
}

#[cfg(not(target_arch = "wasm32"))]
pub(super) fn browser_manifest(manifest: &str, inline: bool) -> Result<String, OpsError> {
    if inline && !manifest.trim().is_empty() {
        return Ok(manifest.to_owned());
    }
    Err(OpsError::refused(
        "enter manifest TOML in the browser manifest field or choose a file",
    ))
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[allow(clippy::expect_used, clippy::panic)]
mod tests {
    use super::{before_deadline, manifest_text, watch_start_result};
    use futures::executor::block_on;
    use spacedeck_tui::ops::{
        OpsError, SyncWatchSpec, WatchControlId, WatchKind, WatchLifecycle, WatchSpec,
        WatchStartAnswer, WatchStartRequest, WatchStarted,
    };
    use std::future::{pending, ready};

    #[test]
    fn the_operation_wins_a_tie_and_a_fired_timer_bounds_pending_work() {
        assert_eq!(block_on(before_deadline(ready(7), ready(()))), Some(7));
        assert_eq!(
            block_on(before_deadline(ready(9), pending::<()>())),
            Some(9)
        );
        assert_eq!(block_on(before_deadline(pending::<i32>(), ready(()))), None);
    }

    #[test]
    fn manifest_input_comes_only_from_the_selected_source() {
        let read_page = || panic!("inline manifests must not read the page");
        assert_eq!(
            manifest_text("  inline\n", true, read_page).expect("inline text"),
            "  inline\n"
        );
        assert_eq!(
            manifest_text(" \n ", true, read_page)
                .expect_err("blank inline text is refused")
                .message,
            "the inline manifest is empty: i to edit it"
        );
        assert_eq!(
            manifest_text("/private/server", false, || "  page\n".to_owned()).expect("page text"),
            "  page\n"
        );
        assert_eq!(
            manifest_text("/private/server", false, || " \n ".to_owned())
                .expect_err("blank page text is refused")
                .message,
            "enter manifest TOML in the browser manifest field or choose a file"
        );
    }

    #[test]
    fn watch_start_preserves_replies_and_only_stops_identifiable_mismatches() {
        let request = WatchStartRequest {
            control_id: WatchControlId::try_new("browser-test-control").expect("valid controller"),
            spec: WatchSpec::Sync(SyncWatchSpec {
                profile: "code".to_owned(),
                on: None,
            }),
            plan_only: false,
            plan_token: None,
            snapshot: None,
        };
        let started = |id: &str, kind| {
            WatchStartAnswer::Started(WatchStarted {
                operation_id: id.to_owned(),
                kind,
                lifecycle: WatchLifecycle::Running,
                summary: "started".to_owned(),
                snapshot: None,
                lease_secs: 10,
            })
        };
        let accepted = started("admitted-watch", WatchKind::Sync);
        let (reply, cleanup) = watch_start_result(&request, Some(Ok(accepted.clone())));
        assert_eq!(reply.expect("matching reply is preserved"), accepted);
        assert!(cleanup.is_none());

        let refused = OpsError::refused("watch denied");
        let (reply, cleanup) = watch_start_result(&request, Some(Err(refused.clone())));
        assert_eq!(reply.expect_err("explicit refusal is preserved"), refused);
        assert!(cleanup.is_none());

        let (reply, cleanup) = watch_start_result(&request, None);
        assert_eq!(
            reply.expect_err("timeout is unconfirmed").message,
            "watch start unconfirmed; any admitted watch will expire without heartbeats"
        );
        assert!(cleanup.is_none());

        for (id, expected_stop) in [("wrong-kind-watch", Some("wrong-kind-watch")), ("", None)] {
            let (reply, cleanup) =
                watch_start_result(&request, Some(Ok(started(id, WatchKind::Gang))));
            assert_eq!(
                reply.expect_err("mismatched kind is refused").message,
                "watch start returned an unexpected operation or run snapshot; request a fresh plan"
            );
            assert_eq!(
                cleanup.as_ref().map(|stop| stop.operation_id.as_str()),
                expected_stop
            );
            if let Some(stop) = cleanup {
                assert_eq!(stop.control_id, request.control_id);
            }
        }
    }
}
