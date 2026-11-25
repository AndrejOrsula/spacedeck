#[cfg(test)]
use crate::placement_for;
#[cfg(test)]
use crate::theme_for;
use crate::{
    App, Effect, ExecTarget, FleetOps, Key, LogChunk, Placement, RequestAccess, RequestCompletion,
    RequestKind, RequestTicket, View, adapter, ops, view,
};

#[cfg(feature = "native")]
use std::time::Instant;

#[cfg(feature = "native")]
use crate::app;
#[cfg(feature = "native")]
use crate::app::Overlay;
#[cfg(feature = "native")]
use crate::app::PendingPlan;
#[cfg(feature = "native")]
use crate::app::RevokeRetries;
#[cfg(feature = "native")]
use crate::ops::CancelAnswer;
#[cfg(feature = "native")]
use crate::ops::CancelRequest;
#[cfg(feature = "native")]
use crate::ops::CapacityRow;
#[cfg(feature = "native")]
use crate::ops::CheckRow;
#[cfg(feature = "native")]
use crate::ops::Counted;
#[cfg(feature = "native")]
use crate::ops::GangWatchSpec;
#[cfg(feature = "native")]
use crate::ops::Gated;
#[cfg(feature = "native")]
use crate::ops::HistoryRow;
#[cfg(feature = "native")]
use crate::ops::JobListing;
#[cfg(feature = "native")]
use crate::ops::LedgerRow;
#[cfg(feature = "native")]
use crate::ops::ManifestInput;
#[cfg(feature = "native")]
use crate::ops::OpsError;
#[cfg(feature = "native")]
use crate::ops::OpsErrorKind;
#[cfg(feature = "native")]
use crate::ops::PlanRow;
#[cfg(feature = "native")]
use crate::ops::ResumeAnswer;
#[cfg(feature = "native")]
use crate::ops::ResumeRequest;
#[cfg(feature = "native")]
use crate::ops::RunAnswer;
#[cfg(feature = "native")]
use crate::ops::SessionListing;
#[cfg(feature = "native")]
use crate::ops::SubmitAnswer;
#[cfg(feature = "native")]
use crate::ops::SubmitRequest;
#[cfg(feature = "native")]
use crate::ops::SyncAnswer;
#[cfg(feature = "native")]
use crate::ops::SyncRequest;
#[cfg(feature = "native")]
use crate::ops::SyncWatchSpec;
#[cfg(feature = "native")]
use crate::ops::Trends;
#[cfg(feature = "native")]
use crate::ops::WakeAnswer;
#[cfg(feature = "native")]
use crate::ops::WakeRequest;
#[cfg(feature = "native")]
use crate::ops::WatchControlId;
#[cfg(feature = "native")]
use crate::ops::WatchControlRequest;
#[cfg(feature = "native")]
use crate::ops::WatchHeartbeat;
#[cfg(feature = "native")]
use crate::ops::WatchKind;
#[cfg(feature = "native")]
use crate::ops::WatchLifecycle;
#[cfg(feature = "native")]
use crate::ops::WatchSpec;
#[cfg(feature = "native")]
use crate::ops::WatchStartAnswer;
#[cfg(feature = "native")]
use crate::ops::WatchStartRequest;
#[cfg(feature = "native")]
use crate::ops::WatchStarted;
#[cfg(feature = "native")]
use crate::ops::WatchStatus;
#[cfg(feature = "native")]
use crate::ops::WatchStopped;
#[cfg(feature = "native")]
use base64::engine::general_purpose;
#[cfg(feature = "native")]
use ratatui::backend::CrosstermBackend;
#[cfg(feature = "native")]
use ratatui::crossterm::cursor::Show;
#[cfg(feature = "native")]
use ratatui::crossterm::event;
#[cfg(feature = "native")]
use ratatui::crossterm::event::Event;
#[cfg(feature = "native")]
use ratatui::crossterm::event::KeyCode;
#[cfg(feature = "native")]
use ratatui::crossterm::event::KeyEvent;
#[cfg(feature = "native")]
use ratatui::crossterm::event::KeyEventKind;
#[cfg(feature = "native")]
use ratatui::crossterm::event::KeyModifiers;
#[cfg(feature = "native")]
use ratatui::crossterm::execute;
#[cfg(feature = "native")]
use ratatui::crossterm::terminal;
#[cfg(feature = "native")]
use ratatui::crossterm::terminal::EnterAlternateScreen;
#[cfg(feature = "native")]
use ratatui::crossterm::terminal::LeaveAlternateScreen;
#[cfg(feature = "native")]
use spacedeck::audit::AuditLog;
#[cfg(feature = "native")]
use spacedeck::contract::HostResult;
#[cfg(feature = "native")]
use spacedeck::inventory::Theme;
#[cfg(feature = "native")]
use spacedeck::launch;
#[cfg(feature = "native")]
use spacedeck::manifest;
#[cfg(feature = "native")]
use spacedeck::manifest::JobPreview;
#[cfg(feature = "native")]
use spacedeck::ops as spacedeck_ops;
#[cfg(feature = "native")]
use spacedeck::run::RunId;
#[cfg(feature = "native")]
use spacedeck::session::Backend;
#[cfg(feature = "native")]
use spacedeck::statedir;
#[cfg(feature = "native")]
use spacedeck::telemetry::HostSample;
#[cfg(feature = "native")]
use std::collections::BTreeMap;
#[cfg(feature = "native")]
use std::collections::VecDeque;
#[cfg(feature = "native")]
use std::env;
#[cfg(feature = "native")]
use std::error;
#[cfg(feature = "native")]
use std::future;
use std::io;
#[cfg(feature = "native")]
use std::io::Stdout;
#[cfg(feature = "native")]
use std::mem;
#[cfg(feature = "native")]
use std::mem::ManuallyDrop;
#[cfg(feature = "native")]
use std::panic;
#[cfg(feature = "native")]
use std::path::Path;
#[cfg(feature = "native")]
use std::path::PathBuf;
#[cfg(feature = "native")]
use std::process::ExitStatus;
#[cfg(feature = "native")]
use std::sync::Arc;
#[cfg(feature = "native")]
use std::sync::Mutex;
#[cfg(feature = "native")]
use std::sync::PoisonError;
#[cfg(feature = "native")]
use std::sync::TryLockError;
#[cfg(feature = "native")]
use std::sync::atomic;
#[cfg(feature = "native")]
use std::sync::atomic::AtomicBool;
#[cfg(feature = "native")]
use std::thread;
#[cfg(feature = "native")]
use std::time;
#[cfg(feature = "native")]
use std::time::Duration;
#[cfg(feature = "native")]
use std::time::SystemTime;
#[cfg(unix)]
use tokio::signal::unix::Signal;
#[cfg(feature = "native")]
use tokio::sync::mpsc;
#[cfg(feature = "native")]
use tokio::sync::mpsc::UnboundedReceiver;
#[cfg(feature = "native")]
use tokio::sync::mpsc::UnboundedSender;
#[cfg(feature = "native")]
use tokio::time as tokio_time;

/// The cockpit's hold on the terminal: raw mode and the alternate screen, put
/// back whatever ends the run.
///
/// Taken right after raw mode is enabled, so a setup step that fails later
/// returns through `Drop`. The panic hook and the hand-over to a foreground
/// command call the same [`restore_terminal`], so there is one teardown.
#[cfg(feature = "native")]
struct TerminalGuard {
    armed: bool,
}

#[cfg(feature = "native")]
impl TerminalGuard {
    /// Enables raw mode and enters the alternate screen.
    fn enter() -> io::Result<Self> {
        Self::enter_with(|| execute!(io::stdout(), EnterAlternateScreen))
    }

    /// [`Self::enter`] with the step after raw mode supplied, so a test can
    /// fail it.
    fn enter_with(screen: impl FnOnce() -> io::Result<()>) -> io::Result<Self> {
        terminal::enable_raw_mode()?;
        let guard = Self { armed: true };
        screen()?;
        Ok(guard)
    }

    /// Restores the terminal now and reports what `Drop` would swallow.
    fn restore(mut self) -> io::Result<()> {
        self.armed = false;
        restore_terminal()
    }
}

#[cfg(feature = "native")]
impl Drop for TerminalGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = restore_terminal();
        }
    }
}

/// External stop signals the event loop turns into an orderly quit.
///
/// Registering them before raw mode is enabled avoids the default disposition
/// terminating the process while the terminal is held. Raw-mode Ctrl-C remains
/// a crossterm key event and follows its existing key handling path.
#[cfg(unix)]
struct TerminalSignals {
    interrupt: Signal,
    hangup: Signal,
    terminate: Signal,
}

#[cfg(not(unix))]
struct TerminalSignals;

impl TerminalSignals {
    /// Installs the platform signal listeners before taking the terminal.
    fn register() -> io::Result<Self> {
        #[cfg(unix)]
        {
            use tokio::signal::unix;
            use tokio::signal::unix::SignalKind;

            Ok(Self {
                interrupt: unix::signal(SignalKind::interrupt())?,
                hangup: unix::signal(SignalKind::hangup())?,
                terminate: unix::signal(SignalKind::terminate())?,
            })
        }
        #[cfg(not(unix))]
        {
            Ok(Self)
        }
    }
}

/// Leaves raw mode and the alternate screen and shows the cursor.
///
/// Each step runs whatever the one before it returned, so one failed write
/// cannot leave the others in place; the first failure is reported. Raw mode
/// goes first because it has the widest effect on the shell. `ratatui::restore`
/// is not used: it stops at the first failure and never shows the cursor.
#[cfg(feature = "native")]
fn restore_terminal() -> io::Result<()> {
    let raw = terminal::disable_raw_mode();
    let screen = execute!(io::stdout(), LeaveAlternateScreen);
    let cursor = execute!(io::stdout(), Show);
    raw.and(screen).and(cursor)
}

/// Restores the terminal before any panic is reported.
///
/// A panic leaves a shell in raw mode on the alternate screen with no cursor
/// exactly when the cockpit has just told the operator nothing, and the hook
/// runs even where nothing unwinds past the guard. The report follows the
/// restore, so the message lands on a usable screen.
#[cfg(feature = "native")]
fn restore_terminal_on_panic() {
    let report = panic::take_hook();
    panic::set_hook(Box::new(move |info| {
        let _ = restore_terminal();
        report(info);
    }));
}

/// Runs the cockpit until the operator leaves.
///
/// On Unix, this function registers Tokio listeners for SIGINT, SIGHUP and
/// SIGTERM. Tokio keeps each process signal handler installed after its
/// listener drops, including if a later registration or terminal setup fails.
/// Embedding applications must arrange their subsequent signal handling;
/// returning from this function does not restore the default handlers.
///
/// # Errors
///
/// Signal registration, terminal setup or teardown failures. Everything else —
/// an unreachable host, a job that vanished — becomes a status line rather than
/// an exit: a cockpit that quits because one machine rebooted is not a cockpit.
#[cfg(feature = "native")]
pub async fn run(
    ops: Box<dyn FleetOps>,
    placement: Placement,
    theme: Theme,
) -> Result<(), Box<dyn error::Error>> {
    let mut app = App::new(ops.sync_profiles());
    app.placement = placement;
    app.theme = theme;
    app.autoconfirm_max_hosts = ops.autoconfirm_max_hosts();
    app.inventory_is_readable = ops.reads_inventory();
    app.manifests = ops.manifests();
    app.config_sets = ops.config_sets();
    // The names the first sweep will answer for, so the first frame lists
    // the fleet as probing instead of as nothing for a whole connect timeout.
    app.expected_hosts = ops
        .config_hosts()
        .into_iter()
        .map(|host| host.name)
        .collect();
    // One nonce per cockpit, so a retry after a dropped connection within this
    // session is the same submission and a new cockpit is a new one.
    app.session_nonce = format!(
        "{:x}",
        SystemTime::now()
            .duration_since(time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs())
    );

    let signals = TerminalSignals::register()?;
    restore_terminal_on_panic();
    let guard = TerminalGuard::enter()?;
    let backend = CrosstermBackend::new(io::stdout());
    // `Terminal`'s drop shows the cursor and `eprintln!`s on failure, which
    // panics once a hangup has closed stderr too. The guard shows the cursor.
    let mut terminal = ManuallyDrop::new(ratatui::Terminal::new(backend)?);

    let result = event_loop(&mut terminal, &mut app, ops.as_ref(), signals).await;

    guard.restore()?;
    if app.quit_abandoned {
        // Said again where it survives the closed screen: the operator
        // confirmed the quit, but the terminal they return to should still
        // record that something may be running.
        eprintln!("{ABANDONED}");
    }
    result
}

/// What leaving a mutation mid-flight means, in the one sentence every way out
/// (ctrl-c, a confirmed `q`) uses.
#[cfg(feature = "native")]
const ABANDONED: &str = "spacedeck: abandoned an action in flight: whatever was started may \
                         still be running, and the audit log has no entry for it";

#[cfg(feature = "native")]
/// What an effect came back with, once its wait is over.
///
/// Every effect that talks to the fleet is split in two: `start` reads the
/// state, marks it, and returns a future that borrows nothing of it; `absorb`
/// takes the answer and folds it back in. The gap between them is where the
/// cockpit keeps drawing and reading keys. Before the split an effect held
/// `&mut App` for the whole of its await, and a `run` against a host that
/// hung was a cockpit that could not even change view.
///
/// The variants carry what they were asked about where it matters: the
/// operator may have moved to another job or session while the answer was on
/// its way, and splicing it into the wrong one renders a log that never
/// existed.
enum Answer {
    Fleet(
        Result<Vec<HostSample>, ops::OpsError>,
        /// The trend series per host, read after the sweep.
        Trends,
    ),
    Jobs(Result<JobListing, ops::OpsError>),
    Sessions(Result<SessionListing, ops::OpsError>),
    Logs {
        job: String,
        result: Result<LogChunk, ops::OpsError>,
    },
    Peek {
        host: String,
        session: String,
        backend: Backend,
        /// Started by the watch timer rather than by a key: dropped if the
        /// operator has since peeked at something else.
        refresh: bool,
        result: Result<String, ops::OpsError>,
    },
    Run {
        /// What came back: the answers, or the face's gate holding the call.
        result: Result<RunAnswer, ops::OpsError>,
        /// The expression the call named, echoed so a confirmation can re-send
        /// exactly the same call.
        host_set: String,
        /// The command, echoed for the same reason.
        command: Vec<String>,
        /// The original working directory, independent of current form edits.
        cwd: Option<String>,
        /// The original client environment names.
        env: Vec<String>,
        /// The hosts that did not run, as the source handed them over with
        /// the rows ([`FleetOps::take_run_outcomes`]); empty for a held run.
        outcomes: Vec<HostResult>,
    },
    Cancel {
        result: Result<CancelAnswer, ops::OpsError>,
        jobs: Option<Result<JobListing, ops::OpsError>>,
    },
    Ping(Result<String, ops::OpsError>),
    FreeSlots(Result<BTreeMap<String, ops::CapacityRow>, ops::OpsError>),
    IdleGpus(Result<BTreeMap<String, usize>, ops::OpsError>),
    Wake {
        result: Result<WakeAnswer, ops::OpsError>,
    },
    Ledger(Result<ops::Counted<ops::LedgerRow>, ops::OpsError>),
    Checks(Result<Vec<ops::CheckRow>, ops::OpsError>),
    HostDetail {
        host: String,
        result: Result<Vec<(String, String)>, ops::OpsError>,
    },
    JobDetail(Box<Result<ops::JobDetail, ops::OpsError>>),
    History(Result<ops::Counted<ops::HistoryRow>, ops::OpsError>),
    Sync {
        result: Result<Gated<SyncAnswer, SyncRequest>, ops::OpsError>,
    },
    WatchStart {
        result: Result<WatchStartAnswer, ops::OpsError>,
    },
    WatchHeartbeat(Result<WatchHeartbeat, ops::OpsError>),
    WatchStatus(Result<WatchStatus, ops::OpsError>),
    WatchStop(Result<WatchStopped, ops::OpsError>),
    Submit {
        result: Result<Gated<SubmitAnswer, SubmitRequest>, ops::OpsError>,
    },
    Resume {
        result: Result<Gated<ResumeAnswer, ResumeRequest>, ops::OpsError>,
    },
    Plans(Result<Vec<ops::PlanRow>, ops::OpsError>),
    RevokePlan {
        result: Result<String, ops::OpsError>,
        plans: Option<Vec<ops::PlanRow>>,
    },
    ProposeHost {
        alias: String,
        result: Result<String, ops::OpsError>,
    },
    WriteHost(Result<String, ops::OpsError>),
}

#[cfg(feature = "native")]
type AnswerFuture<'a> = ops::OpsFuture<'a, Answer>;

#[cfg(feature = "native")]
/// A future plus the selection and mutation fence captured at start.
///
/// Keeping the ticket beside the future makes it impossible for one slot to
/// clear another slot's busy state or for a late answer to be mistaken for the
/// current row merely because its job id happens to match.
struct InFlight<'a> {
    ticket: RequestTicket,
    /// The plan token this request spends: an approval, or the plan a
    /// revocation withdraws. Revoked (again) if the request is abandoned.
    approved_plan_token: Option<String>,
    future: AnswerFuture<'a>,
}

#[cfg(feature = "native")]
fn request_spec(effect: &Effect) -> (RequestKind, RequestAccess) {
    match effect {
        Effect::RefreshFleet => (RequestKind::Fleet, RequestAccess::ReadOnly),
        Effect::RefreshJobs => (RequestKind::Jobs, RequestAccess::ReadOnly),
        Effect::RefreshSessions | Effect::Peek { .. } => {
            (RequestKind::Sessions, RequestAccess::ReadOnly)
        }
        Effect::FetchLogs => (RequestKind::Logs, RequestAccess::ReadOnly),
        Effect::HostDetail { .. }
        | Effect::JobDetail { .. }
        | Effect::History
        | Effect::Plans
        | Effect::FreeSlots
        | Effect::IdleGpus
        | Effect::Ledger
        | Effect::Checks
        | Effect::Ping { .. }
        | Effect::WatchHeartbeat
        | Effect::WatchStatus
        | Effect::ProposeHost { .. } => (RequestKind::Detail, RequestAccess::ReadOnly),
        Effect::Sync { plan: true, .. }
        | Effect::Submit { plan: true, .. }
        | Effect::WatchStart { plan: true, .. }
        | Effect::WatchGangStart { plan: true, .. } => {
            (RequestKind::Action, RequestAccess::ReadOnly)
        }
        Effect::Sync { plan: false, .. }
        | Effect::Submit { plan: false, .. }
        | Effect::WatchStart { plan: false, .. }
        | Effect::WatchGangStart { plan: false, .. }
        | Effect::WatchStop
        | Effect::Run { .. }
        | Effect::ConfirmRun { .. }
        | Effect::Cancel { .. }
        | Effect::Wake { .. }
        | Effect::Resume { .. }
        | Effect::RevokePlan { .. }
        | Effect::WriteHost { .. } => (RequestKind::Action, RequestAccess::Mutating),
        Effect::None
        | Effect::Quit
        | Effect::Exec { .. }
        | Effect::Confirm { .. }
        | Effect::Yank(_) => (RequestKind::Action, RequestAccess::ReadOnly),
    }
}

#[cfg(feature = "native")]
fn attach_ticket<'a>(
    app: &mut App,
    effect: &Effect,
    future: AnswerFuture<'a>,
    approved_plan_token: Option<String>,
) -> InFlight<'a> {
    let (kind, access) = request_spec(effect);
    let ticket = app.begin_request(kind, access);
    InFlight {
        ticket,
        approved_plan_token,
        future,
    }
}

#[cfg(feature = "native")]
fn approved_plan_token(app: &App, effect: &Effect) -> Option<String> {
    match effect {
        // A revocation cut off on exit is sent again; its own failure is never
        // revoked again (`approved_plan_needs_revoke`).
        Effect::RevokePlan { token } => Some(token.clone()),
        Effect::ConfirmRun { plan_token, .. } => Some(plan_token.clone()),
        Effect::Submit { plan: false, .. } => match app.pending_plan.as_ref() {
            Some(crate::PendingPlan::Submit(request)) => request.plan_token.clone(),
            _ => None,
        },
        Effect::Resume { .. } => match app.pending_plan.as_ref() {
            Some(crate::PendingPlan::Resume(request)) => request.plan_token.clone(),
            _ => None,
        },
        Effect::Sync { plan: false, .. } => match app.pending_plan.as_ref() {
            Some(crate::PendingPlan::Sync(request)) => request.plan_token.clone(),
            _ => None,
        },
        Effect::Cancel { .. } => match app.pending_plan.as_ref() {
            Some(crate::PendingPlan::Cancel(request)) => request.plan_token.clone(),
            _ => None,
        },
        Effect::Wake { .. } => match app.pending_plan.as_ref() {
            Some(crate::PendingPlan::Wake(request)) => request.plan_token.clone(),
            _ => None,
        },
        Effect::WatchStart { plan: false, .. } | Effect::WatchGangStart { plan: false, .. } => {
            match app.pending_plan.as_ref() {
                Some(crate::PendingPlan::Watch(request)) => request.plan_token.clone(),
                _ => None,
            }
        }
        _ => None,
    }
}

#[cfg(feature = "native")]
fn approved_plan_needs_revoke(answer: &Answer) -> bool {
    match answer {
        Answer::Run { result, .. } => result.is_err(),
        Answer::Submit { result } => matches!(result, Err(_) | Ok(Gated::Plan(_))),
        Answer::Resume { result } => matches!(result, Err(_) | Ok(Gated::Plan(_))),
        Answer::Sync { result } => matches!(result, Err(_) | Ok(Gated::Plan(_))),
        Answer::Cancel { result, .. } => {
            matches!(result, Err(_) | Ok(Gated::Plan(_)))
        }
        Answer::Wake { result, .. } => matches!(result, Err(_) | Ok(Gated::Plan(_))),
        Answer::WatchStart { result } => {
            matches!(result, Err(_) | Ok(WatchStartAnswer::Planned { .. }))
        }
        _ => false,
    }
}

#[cfg(feature = "native")]
fn approved_plan_token_to_revoke(token: Option<&str>, answer: &Answer) -> Option<String> {
    match (token, approved_plan_needs_revoke(answer)) {
        (Some(token), true) => Some(token.to_owned()),
        _ => None,
    }
}

#[cfg(feature = "native")]
/// Builds the typed, plan-first request for either kind of backend watch.
///
/// A gang's concrete snapshot stays in [`PendingPlan::Watch`] through cursor
/// movement and confirmation. The effect fields only choose the initial spec;
/// an approved request always wins, so `y` cannot retarget a gang.
fn watch_start_future<'a>(
    app: &mut App,
    ops: &'a dyn FleetOps,
    spec: WatchSpec,
    plan: bool,
) -> Option<AnswerFuture<'a>> {
    let mut request = match watch_start_request(app, spec, plan) {
        Ok(request) => request,
        Err(error) => {
            app.fail(error);
            return None;
        }
    };
    if !plan && request.plan_token.is_none() {
        // The local `y` confirmation is not the backend plan. Do not let a
        // direct or stale effect start a watcher without the typed preview and
        // its one-shot token.
        request.plan_only = true;
    }
    app.watch_control_id = Some(request.control_id.clone());
    Some(Box::pin(async move {
        let result = ops.watch_start(&request).await;
        Answer::WatchStart { result }
    }))
}

#[cfg(feature = "native")]
fn watch_start_request(
    app: &mut App,
    spec: WatchSpec,
    plan: bool,
) -> Result<WatchStartRequest, String> {
    if plan {
        app.pending_plan = None;
        return new_watch_plan_request(app, spec);
    }
    if let Some(request) = app.take_pending_watch() {
        return Ok(request);
    }
    // Direct or stale effects still get a typed preview before they can start.
    new_watch_plan_request(app, spec)
}

#[cfg(feature = "native")]
fn new_watch_plan_request(app: &App, spec: WatchSpec) -> Result<WatchStartRequest, String> {
    let nonce = if app.session_nonce.is_empty() {
        "0000000000000000"
    } else {
        app.session_nonce.as_str()
    };
    let control_id = WatchControlId::try_new(format!("tui-watch-{nonce}"))
        .map_err(|error| format!("could not create watch control identity: {error}"))?;
    Ok(WatchStartRequest {
        control_id,
        spec,
        plan_only: true,
        plan_token: None,
        snapshot: None,
    })
}

/// Whether a periodic sweep refreshes the active view or re-peeks a watched session.
#[cfg(feature = "native")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SweepMode {
    /// Standard periodic view refresh.
    Initial,
    /// Periodic re-peek of an active session detail pane.
    Repeek,
}

#[cfg(feature = "native")]
/// Starts the periodic refresh for the view being looked at, if it has one.
///
/// Every view's sweep is started here rather than awaited in place. Awaiting
/// used to stop the loop dead — no redraw and no key read for the duration —
/// which on a fleet with a host switched off was the whole of `connect_timeout`
/// on the Jobs and Sessions views, and only the Fleet view had been given the
/// treatment. A cockpit that freezes for fifteen seconds because one machine
/// rebooted is a cockpit that looks broken exactly when it is needed.
fn start_sweep<'a>(app: &mut App, ops: &'a dyn FleetOps, mode: SweepMode) -> Option<InFlight<'a>> {
    match app.view {
        View::Sessions if mode == SweepMode::Repeek => start_repeek_sweep(app, ops),
        View::Fleet => Some(start_fleet_sweep(app, ops)),
        View::Jobs => Some(start_jobs_sweep(app, ops)),
        View::Logs if app.follow && app.log_job.is_some() => start_logs_sweep(app, ops),
        View::Sessions => Some(start_sessions_sweep(app, ops)),
        _ => None,
    }
}

#[cfg(feature = "native")]
fn start_repeek_sweep<'a>(app: &mut App, ops: &'a dyn FleetOps) -> Option<InFlight<'a>> {
    let (host, session, backend) = app.last_peek.clone()?;
    let effect = Effect::Peek {
        host: host.clone(),
        session: session.clone(),
        backend,
    };
    let future = Box::pin(async move {
        let result = ops.peek_for_backend(&host, &session, backend).await;
        Answer::Peek {
            host,
            session,
            backend,
            refresh: true,
            result,
        }
    });
    Some(attach_ticket(app, &effect, future, None))
}

#[cfg(feature = "native")]
fn start_fleet_sweep<'a>(app: &mut App, ops: &'a dyn FleetOps) -> InFlight<'a> {
    let future = Box::pin(async move {
        let fleet = ops.fleet().await;
        Answer::Fleet(fleet, ops.trends().await.unwrap_or_default())
    });
    attach_ticket(app, &Effect::RefreshFleet, future, None)
}

#[cfg(feature = "native")]
fn start_jobs_sweep<'a>(app: &mut App, ops: &'a dyn FleetOps) -> InFlight<'a> {
    let all = app.jobs_all;
    let future = Box::pin(async move { Answer::Jobs(ops.jobs_with_diagnostics(all).await) });
    attach_ticket(app, &Effect::RefreshJobs, future, None)
}

#[cfg(feature = "native")]
fn start_logs_sweep<'a>(app: &mut App, ops: &'a dyn FleetOps) -> Option<InFlight<'a>> {
    let job = app.log_job.clone()?;
    let (offset, stderr) = (app.log_offset, app.log_stderr);
    let future = Box::pin(async move {
        let result = ops.logs(&job, offset, stderr).await;
        Answer::Logs { job, result }
    });
    Some(attach_ticket(app, &Effect::FetchLogs, future, None))
}

#[cfg(feature = "native")]
fn start_sessions_sweep<'a>(app: &mut App, ops: &'a dyn FleetOps) -> InFlight<'a> {
    let future = Box::pin(async move { Answer::Sessions(ops.sessions_with_diagnostics().await) });
    attach_ticket(app, &Effect::RefreshSessions, future, None)
}

/// Tells the read-path counter what a keystroke opened.
///
/// A view the person switched to is counted as `view <name>`; a `peek` is
/// counted by its own name, because it is the one session verb whose cockpit
/// use says something the CLI's counter cannot. Refreshes, cursor movement and
/// the rest are not uses of anything — they are how the cockpit is looked at.
#[cfg(feature = "native")]
fn note_usage(ops: &dyn FleetOps, before: View, after: View, effect: &Effect) {
    if after != before {
        ops.note(&format!("view {}", after.title().to_ascii_lowercase()));
    }
    if matches!(effect, Effect::Peek { .. }) {
        ops.note("peek");
    }
}

#[cfg(feature = "native")]
/// The synchronous half of an effect: what it does to the state before any
/// wait, and the wait itself as a future that owns everything it needs.
///
/// Returns `None` for an effect that is over once this returns — a yank, a
/// confirmation being raised, a run that the plan gate stopped at the door.
fn start<'a>(app: &mut App, ops: &'a dyn FleetOps, effect: Effect) -> Option<AnswerFuture<'a>> {
    app.alarm = false;
    match effect {
        Effect::None
        | Effect::Quit
        | Effect::Exec { .. }
        | Effect::Confirm { .. }
        | Effect::Yank(_) => {
            finish_local_effect(app, effect);
            None
        }
        Effect::RefreshFleet
        | Effect::RefreshJobs
        | Effect::RefreshSessions
        | Effect::FetchLogs => start_refresh(app, ops, &effect),
        Effect::FreeSlots
        | Effect::IdleGpus
        | Effect::Ledger
        | Effect::Checks
        | Effect::History
        | Effect::Plans => start_report(ops, &effect),
        Effect::Ping { .. }
        | Effect::HostDetail { .. }
        | Effect::JobDetail { .. }
        | Effect::Peek { .. }
        | Effect::ProposeHost { .. }
        | Effect::WriteHost { .. } => start_named(ops, effect),
        Effect::Run {
            host_set,
            command,
            cwd,
            env,
        } => start_run(app, ops, host_set, command, cwd, env),
        Effect::ConfirmRun {
            host_set,
            command,
            cwd,
            env,
            plan_token,
        } => Some(start_confirmed_run(
            app, ops, host_set, command, cwd, env, plan_token,
        )),
        Effect::Cancel { .. }
        | Effect::Wake { .. }
        | Effect::Sync { .. }
        | Effect::Submit { .. }
        | Effect::Resume { .. }
        | Effect::RevokePlan { .. } => start_gated(app, ops, effect),
        Effect::WatchStart { .. }
        | Effect::WatchGangStart { .. }
        | Effect::WatchHeartbeat
        | Effect::WatchStatus
        | Effect::WatchStop => start_watch(app, ops, effect),
    }
}

#[cfg(feature = "native")]
/// Finishes an effect that waits on nothing. `start` sends only those here;
/// `None` and `Quit` have nothing left to do.
fn finish_local_effect(app: &mut App, effect: Effect) {
    match effect {
        // The event loop intercepts this one before `start` is reached,
        // because it needs the terminal. Handled rather than `unreachable!`:
        // a cockpit that panics because a match arm moved is worse than one
        // that says it could not do the thing.
        Effect::Exec { .. } => {
            "that can only be opened from the cockpit's own loop".clone_into(&mut app.status);
        }
        // Likewise: a confirmation is answered by a keystroke, not performed.
        // Reaching here means an effect was gated twice.
        Effect::Confirm { plan, then } => {
            app.overlay = Overlay::Confirm { plan, then };
        }
        Effect::Yank(text) => {
            app.status = yank(&text).map_or_else(|message| message, |()| format!("copied: {text}"));
        }
        _ => {}
    }
}

#[cfg(feature = "native")]
/// Starts the refresh of a view's own rows. `start` sends no other effect
/// here.
fn start_refresh<'a>(
    app: &App,
    ops: &'a dyn FleetOps,
    effect: &Effect,
) -> Option<AnswerFuture<'a>> {
    let all = app.jobs_all;
    Some(match effect {
        Effect::RefreshFleet => Box::pin(async move {
            let fleet = ops.fleet().await;
            Answer::Fleet(fleet, ops.trends().await.unwrap_or_default())
        }),
        Effect::RefreshJobs => {
            Box::pin(async move { Answer::Jobs(ops.jobs_with_diagnostics(all).await) })
        }
        Effect::RefreshSessions => {
            Box::pin(async move { Answer::Sessions(ops.sessions_with_diagnostics().await) })
        }
        Effect::FetchLogs => {
            let job = app.log_job.clone()?;
            let (offset, stderr) = (app.log_offset, app.log_stderr);
            Box::pin(async move {
                let result = ops.logs(&job, offset, stderr).await;
                Answer::Logs { job, result }
            })
        }
        _ => return None,
    })
}

#[cfg(feature = "native")]
/// Starts a read that takes no argument. `start` sends no other effect here.
fn start_report<'a>(ops: &'a dyn FleetOps, effect: &Effect) -> Option<AnswerFuture<'a>> {
    Some(match effect {
        Effect::FreeSlots => Box::pin(async move { Answer::FreeSlots(ops.free_slots().await) }),
        Effect::IdleGpus => Box::pin(async move { Answer::IdleGpus(ops.idle_gpus().await) }),
        Effect::Ledger => Box::pin(async move { Answer::Ledger(ops.ledger().await) }),
        Effect::Checks => Box::pin(async move { Answer::Checks(ops.checks().await) }),
        Effect::History => Box::pin(async move { Answer::History(ops.history().await) }),
        Effect::Plans => Box::pin(async move { Answer::Plans(ops.plans().await) }),
        _ => return None,
    })
}

#[cfg(feature = "native")]
/// Starts an ungated request about one named host, job, session or alias.
/// `start` sends no other effect here.
fn start_named(ops: &dyn FleetOps, effect: Effect) -> Option<AnswerFuture<'_>> {
    Some(match effect {
        Effect::Ping { host } => Box::pin(async move { Answer::Ping(ops.ping(&host).await) }),
        Effect::HostDetail { host } => Box::pin(async move {
            let result = ops.host_detail(&host).await;
            Answer::HostDetail { host, result }
        }),
        Effect::JobDetail { job } => {
            Box::pin(async move { Answer::JobDetail(Box::new(ops.job_detail(&job).await)) })
        }
        Effect::Peek {
            host,
            session,
            backend,
        } => Box::pin(async move {
            let result = ops.peek_for_backend(&host, &session, backend).await;
            Answer::Peek {
                host,
                session,
                backend,
                refresh: false,
                result,
            }
        }),
        Effect::ProposeHost { alias } => Box::pin(async move {
            let result = ops.propose_host(&alias).await;
            Answer::ProposeHost { alias, result }
        }),
        Effect::WriteHost { alias } => {
            Box::pin(async move { Answer::WriteHost(ops.write_host(&alias).await) })
        }
        _ => return None,
    })
}

#[cfg(feature = "native")]
/// Starts a run, unless the confirmation rail or a live stream takes it.
fn start_run<'a>(
    app: &mut App,
    ops: &'a dyn FleetOps,
    host_set: String,
    command: Vec<String>,
    cwd: Option<String>,
    env: Vec<String>,
) -> Option<AnswerFuture<'a>> {
    // The cockpit joining the safety rail the CLI and MCP
    // already share: anything past `autoconfirm_max_hosts` shows its
    // resolved hosts and waits for `y` before a byte is sent.
    //
    // `confirmed` is a one-shot the approval set, taken here. Raising
    // the threshold to the approved count instead would have been one
    // line and would have removed the rail for the rest of the session
    // — the second wide run of the evening would go without asking.
    let approved = mem::take(&mut app.confirmed);
    if !approved
        && let Some(hosts) = ops.resolve(&host_set)
        && hosts.len() > app.autoconfirm_max_hosts
    {
        app.overlay = Overlay::Confirm {
            plan: format!(
                "run {} on {} host(s)\n\n{}",
                command.join(" "),
                hosts.len(),
                hosts.join(", ")
            ),
            then: Box::new(Effect::Run {
                host_set,
                command,
                cwd,
                env,
            }),
        };
        return None;
    }
    app.status = format!("running on {host_set}");
    // Line by line where the source can, so the view folds as the
    // answers grow (clush's `-bL`); the one-shot path otherwise.
    match ops.run_live(&host_set, &command, cwd.as_deref(), &env) {
        Ok(Some(events)) => {
            app.begin_live_run(events);
            app.live_hosts = ops.resolve(&host_set).map(|hosts| hosts.len());
            return None;
        }
        Ok(None) => {}
        Err(message) => {
            app.fail(message);
            return None;
        }
    }
    Some(Box::pin(async move {
        let result = ops.run(&host_set, &command, cwd.as_deref(), &env).await;
        // Taken straight after the call it belongs to, so a later
        // run's outcomes can never be read against these rows.
        let outcomes = ops.take_run_outcomes();
        Answer::Run {
            result,
            host_set,
            command,
            cwd,
            env,
            outcomes,
        }
    }))
}

#[cfg(feature = "native")]
/// Starts the run a remote plan token approved.
fn start_confirmed_run<'a>(
    app: &mut App,
    ops: &'a dyn FleetOps,
    host_set: String,
    command: Vec<String>,
    cwd: Option<String>,
    env: Vec<String>,
    plan_token: String,
) -> AnswerFuture<'a> {
    app.status = format!("confirming on {host_set}");
    Box::pin(async move {
        let result = ops
            .confirm_run_with_context(&host_set, &command, cwd.as_deref(), &env, &plan_token)
            .await;
        let outcomes = ops.take_run_outcomes();
        Answer::Run {
            result,
            host_set,
            command,
            cwd,
            env,
            outcomes,
        }
    })
}

#[cfg(feature = "native")]
/// Starts a mutation that goes through a typed backend plan, or the
/// revocation of one. `start` sends no other effect here.
fn start_gated<'a>(
    app: &mut App,
    ops: &'a dyn FleetOps,
    effect: Effect,
) -> Option<AnswerFuture<'a>> {
    let all = app.jobs_all;
    Some(match effect {
        Effect::Cancel { job } => {
            let request = app
                .take_pending_cancel()
                .unwrap_or_else(|| CancelRequest::new(job));
            Box::pin(async move {
                let result = ops.cancel(&request).await;
                let jobs = if matches!(&result, Ok(Gated::Completed(_))) {
                    Some(ops.jobs_with_diagnostics(all).await)
                } else {
                    None
                };
                Answer::Cancel { result, jobs }
            })
        }
        Effect::Wake { host } => {
            // Without an approved plan this is the plan request: `W` asks the
            // backend first, so the confirmation is its plan (and a host that
            // cannot be woken is refused before anything asks "wake it?").
            let request = app.take_pending_wake().unwrap_or_else(|| {
                let mut request = WakeRequest::new(host);
                request.plan_only = true;
                request
            });
            Box::pin(async move {
                let result = ops.wake(&request).await;
                Answer::Wake { result }
            })
        }
        Effect::Sync { profile, on, plan } => {
            let request = sync_request(app, profile, on, plan);
            Box::pin(async move {
                let result = ops.sync(&request).await;
                Answer::Sync { result }
            })
        }
        Effect::Submit {
            manifest,
            token,
            on,
            plan,
        } => {
            let request = submit_request(app, ops, manifest, token, on, plan);
            Box::pin(async move {
                let result = ops.submit(&request).await;
                Answer::Submit { result }
            })
        }
        Effect::Resume {
            manifest,
            run_id,
            on,
        } => {
            let request = resume_request(app, manifest, run_id, on);
            Box::pin(async move {
                let result = ops.resume(&request).await;
                Answer::Resume { result }
            })
        }
        Effect::RevokePlan { token } => Box::pin(async move {
            let result = ops.revoke_plan(&token).await;
            let plans = ops.plans().await.ok();
            Answer::RevokePlan { result, plans }
        }),
        _ => return None,
    })
}

#[cfg(feature = "native")]
/// The sync request an effect sends: a fresh plan request, or the approved one.
fn sync_request(app: &mut App, profile: String, on: Option<String>, plan: bool) -> SyncRequest {
    let mut request = SyncRequest::new(profile);
    request.on = on;
    request.plan_only = plan;
    if plan {
        app.pending_plan = None;
    } else if let Some(pending) = app.take_pending_sync() {
        request = pending;
    }
    request
}

#[cfg(feature = "native")]
/// The submit request an effect sends: a preview, or the approved request.
fn submit_request(
    app: &mut App,
    ops: &dyn FleetOps,
    manifest: String,
    token: String,
    on: Option<String>,
    plan: bool,
) -> SubmitRequest {
    let input = if app.submit_text_mode || !ops.reads_inventory() {
        ManifestInput::Text(manifest)
    } else {
        ManifestInput::File(manifest)
    };
    let has_pending_plan = matches!(app.pending_plan.as_ref(), Some(PendingPlan::Submit(_)));
    let mut request = SubmitRequest {
        manifest: input,
        idempotency_token: token,
        on,
        drain: app.submit_drain,
        run_id: None,
        // A modal's local confirmation is not the typed backend plan.
        // If the operator pressed Enter without first asking for a
        // preview, make this call the preview and keep the mutation
        // behind the server's canonical token.
        plan_only: plan || !has_pending_plan,
        plan_token: None,
        content_identity: None,
    };
    if plan || !has_pending_plan {
        app.pending_plan = None;
    } else if let Some(pending) = app.take_pending_submit() {
        request = pending;
    }
    request
}

#[cfg(feature = "native")]
/// The resume request an effect sends: the approved one, or a plan request.
fn resume_request(
    app: &mut App,
    manifest: String,
    run_id: Option<String>,
    on: Option<String>,
) -> ResumeRequest {
    let mut request = ResumeRequest::new(manifest);
    request.run_id = run_id;
    request.on = on;
    if let Some(pending) = app.take_pending_resume() {
        request = pending;
    } else {
        // The local Jobs confirmation only protects the keystroke. A
        // resume still needs the backend's typed preview and one shot
        // token before it can place anything.
        request.plan_only = true;
    }
    request
}

#[cfg(feature = "native")]
/// Starts a backend-watch request. `start` sends no other effect here.
fn start_watch<'a>(
    app: &mut App,
    ops: &'a dyn FleetOps,
    effect: Effect,
) -> Option<AnswerFuture<'a>> {
    match effect {
        Effect::WatchStart { profile, on, plan } => watch_start_future(
            app,
            ops,
            WatchSpec::Sync(SyncWatchSpec { profile, on }),
            plan,
        ),
        Effect::WatchGangStart {
            gang_id,
            run_id,
            on,
            plan,
        } => start_gang_watch(app, ops, gang_id, run_id, on, plan),
        Effect::WatchHeartbeat => start_watch_heartbeat(app, ops),
        Effect::WatchStatus => start_watch_status(app, ops),
        Effect::WatchStop => start_watch_stop(app, ops),
        _ => None,
    }
}

#[cfg(feature = "native")]
/// Starts a gang watch, refusing a run identity that does not parse.
fn start_gang_watch<'a>(
    app: &mut App,
    ops: &'a dyn FleetOps,
    gang_id: String,
    run_id: Option<String>,
    on: String,
    plan: bool,
) -> Option<AnswerFuture<'a>> {
    let run_id = match run_id.map(RunId::parse).transpose() {
        Ok(run_id) => run_id,
        Err(error) => {
            app.fail(format!("invalid gang watch run identity: {error}"));
            return None;
        }
    };
    watch_start_future(
        app,
        ops,
        WatchSpec::Gang(GangWatchSpec {
            gang_id,
            run_id,
            on,
            interval_secs: 2,
            grace_secs: launch::DEFAULT_KILL_GRACE_SECS,
        }),
        plan,
    )
}

#[cfg(feature = "native")]
/// Renews the active watch's lease, then reads its status back.
fn start_watch_heartbeat<'a>(app: &mut App, ops: &'a dyn FleetOps) -> Option<AnswerFuture<'a>> {
    let operation_id = app.watch_operation.clone().or_else(|| {
        app.fail("no backend watch is active");
        None
    })?;
    let Some(control_id) = app.watch_control_id.clone() else {
        app.fail("backend watch control identity is unavailable");
        return None;
    };
    let request = WatchControlRequest::new(operation_id, control_id)
        .map_err(|error| error.to_string())
        .ok()?;
    Some(Box::pin(watch_heartbeat_answer(ops, request)))
}

#[cfg(feature = "native")]
/// A heartbeat's answer: the watch's status wherever it can be read.
async fn watch_heartbeat_answer(ops: &dyn FleetOps, request: WatchControlRequest) -> Answer {
    match ops.watch_heartbeat(&request).await {
        Ok(_) => Answer::WatchStatus(ops.watch_status(&request).await),
        Err(error) => {
            // Native expiry records the lifecycle before refusing
            // renewal. Read it back so a gang becomes visibly
            // unsupervised; a transport/refusal error remains an
            // error if no authoritative status can be read.
            match ops.watch_status(&request).await {
                Ok(status) => Answer::WatchStatus(Ok(status)),
                Err(_) => Answer::WatchHeartbeat(Err(error)),
            }
        }
    }
}

#[cfg(feature = "native")]
/// Reads the active watch's status; with no watch there is nothing to ask.
fn start_watch_status<'a>(app: &mut App, ops: &'a dyn FleetOps) -> Option<AnswerFuture<'a>> {
    let operation_id = app.watch_operation.clone()?;
    let Some(control_id) = app.watch_control_id.clone() else {
        app.fail("backend watch control identity is unavailable");
        return None;
    };
    let request = WatchControlRequest::new(operation_id, control_id)
        .map_err(|error| error.to_string())
        .ok()?;
    Some(Box::pin(async move {
        Answer::WatchStatus(ops.watch_status(&request).await)
    }))
}

#[cfg(feature = "native")]
/// Stops the active watch.
fn start_watch_stop<'a>(app: &mut App, ops: &'a dyn FleetOps) -> Option<AnswerFuture<'a>> {
    let operation_id = app.watch_operation.clone().or_else(|| {
        app.fail("no backend watch is active");
        None
    })?;
    let Some(control_id) = app.watch_control_id.clone() else {
        app.fail("backend watch control identity is unavailable");
        return None;
    };
    let request = WatchControlRequest::new(operation_id, control_id)
        .map_err(|error| error.to_string())
        .ok()?;
    Some(Box::pin(async move {
        Answer::WatchStop(ops.watch_stop(&request).await)
    }))
}

#[cfg(feature = "native")]
/// Starts an effect and attaches its request fence when it actually yielded a
/// future. Local confirmations and terminal actions therefore never occupy a
/// request slot.
fn start_fenced<'a>(app: &mut App, ops: &'a dyn FleetOps, effect: &Effect) -> Option<InFlight<'a>> {
    let approved_plan_token = approved_plan_token(app, effect);
    let future = start(app, ops, effect.clone())?;
    Some(attach_ticket(app, effect, future, approved_plan_token))
}

#[cfg(feature = "native")]
/// Finishes one request, applying its answer only when its fence still owns the
/// current selection and no mutation has completed since it started.
fn finish_request(
    app: &mut App,
    fresh: &mut Freshness,
    ops: &dyn FleetOps,
    in_flight: &InFlight<'_>,
    answer: Answer,
) -> Vec<String> {
    let returned_plan = answer_plan_token(&answer);
    let failed_approved_token =
        approved_plan_token_to_revoke(in_flight.approved_plan_token.as_deref(), &answer);
    // A face can change selection without starting another request (including
    // moving away and back before this answer is polled). Observe that change
    // before checking the ticket, so an old answer cannot regain ownership by
    // matching the same row again.
    app.observe_selection();
    let current = app.accepts_request(&in_flight.ticket);
    let mutation_completed = mutation_completed(&in_flight.ticket, &answer);
    let completion = if mutation_completed {
        RequestCompletion::MutationCompleted
    } else {
        RequestCompletion::Unchanged
    };
    let owned = app.finish_request(&in_flight.ticket, completion);
    if !owned {
        return revocation_tokens(
            failed_approved_token,
            returned_plan.filter(|token| !app_holds_plan_token(app, token)),
        );
    }
    // A completed mutation carries its target and canonical request in its own
    // effect. Moving the cursor while it runs must not erase its successful
    // result; a plan or failure still belongs to the selection that requested
    // it and must not raise a stale confirmation on a different row. The
    // mutation generation still invalidates older reads.
    if current || (in_flight.ticket.mutating && mutation_completed) {
        absorb(app, fresh, ops, answer);
    }
    revocation_tokens(
        failed_approved_token,
        returned_plan.filter(|token| !app_holds_plan_token(app, token)),
    )
}

#[cfg(feature = "native")]
fn revocation_tokens(first: Option<String>, second: Option<String>) -> Vec<String> {
    let mut tokens = Vec::with_capacity(2);
    if let Some(token) = first {
        tokens.push(token);
    }
    if let Some(token) = second
        && !tokens.contains(&token)
    {
        tokens.push(token);
    }
    tokens
}

#[cfg(feature = "native")]
fn answer_plan_token(answer: &Answer) -> Option<String> {
    match answer {
        Answer::Run {
            result: Ok(RunAnswer::NeedsConfirmation { token, .. }),
            ..
        } => Some(token.clone()),
        Answer::Sync {
            result: Ok(Gated::Plan(plan)),
        } => Some(plan.token.clone()),
        Answer::Submit {
            result: Ok(Gated::Plan(plan)),
        } => Some(plan.token.clone()),
        Answer::Resume {
            result: Ok(Gated::Plan(plan)),
        } => Some(plan.token.clone()),
        Answer::Cancel {
            result: Ok(Gated::Plan(plan)),
            ..
        } => Some(plan.token.clone()),
        Answer::Wake {
            result: Ok(Gated::Plan(plan)),
        } => Some(plan.token.clone()),
        Answer::WatchStart {
            result: Ok(WatchStartAnswer::Planned { plan_token, .. }),
        } => Some(plan_token.clone()),
        _ => None,
    }
    .filter(|token| !token.is_empty())
}

#[cfg(feature = "native")]
fn app_holds_plan_token(app: &App, token: &str) -> bool {
    app.submit_plan_token.as_deref() == Some(token)
        || app
            .confirmation
            .as_ref()
            .and_then(|confirmation| confirmation.plan_token.as_deref())
            == Some(token)
        || app.pending_plan.as_ref().is_some_and(|plan| {
            let pending_token = match plan {
                crate::PendingPlan::Submit(request) => request.plan_token.as_deref(),
                crate::PendingPlan::Resume(request) => request.plan_token.as_deref(),
                crate::PendingPlan::Sync(request) => request.plan_token.as_deref(),
                crate::PendingPlan::Cancel(request) => request.plan_token.as_deref(),
                crate::PendingPlan::Wake(request) => request.plan_token.as_deref(),
                crate::PendingPlan::Watch(request) => request.plan_token.as_deref(),
            };
            pending_token == Some(token)
        })
}

#[cfg(feature = "native")]
/// Whether an answer actually performed the mutation its ticket represented.
///
/// Typed plan responses and failures leave the fleet unchanged. Treating them
/// as completed mutations would invalidate every read in flight and make a
/// preview look like a write; the fence advances only for a completed answer.
fn mutation_completed(ticket: &RequestTicket, answer: &Answer) -> bool {
    if !ticket.mutating {
        return false;
    }
    match answer {
        Answer::Run { result, .. } => matches!(result, Ok(RunAnswer::Rows(_))),
        Answer::WatchStart { result } => {
            matches!(result, Ok(WatchStartAnswer::Started(_)))
        }
        Answer::WatchStop(result) => result.is_ok(),
        Answer::RevokePlan { result, .. } | Answer::WriteHost(result) => result.is_ok(),
        other => gated_mutation_completed(other),
    }
}

#[cfg(feature = "native")]
/// Whether a plan-gated answer is the completed mutation rather than its plan
/// or a failure; any other answer counts as completed.
fn gated_mutation_completed(answer: &Answer) -> bool {
    match answer {
        Answer::Sync { result, .. } => {
            matches!(result, Ok(Gated::Completed(_)))
        }
        Answer::Submit { result, .. } => {
            matches!(result, Ok(Gated::Completed(_)))
        }
        Answer::Resume { result, .. } => {
            matches!(result, Ok(Gated::Completed(_)))
        }
        Answer::Cancel { result, .. } => {
            matches!(result, Ok(Gated::Completed(_)))
        }
        Answer::Wake { result, .. } => {
            matches!(result, Ok(Gated::Completed(_)))
        }
        _ => true,
    }
}

#[cfg(feature = "native")]
/// The terminal's clock for [`adapter::Freshness`]: milliseconds since the
/// cockpit started, from a monotonic source, so a wall-clock step cannot make
/// what is on screen look newer or older than it is.
struct Freshness {
    origin: Instant,
    shown: adapter::Freshness,
}

#[cfg(feature = "native")]
impl Default for Freshness {
    fn default() -> Self {
        Self {
            origin: Instant::now(),
            shown: adapter::Freshness::default(),
        }
    }
}

#[cfg(feature = "native")]
impl Freshness {
    fn now_ms(&self) -> u64 {
        u64::try_from(self.origin.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn mark(&mut self, view: View) {
        let now = self.now_ms();
        self.shown.mark(view, now);
    }

    /// The failure message, with the age of what is still on screen.
    fn stale(&self, view: View, error: String) -> String {
        self.shown.stale(view, error, self.now_ms())
    }
}

#[cfg(feature = "native")]
/// Lines retained by the submit modal after its plan response.
///
/// The summary and hosts only: the plan's `next_step` is an agent's
/// instruction, and the modal says which key goes ahead.
fn plan_lines(summary: &str, hosts: &[String], jobs: &[JobPreview]) -> Vec<String> {
    let host_line = if hosts.is_empty() {
        "hosts: (none)".to_owned()
    } else {
        format!("hosts: {}", hosts.join(", "))
    };
    let mut lines = vec![summary.to_owned(), host_line];
    if !jobs.is_empty() && !summary.contains("command:") {
        let mut commands = String::new();
        manifest::append_command_previews(&mut commands, jobs);
        lines.push(commands);
    }
    lines
}

/// Orders the submit picker with recent audit entries first, while accepting
/// only paths the native backend currently exposes. Audit rows can name inline
/// manifests or stale files, so neither is allowed to become a picker choice
/// merely because it appeared in history.
#[cfg(feature = "native")]
fn recent_manifests(history: &[ops::HistoryRow], available: Vec<String>) -> Vec<String> {
    let mut ordered = Vec::with_capacity(available.len());
    for row in history.iter().filter(|row| row.action == "submit") {
        for argument in &row.argv {
            if available.iter().any(|path| path == argument)
                && !ordered.iter().any(|path| path == argument)
            {
                ordered.push(argument.clone());
            }
        }
    }
    let remaining: Vec<String> = available
        .into_iter()
        .filter(|path| !ordered.iter().any(|recent| recent == path))
        .collect();
    ordered.extend(remaining);
    ordered
}

#[cfg(feature = "native")]
/// Folds an answer into the state.
///
/// Every failure becomes a status line. The cockpit's job is to keep
/// showing what it can, and an error dialog over a fleet view is a worse
/// answer than a fleet view with one red row.
fn absorb(app: &mut App, fresh: &mut Freshness, ops: &dyn FleetOps, answer: Answer) {
    app.alarm = false;
    match answer {
        Answer::Fleet(..) | Answer::Jobs(_) | Answer::Sessions(_) => {
            self::absorb_listing(app, fresh, answer);
        }
        Answer::Logs { job, result } => self::absorb_logs(app, fresh, &job, result),
        Answer::Peek {
            host,
            session,
            backend,
            refresh,
            result,
        } => self::absorb_peek(app, host, session, backend, refresh, result),
        Answer::Run {
            result,
            host_set,
            command,
            cwd,
            env,
            outcomes,
        } => self::absorb_run(app, result, host_set, command, cwd, env, &outcomes),
        Answer::Cancel { .. }
        | Answer::Wake { .. }
        | Answer::Submit { .. }
        | Answer::Resume { .. }
        | Answer::Sync { .. }
        | Answer::RevokePlan { .. }
        | Answer::WriteHost(_) => self::absorb_mutation(app, fresh, ops, answer),
        Answer::WatchStart { .. }
        | Answer::WatchHeartbeat(_)
        | Answer::WatchStatus(_)
        | Answer::WatchStop(_) => self::absorb_watch(app, answer),
        Answer::IdleGpus(_)
        | Answer::Ledger(_)
        | Answer::Checks(_)
        | Answer::FreeSlots(_)
        | Answer::History(_) => self::absorb_report(app, ops, answer),
        Answer::Ping(_)
        | Answer::HostDetail { .. }
        | Answer::JobDetail(_)
        | Answer::Plans(_)
        | Answer::ProposeHost { .. } => self::absorb_detail(app, ops, answer),
    }
}

#[cfg(feature = "native")]
/// Applies the refresh of a view's own rows. `absorb` sends no other answer
/// here.
fn absorb_listing(app: &mut App, fresh: &mut Freshness, answer: Answer) {
    match answer {
        Answer::Fleet(Ok(hosts), trends) => self::absorb_fleet_refresh(app, fresh, hosts, trends),
        Answer::Fleet(Err(error), _) => self::absorb_load_failure(app, fresh, View::Fleet, error),
        Answer::Jobs(Ok(result)) => self::absorb_jobs_refresh(app, fresh, result),
        Answer::Jobs(Err(error)) => self::absorb_load_failure(app, fresh, View::Jobs, error),
        Answer::Sessions(Ok(result)) => self::absorb_sessions_refresh(app, fresh, result),
        Answer::Sessions(Err(error)) => {
            self::absorb_load_failure(app, fresh, View::Sessions, error);
        }
        _ => {}
    }
}

#[cfg(feature = "native")]
/// Applies a run's answer: its rows, the remote gate's plan, or its failure.
fn absorb_run(
    app: &mut App,
    result: Result<RunAnswer, OpsError>,
    host_set: String,
    command: Vec<String>,
    cwd: Option<String>,
    env: Vec<String>,
    outcomes: &[HostResult],
) {
    match result {
        Ok(RunAnswer::Rows(results)) => app.absorb_run_rows(results, outcomes),
        // The remote face's gate held it. The summary is what the rail exists
        // for, so it is read here and confirmed here — the reply used to be a
        // refusal telling a phone to go and find a shell.
        Ok(RunAnswer::NeedsConfirmation {
            token,
            expires_at,
            summary,
        }) => self::absorb_run_confirmation(
            app,
            host_set,
            command,
            cwd,
            env,
            RunConfirmation {
                token,
                expires_at,
                summary,
            },
        ),
        Err(error) => app.fail(error),
    }
}

#[cfg(feature = "native")]
/// Applies the answer to a mutation other than a run or a watch. `absorb`
/// sends no other answer here.
fn absorb_mutation(app: &mut App, fresh: &mut Freshness, ops: &dyn FleetOps, answer: Answer) {
    match answer {
        Answer::Cancel { result, jobs } => self::absorb_cancel(app, fresh, result, jobs),
        Answer::Wake { result } => self::absorb_wake(app, result),
        Answer::Submit { result, .. } => self::absorb_submit(app, result),
        Answer::Resume { result, .. } => self::absorb_resume(app, result),
        Answer::WriteHost(result) => self::absorb_write_host(app, ops, result),
        Answer::Sync { result, .. } => self::absorb_sync(app, result),
        Answer::RevokePlan { result, plans } => self::absorb_revoke_plan(app, result, plans),
        _ => {}
    }
}

#[cfg(feature = "native")]
/// Applies a backend-watch answer. `absorb` sends no other answer here.
fn absorb_watch(app: &mut App, answer: Answer) {
    match answer {
        Answer::WatchStart { result } => self::absorb_watch_start(app, result),
        Answer::WatchHeartbeat(result) => self::absorb_watch_heartbeat(app, result),
        Answer::WatchStatus(result) => self::absorb_watch_status(app, result),
        Answer::WatchStop(result) => self::absorb_watch_stop(app, result),
        _ => {}
    }
}

#[cfg(feature = "native")]
/// Applies a read that took no argument, or says why it failed. `absorb`
/// sends no other answer here.
fn absorb_report(app: &mut App, ops: &dyn FleetOps, answer: Answer) {
    match answer {
        Answer::IdleGpus(Ok(idle)) => self::absorb_idle_gpus(app, idle),
        Answer::Ledger(Ok(read)) => self::absorb_ledger(app, read),
        Answer::Checks(Ok(rows)) => self::absorb_checks(app, rows),
        Answer::FreeSlots(Ok(slots)) => self::absorb_free_slots(app, slots),
        Answer::History(Ok(read)) => self::absorb_history(app, ops, read),
        Answer::FreeSlots(Err(error))
        | Answer::IdleGpus(Err(error))
        | Answer::Ledger(Err(error))
        | Answer::Checks(Err(error))
        | Answer::History(Err(error)) => app.fail(error),
        _ => {}
    }
}

#[cfg(feature = "native")]
/// Applies a ping, a detail read, the plans listing or a host proposal.
/// `absorb` sends no other answer here.
fn absorb_detail(app: &mut App, ops: &dyn FleetOps, answer: Answer) {
    match answer {
        Answer::Ping(Ok(message)) => self::absorb_ping(app, message),
        Answer::Ping(Err(error)) => app.fail(error.message),
        Answer::HostDetail { host, result } => app.apply_host_detail(host, result),
        Answer::JobDetail(result) => app.apply_job_detail(*result),
        Answer::Plans(result) => self::absorb_plans(app, ops, result),
        Answer::ProposeHost { alias, result } => self::absorb_propose_host(app, alias, result),
        _ => {}
    }
}

#[cfg(feature = "native")]
/// Applies a successful fleet refresh.
fn absorb_fleet_refresh(
    app: &mut App,
    fresh: &mut Freshness,
    hosts: Vec<HostSample>,
    trends: Trends,
) {
    fresh.mark(View::Fleet);
    app.trends = trends;
    self::absorb_fleet(app, Ok(hosts));
}

#[cfg(feature = "native")]
/// Applies a successful jobs refresh.
fn absorb_jobs_refresh(app: &mut App, fresh: &mut Freshness, result: JobListing) {
    fresh.mark(View::Jobs);
    app.status = app::jobs_summary(&result.listing);
    app.absorb_jobs_with_diagnostics(result);
}

#[cfg(feature = "native")]
/// Applies a successful sessions refresh.
fn absorb_sessions_refresh(app: &mut App, fresh: &mut Freshness, result: SessionListing) {
    fresh.mark(View::Sessions);
    app.status = app::sessions_summary(&result.listing);
    app.absorb_sessions_with_diagnostics(result);
}

#[cfg(feature = "native")]
/// Reports a failed refresh with the age of the retained data.
fn absorb_load_failure(app: &mut App, fresh: &mut Freshness, view: View, error: OpsError) {
    app.load_failed(view, fresh.stale(view, error.message));
}

#[cfg(feature = "native")]
/// Applies a log answer for the job still being viewed.
fn absorb_logs(
    app: &mut App,
    fresh: &mut Freshness,
    job: &str,
    result: Result<LogChunk, OpsError>,
) {
    // Only if it is still the log being looked at: the operator may
    // have opened another job's log while this chunk was in flight.
    if app.log_job.as_deref() != Some(job) {
        return;
    }
    match result {
        Ok(chunk) => {
            fresh.mark(View::Logs);
            app.absorb_logs(&chunk);
        }
        Err(error) => app.fail(fresh.stale(View::Logs, error.message)),
    }
}

#[cfg(feature = "native")]
/// Applies a peek that still belongs to the selected session.
fn absorb_peek(
    app: &mut App,
    host: String,
    session: String,
    backend: Backend,
    refresh: bool,
    result: Result<String, OpsError>,
) {
    if refresh && app.last_peek.as_ref() != Some(&(host.clone(), session.clone(), backend)) {
        return;
    }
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

#[cfg(feature = "native")]
/// The remote approval token, its expiry, and the summary shown to the operator.
struct RunConfirmation {
    token: String,
    expires_at: u64,
    summary: String,
}

#[cfg(feature = "native")]
/// Shows the remote run plan and retains its command for confirmation.
fn absorb_run_confirmation(
    app: &mut App,
    host_set: String,
    command: Vec<String>,
    cwd: Option<String>,
    env: Vec<String>,
    confirmation: RunConfirmation,
) {
    let RunConfirmation {
        token,
        expires_at,
        summary,
    } = confirmation;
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
        (expires_at != 0).then_some(expires_at),
        Some("run".to_owned()),
    );
}

#[cfg(feature = "native")]
/// Applies a cancellation answer.
fn absorb_cancel(
    app: &mut App,
    fresh: &mut Freshness,
    result: Result<CancelAnswer, OpsError>,
    jobs: Option<Result<JobListing, OpsError>>,
) {
    match result {
        Err(error) => app.fail(error.message),
        Ok(Gated::Plan(plan)) => {
            let token = (!plan.token.is_empty()).then(|| plan.token.clone());
            let expires_at = (plan.expires_at != 0).then_some(plan.expires_at);
            let mut request = plan.request;
            request.plan_only = false;
            request.plan_token.clone_from(&token);
            let job = request.job.clone();
            app.set_pending_plan(PendingPlan::Cancel(request));
            app.show_confirmation(
                app::plan_text_with_jobs(
                    &plan.summary,
                    &plan.hosts,
                    plan.jobs.as_deref().unwrap_or(&[]),
                ),
                Effect::Cancel { job },
                token,
                expires_at,
                Some(plan.action),
            );
        }
        Ok(Gated::Completed(answer)) => {
            app.overlay = Overlay::None;
            adapter::show_cancelled(app, &answer);
            match jobs {
                Some(Ok(result)) => {
                    fresh.mark(View::Jobs);
                    let cancel_status = app.status.clone();
                    app.absorb_jobs_with_diagnostics(result);
                    app.status = cancel_status;
                }
                Some(Err(error)) => {
                    let cancel_status = app.status.clone();
                    app.load_failed(View::Jobs, fresh.stale(View::Jobs, error.message));
                    app.status = cancel_status;
                }
                None => {}
            }
        }
    }
}

#[cfg(feature = "native")]
/// Applies a wake answer.
fn absorb_wake(app: &mut App, result: Result<WakeAnswer, OpsError>) {
    match result {
        Err(error) => app.fail(error.message),
        Ok(Gated::Plan(plan)) => {
            let token = (!plan.token.is_empty()).then(|| plan.token.clone());
            let expires_at = (plan.expires_at != 0).then_some(plan.expires_at);
            let mut request = plan.request;
            request.plan_only = false;
            request.plan_token.clone_from(&token);
            let host = request.host.clone();
            app.set_pending_plan(PendingPlan::Wake(request));
            app.show_confirmation(
                app::plan_text_with_jobs(
                    &plan.summary,
                    &plan.hosts,
                    plan.jobs.as_deref().unwrap_or(&[]),
                ),
                Effect::Wake { host },
                token,
                expires_at,
                Some(plan.action),
            );
        }
        Ok(Gated::Completed(answer)) => {
            app.overlay = Overlay::None;
            adapter::show_woken(app, &answer);
        }
    }
}

#[cfg(feature = "native")]
/// Applies a watch start answer.
fn absorb_watch_start(app: &mut App, result: Result<WatchStartAnswer, OpsError>) {
    match result {
        Err(error) => app.fail(error.message),
        Ok(WatchStartAnswer::Planned {
            plan_token,
            expires_at,
            summary,
            request,
        }) => self::absorb_watch_start_plan(app, plan_token, expires_at, &summary, request),
        Ok(WatchStartAnswer::Started(started)) => self::absorb_watch_started(app, started),
    }
}

#[cfg(feature = "native")]
/// Retains the watch request and shows its confirmation.
fn absorb_watch_start_plan(
    app: &mut App,
    plan_token: String,
    expires_at: u64,
    summary: &str,
    mut request: WatchStartRequest,
) {
    request.plan_only = false;
    request.plan_token = Some(plan_token.clone());
    let run_id = request
        .snapshot
        .as_ref()
        .and_then(|snapshot| snapshot.run_id.as_ref())
        .map(|run_id| run_id.as_str().to_owned())
        .or_else(|| match &request.spec {
            WatchSpec::Gang(spec) => spec
                .run_id
                .as_ref()
                .map(|run_id| run_id.as_str().to_owned()),
            WatchSpec::Sync(_) => None,
        });
    let effect = match &request.spec {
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
    };
    app.set_pending_plan(PendingPlan::Watch(request));
    let summary = run_id.map_or(summary.to_owned(), |run_id| {
        format!("{summary}\nrun ID {run_id}")
    });
    app.show_confirmation(
        format!("{summary}\n\nplan token {plan_token}\n\npress y to attach the watch"),
        effect,
        Some(plan_token),
        (expires_at != 0).then_some(expires_at),
        Some("watch".to_owned()),
    );
}

#[cfg(feature = "native")]
/// Records the attached watch and displays its lifecycle.
fn absorb_watch_started(app: &mut App, started: WatchStarted) {
    app.watch_operation = Some(started.operation_id);
    app.watch_kind = Some(started.kind);
    app.watch_gang_id = started
        .snapshot
        .as_ref()
        .map(|snapshot| snapshot.manifest_id.clone());
    app.watch_run_id = started
        .snapshot
        .as_ref()
        .and_then(|snapshot| snapshot.run_id.as_ref())
        .map(|run_id| run_id.as_str().to_owned());
    app.watch_lifecycle = Some(started.lifecycle);
    app.watch_summary = Some(started.summary.clone());
    app.watch_events.clear();
    app.watch_dropped_events = 0;
    if started.kind == WatchKind::Sync
        && let Some(profile) = app.selected_profile().map(|profile| profile.name.clone())
    {
        app.sync_state.insert(
            profile,
            format!("watch {}", adapter::watch_lifecycle_text(started.lifecycle)),
        );
    }
    app.status = app.watch_run_id.as_ref().map_or_else(
        || {
            format!(
                "watch started: {}",
                adapter::watch_lifecycle_text(started.lifecycle)
            )
        },
        |run_id| {
            format!(
                "watch started for run-id {run_id}: {}",
                adapter::watch_lifecycle_text(started.lifecycle)
            )
        },
    );
}

#[cfg(feature = "native")]
/// Records a heartbeat for the attached watch.
fn absorb_watch_heartbeat(app: &mut App, result: Result<WatchHeartbeat, OpsError>) {
    match result {
        Ok(answer) => {
            if app.watch_operation.as_deref() != Some(answer.operation_id.as_str()) {
                return;
            }
            app.watch_lifecycle = Some(answer.lifecycle);
            app.status = format!(
                "watch heartbeat: {} ({}s lease)",
                adapter::watch_lifecycle_text(answer.lifecycle),
                answer.lease_secs
            );
        }
        Err(error) => app.fail(error.message),
    }
}

#[cfg(feature = "native")]
/// Applies a watch status answer.
fn absorb_watch_status(app: &mut App, result: Result<WatchStatus, OpsError>) {
    match result {
        Ok(answer) => {
            if app.watch_operation.as_deref() != Some(answer.operation_id.as_str()) {
                return;
            }
            app.watch_kind = Some(answer.kind);
            app.watch_gang_id = answer
                .snapshot
                .as_ref()
                .map(|snapshot| snapshot.manifest_id.clone());
            app.watch_run_id = answer
                .snapshot
                .as_ref()
                .and_then(|snapshot| snapshot.run_id.as_ref())
                .map(|run_id| run_id.as_str().to_owned());
            app.watch_lifecycle = Some(answer.lifecycle);
            app.watch_events = answer.events;
            app.watch_dropped_events = answer.dropped_events;
            if answer.kind == WatchKind::Sync
                && let Some(profile) = app.selected_profile().map(|profile| profile.name.clone())
            {
                app.sync_state.insert(
                    profile,
                    format!("watch {}", adapter::watch_lifecycle_text(answer.lifecycle)),
                );
            }
            let event = app.watch_events.last().map(|event| event.text.as_str());
            let status = event.map_or_else(
                || format!("watch {}", adapter::watch_lifecycle_text(answer.lifecycle)),
                |text| {
                    format!(
                        "watch {}: {text}",
                        adapter::watch_lifecycle_text(answer.lifecycle)
                    )
                },
            );
            app.status = app.watch_run_id.as_ref().map_or(status.clone(), |run_id| {
                format!("run-id {run_id}; {status}")
            });
        }
        Err(error) => app.fail(error.message),
    }
}

#[cfg(feature = "native")]
/// Clears the attached watch when its stop succeeds.
fn absorb_watch_stop(app: &mut App, result: Result<WatchStopped, OpsError>) {
    match result {
        Ok(answer) => {
            if app.watch_operation.as_deref() != Some(answer.operation_id.as_str()) {
                return;
            }
            app.watch_lifecycle = Some(answer.lifecycle);
            app.watch_operation = None;
            app.watch_control_id = None;
            app.watch_kind = None;
            app.watch_gang_id = None;
            app.watch_run_id = None;
            app.status = answer.summary;
        }
        Err(error) => app.fail(error.message),
    }
}

#[cfg(feature = "native")]
/// Displays the successful ping message.
fn absorb_ping(app: &mut App, message: String) {
    app.status = message;
}

#[cfg(feature = "native")]
/// Applies a submit answer.
fn absorb_submit(app: &mut App, result: Result<Gated<SubmitAnswer, SubmitRequest>, OpsError>) {
    match result {
        Err(error) => app.fail(error.message),
        Ok(Gated::Plan(plan)) => {
            let token = (!plan.token.is_empty()).then(|| plan.token.clone());
            let expires_at = (plan.expires_at != 0).then_some(plan.expires_at);
            let run_id = plan.run_id.clone();
            let mut request = plan.request;
            request.plan_only = false;
            request.plan_token.clone_from(&token);
            let manifest = match &request.manifest {
                ManifestInput::File(path) => {
                    app.submit_text_mode = false;
                    path.clone()
                }
                ManifestInput::Text(text) => {
                    app.submit_text_mode = true;
                    app.submit_text.clone_from(text);
                    text.clone()
                }
            };
            let mut plan_text = app::plan_text_with_jobs(
                &plan.summary,
                &plan.hosts,
                plan.jobs.as_deref().unwrap_or(&[]),
            );
            app.submit_plan_lines = self::plan_lines(
                &plan.summary,
                &plan.hosts,
                plan.jobs.as_deref().unwrap_or(&[]),
            );
            if let Some(run_id) = run_id.as_deref() {
                let identity = format!("run ID {run_id}");
                plan_text.push('\n');
                plan_text.push_str(&identity);
                app.submit_plan_lines.push(identity);
            }
            app.submit_plan_token.clone_from(&token);
            app.submit_plan_expires_at = expires_at;
            app.set_pending_plan(PendingPlan::Submit(request.clone()));
            app.show_confirmation(
                plan_text,
                Effect::Submit {
                    manifest,
                    token: request.idempotency_token.clone(),
                    on: request.on.clone(),
                    plan: false,
                },
                token,
                expires_at,
                Some(plan.action),
            );
        }
        Ok(Gated::Completed(answer)) => {
            app.submit_plan_lines.clear();
            app.submit_plan_token = None;
            app.submit_plan_expires_at = None;
            app.overlay = Overlay::None;
            app.status = adapter::submit_status(&answer);
        }
    }
}

#[cfg(feature = "native")]
/// Applies a resume answer.
fn absorb_resume(app: &mut App, result: Result<Gated<ResumeAnswer, ResumeRequest>, OpsError>) {
    match result {
        Err(error) => {
            let refused = error.kind == OpsErrorKind::Refused;
            let message = error.message;
            app.fail(message.clone());
            if refused {
                app.show_detail(
                    "resume refused".to_owned(),
                    message.lines().map(ToOwned::to_owned).collect(),
                );
            }
        }
        Ok(Gated::Plan(plan)) => {
            let token = (!plan.token.is_empty()).then(|| plan.token.clone());
            let expires_at = (plan.expires_at != 0).then_some(plan.expires_at);
            let mut request = plan.request;
            request.plan_only = false;
            request.plan_token.clone_from(&token);
            let manifest = request.manifest_id.clone();
            let run_id = request.run_id.clone();
            let on = request.on.clone();
            app.set_pending_plan(PendingPlan::Resume(request.clone()));
            let mut summary = app::plan_text_with_jobs(
                &plan.summary,
                &plan.hosts,
                plan.jobs.as_deref().unwrap_or(&[]),
            );
            if let Some(run_id) = run_id.as_deref() {
                summary.push_str("\nrun ID ");
                summary.push_str(run_id);
            }
            app.show_confirmation(
                summary,
                Effect::Resume {
                    manifest,
                    run_id,
                    on,
                },
                token,
                expires_at,
                Some(plan.action),
            );
        }
        Ok(Gated::Completed(answer)) => {
            app.overlay = Overlay::None;
            app.status = adapter::resume_status(&answer);
        }
    }
}

#[cfg(feature = "native")]
/// Refreshes the inventory controls after a successful host write.
fn absorb_write_host(app: &mut App, ops: &dyn FleetOps, result: Result<String, OpsError>) {
    match result {
        Ok(message) => {
            app.status = message;
            app.candidates = ops.candidate_hosts();
            app.config_hosts = ops.config_hosts();
        }
        Err(error) => app.fail(error.message),
    }
}

#[cfg(feature = "native")]
/// Updates the idle cards and their count.
fn absorb_idle_gpus(app: &mut App, idle: BTreeMap<String, usize>) {
    let cards: usize = idle.values().sum();
    app.status = if idle.is_empty() {
        "no card was idle for the whole window".to_owned()
    } else {
        format!("{cards} idle card(s) on {} host(s)", idle.len())
    };
    app.idle_gpus = idle;
}

#[cfg(feature = "native")]
/// Updates the ledger and reports its row count.
fn absorb_ledger(app: &mut App, read: Counted<LedgerRow>) {
    app.status = crate::counted_status(
        format!("{} manifest(s) in the ledger", read.rows.len()),
        read.skipped,
    );
    app.ledger = read.rows;
}

#[cfg(feature = "native")]
/// Updates the checks and reports how many require attention.
fn absorb_checks(app: &mut App, rows: Vec<CheckRow>) {
    let bad = rows.iter().filter(|c| c.verdict != "ok").count();
    app.status = if bad == 0 {
        "every check passed".to_owned()
    } else {
        format!("{bad} check(s) want attention")
    };
    app.checks = rows;
}

#[cfg(feature = "native")]
/// Updates the free slots and reports the fleet total.
fn absorb_free_slots(app: &mut App, slots: BTreeMap<String, CapacityRow>) {
    let free: u32 = slots.values().map(|row| row.free).sum();
    app.free_slots = slots;
    app.status = format!("{free} slot(s) free across the fleet");
}

#[cfg(feature = "native")]
/// Updates history and refreshes the manifest and set pickers.
fn absorb_history(app: &mut App, ops: &dyn FleetOps, read: Counted<HistoryRow>) {
    app.status = crate::counted_status(
        format!("{} record(s) of history", read.rows.len()),
        read.skipped,
    );
    app.history = read.rows;
    app.manifests = self::recent_manifests(&app.history, ops.manifests());
    app.config_sets = ops.config_sets();
}

#[cfg(feature = "native")]
/// Applies a sync answer.
fn absorb_sync(app: &mut App, result: Result<Gated<SyncAnswer, SyncRequest>, OpsError>) {
    match result {
        Err(error) => app.fail(error.message),
        Ok(Gated::Plan(plan)) => {
            let token = (!plan.token.is_empty()).then(|| plan.token.clone());
            let expires_at = (plan.expires_at != 0).then_some(plan.expires_at);
            let mut request = plan.request;
            request.plan_only = false;
            request.plan_token.clone_from(&token);
            let profile = request.profile.clone();
            let on = request.on.clone();
            app.set_pending_plan(PendingPlan::Sync(request));
            app.show_confirmation(
                app::plan_text_with_jobs(
                    &plan.summary,
                    &plan.hosts,
                    plan.jobs.as_deref().unwrap_or(&[]),
                ),
                Effect::Sync {
                    profile,
                    on,
                    plan: false,
                },
                token,
                expires_at,
                Some(plan.action),
            );
        }
        Ok(Gated::Completed(answer)) => {
            app.overlay = Overlay::None;
            app.absorb_sync_result(answer);
        }
    }
}

#[cfg(feature = "native")]
/// Applies a plan listing and refreshes the inventory controls.
fn absorb_plans(app: &mut App, ops: &dyn FleetOps, result: Result<Vec<PlanRow>, OpsError>) {
    match result {
        Ok(plans) => app.config_plans = plans,
        Err(error) => app.fail(error),
    }
    app.config_hosts = ops.config_hosts();
    app.config_sets = ops.config_sets();
    app.candidates = ops.candidate_hosts();
}

#[cfg(feature = "native")]
/// Reports the revocation answer and applies the refreshed plans.
fn absorb_revoke_plan(
    app: &mut App,
    result: Result<String, OpsError>,
    plans: Option<Vec<PlanRow>>,
) {
    match result {
        Ok(message) => app.status = message,
        Err(error) => app.fail(error.message),
    }
    if let Some(plans) = plans {
        app.config_plans = plans;
    }
}

#[cfg(feature = "native")]
/// Shows an inventory write preview for the proposed host.
fn absorb_propose_host(app: &mut App, alias: String, result: Result<String, OpsError>) {
    match result {
        Ok(block) => {
            // Propose, never grant. The preview is the whole of what this
            // does; writing it needs a second keystroke that names the host.
            let mut body: Vec<String> = block.lines().map(ToOwned::to_owned).collect();
            body.push(String::new());
            body.push("press y to write this into the inventory".to_owned());
            app.overlay = Overlay::Confirm {
                plan: format!(
                    "add {alias} to the inventory — this is a grant of access\n\n{}",
                    body.join("\n")
                ),
                then: Box::new(Effect::WriteHost { alias }),
            };
        }
        Err(error) => app.fail(error),
    }
}

#[cfg(feature = "native")]
/// The loop proper, so the restore above runs on every path out of it.
async fn event_loop(
    terminal: &mut ratatui::Terminal<CrosstermBackend<Stdout>>,
    app: &mut App,
    ops: &dyn FleetOps,
    mut signals: TerminalSignals,
) -> Result<(), Box<dyn error::Error>> {
    // Two things may be in flight: the periodic sweep for the view being
    // looked at, and the one action the operator last asked for. Neither
    // holds the state while it waits, so the cockpit draws every frame and
    // reads every key in the meantime — which is the difference between a
    // cockpit that is thinking and one that is frozen.
    //
    // The first fleet sweep is started here rather than awaited, so the
    // cockpit draws its frame immediately instead of showing nothing until
    // the slowest host answers — which on a fleet with a machine switched off
    // is the whole of `connect_timeout`.
    let mut state = EventLoopState {
        sweep: start_sweep(app, ops, SweepMode::Initial),
        action: None,
        revoke_queue: VecDeque::new(),
        retries: RevokeRetryClock::default(),
    };
    // Every way out, a failed draw or key read included, passes through
    // `leave`, so no approval in flight or revocation waiting is dropped
    // with the loop.
    let (mut input, mut input_events) = TerminalInput::start()?;
    let outcome = drive(
        terminal,
        app,
        ops,
        &mut state,
        &mut signals,
        &mut input,
        &mut input_events,
    )
    .await;
    input.stop();
    state.revoke_queue.extend(state.retries.take_all());
    leave(
        app,
        ops,
        &mut state.action,
        &mut state.sweep,
        &mut state.revoke_queue,
    )
    .await;
    outcome
}

#[cfg(feature = "native")]
/// Revocations waiting out a retry delay, on the terminal's monotonic clock.
#[derive(Default)]
struct RevokeRetryClock {
    retries: RevokeRetries,
    due: Vec<(Instant, String)>,
}

#[cfg(feature = "native")]
/// Mutable request and revocation state shared by the event loop and its
/// orderly cleanup path.
struct EventLoopState<'a> {
    action: Option<InFlight<'a>>,
    sweep: Option<InFlight<'a>>,
    revoke_queue: VecDeque<String>,
    retries: RevokeRetryClock,
}

#[cfg(feature = "native")]
enum InputEvent {
    Event(Event),
    Hangup,
    Error(io::Error),
}

#[cfg(feature = "native")]
type InputSender = UnboundedSender<InputEvent>;

/// What the event loop needs from the terminal: a frame, and the two ends
/// of lending it to a foreground program. The cockpit's is the real
/// terminal; a test drives the same loop over one of its own.
#[cfg(feature = "native")]
trait Screen {
    /// Draws the cockpit as `app` describes it.
    fn draw(&mut self, app: &App) -> io::Result<()>;
    /// Leaves raw mode and the alternate screen for a foreground program.
    fn release(&mut self) -> io::Result<()>;
    /// Takes the terminal back and clears what the program left on it.
    fn reclaim(&mut self) -> io::Result<()>;
}

#[cfg(feature = "native")]
impl Screen for ratatui::Terminal<CrosstermBackend<Stdout>> {
    fn draw(&mut self, app: &App) -> io::Result<()> {
        ratatui::Terminal::draw(self, |frame| view::draw(frame, app)).map(|_| ())
    }

    fn release(&mut self) -> io::Result<()> {
        restore_terminal()
    }

    fn reclaim(&mut self) -> io::Result<()> {
        terminal::enable_raw_mode()?;
        execute!(self.backend_mut(), EnterAlternateScreen)?;
        self.clear()
    }
}

#[cfg(feature = "native")]
struct TerminalControl<'a> {
    terminal: &'a mut dyn Screen,
    input: &'a TerminalInput,
}

/// Reads terminal events off the async executor, because crossterm's read
/// never returns once the terminal is gone: signals and the draw that fails
/// on the dead terminal must not wait behind it. The gate makes pausing for a foreground child wait for any current poll/read to
/// finish, then keeps the reader out until the cockpit has taken the terminal
/// back.
#[cfg(feature = "native")]
struct TerminalInput {
    active: Arc<AtomicBool>,
    stopped: Arc<AtomicBool>,
    gate: Arc<Mutex<()>>,
}

#[cfg(feature = "native")]
impl TerminalInput {
    fn start() -> io::Result<(Self, UnboundedReceiver<InputEvent>)> {
        use std::sync::atomic::AtomicBool;

        let active = Arc::new(AtomicBool::new(true));
        let stopped = Arc::new(AtomicBool::new(false));
        let gate = Arc::new(Mutex::new(()));
        let (sender, receiver) = mpsc::unbounded_channel();
        spawn_input_reader(
            Arc::clone(&active),
            Arc::clone(&stopped),
            Arc::clone(&gate),
            sender,
        )?;
        Ok((
            Self {
                active,
                stopped,
                gate,
            },
            receiver,
        ))
    }

    fn pause(&self) {
        self.active.store(false, atomic::Ordering::Release);
        let deadline = time::Instant::now() + Duration::from_secs(1);
        loop {
            match self.gate.try_lock() {
                Ok(guard) => {
                    drop(guard);
                    break;
                }
                Err(TryLockError::Poisoned(error)) => {
                    drop(error.into_inner());
                    break;
                }
                Err(TryLockError::WouldBlock) if time::Instant::now() < deadline => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(TryLockError::WouldBlock) => break,
            }
        }
    }

    fn resume(&self) {
        self.active.store(true, atomic::Ordering::Release);
    }

    /// Asks the reader to end. After a hangup the reader can stay inside
    /// crossterm's retry loop until the process exits; every caller of the
    /// cockpit exits right after `run` returns, so nothing waits for it.
    fn stop(&self) {
        self.stopped.store(true, atomic::Ordering::Release);
    }
}

/// Waits briefly for one terminal event and sends it on. `false` ends the
/// reader: the terminal failed or nobody is listening.
#[cfg(feature = "native")]
fn forward_terminal_event(sender: &InputSender) -> bool {
    let event = match event::poll(Duration::from_millis(200)) {
        Ok(true) => event::read(),
        Ok(false) => return true,
        Err(error) => Err(error),
    };
    match event {
        Ok(event) => sender.send(InputEvent::Event(event)).is_ok(),
        Err(error) => {
            let _ = sender.send(InputEvent::Error(error));
            false
        }
    }
}

#[cfg(feature = "native")]
fn spawn_input_reader(
    active: Arc<AtomicBool>,
    stopped: Arc<AtomicBool>,
    gate: Arc<Mutex<()>>,
    sender: InputSender,
) -> io::Result<()> {
    thread::Builder::new()
        .name("spacedeck-terminal-input".to_owned())
        .spawn(move || {
            use std::sync::atomic::Ordering;

            while !stopped.load(Ordering::Acquire) {
                if !active.load(Ordering::Acquire) {
                    thread::sleep(Duration::from_millis(10));
                    continue;
                }
                let _gate = gate.lock().unwrap_or_else(PoisonError::into_inner);
                if !active.load(Ordering::Acquire) {
                    continue;
                }
                if !forward_terminal_event(&sender) {
                    break;
                }
            }
        })?;
    Ok(())
}

#[cfg(feature = "native")]
impl Drop for TerminalInput {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(feature = "native")]
impl RevokeRetryClock {
    /// Notes how a revocation ended: a retryable failure is scheduled again
    /// (and says so), anything else forgets the token.
    fn record(&mut self, app: &mut App, outcome: Option<(String, Option<bool>)>, now: Instant) {
        let Some((token, failure)) = outcome else {
            return;
        };
        match failure {
            None => self.retries.settled(&token),
            Some(retryable) => {
                if let Some(delay) = self.retries.failed(&token, retryable) {
                    app.status =
                        format!("plan revocation failed; retrying in {}s", delay.as_secs());
                    self.due.push((now + delay, token));
                } else {
                    "plan revocation failed; the plan expires on its own"
                        .clone_into(&mut app.status);
                }
            }
        }
    }

    /// Moves every revocation whose wait is over into `queue`.
    fn release_due(&mut self, now: Instant, queue: &mut VecDeque<String>) {
        self.due.retain(|(due, token)| {
            if *due > now {
                return true;
            }
            if !queue.contains(token) {
                queue.push_back(token.clone());
            }
            false
        });
    }

    /// Every revocation still waiting, for one last attempt on the way out.
    fn take_all(&mut self) -> Vec<String> {
        self.due.clear();
        self.retries.take_all()
    }
}

#[cfg(feature = "native")]
/// The token a finished revocation was for, and how it failed (`Some` with
/// whether a retry may help) or `None` when it succeeded.
fn revocation_outcome(in_flight: &InFlight<'_>, answer: &Answer) -> Option<(String, Option<bool>)> {
    let Answer::RevokePlan { result, .. } = answer else {
        return None;
    };
    let token = in_flight.approved_plan_token.clone()?;
    Some((token, result.as_ref().err().map(|error| error.retryable)))
}

#[cfg(feature = "native")]
async fn drive<'a>(
    terminal: &mut dyn Screen,
    app: &mut App,
    ops: &'a dyn FleetOps,
    state: &mut EventLoopState<'a>,
    signals: &mut TerminalSignals,
    input: &mut TerminalInput,
    input_events: &mut UnboundedReceiver<InputEvent>,
) -> Result<(), Box<dyn error::Error>> {
    let mut fresh = Freshness::default();
    let mut last_refresh = Instant::now();
    let mut watch_heartbeat_due =
        Instant::now() + Duration::from_secs(spacedeck_ops::WATCH_HEARTBEAT_SECS);
    loop {
        begin_frame(app, ops);
        terminal.draw(app)?;
        settle_in_flight(app, &mut fresh, ops, state).await;
        start_due_work(app, ops, state, &mut watch_heartbeat_due);
        let EventLoopState {
            action,
            sweep,
            revoke_queue,
            ..
        } = state;

        // Poll briefly while something is running so the frame rate stays
        // high enough for the marker to read as motion; the long poll is what
        // keeps an idle cockpit from spinning the CPU.
        let poll_for =
            event_poll_timeout_millis(sweep.is_some(), action.is_some(), app.live.is_some());
        let incoming = wait_for_input(input_events, signals, poll_for).await;
        match incoming {
            Some(InputEvent::Event(Event::Key(key))) => {
                let mut controls = TerminalControl {
                    terminal: &mut *terminal,
                    input,
                };
                if handle_key_event(&mut controls, app, ops, action, sweep, revoke_queue, key)
                    .await?
                {
                    return Ok(());
                }
            }
            Some(InputEvent::Hangup) => return Ok(()),
            None | Some(InputEvent::Event(_)) => {}
            Some(InputEvent::Error(error)) => return Err(error.into()),
        }

        // Paused while a text field has focus and while a modal is up: a
        // table that re-sorts under the cursor mid-keystroke is how the wrong
        // job gets cancelled, and a confirmation whose plan changes while it
        // is being read is not a confirmation.
        // The one overlay the timer may refresh under: a peek being watched
        // (`w` on the Sessions view), which is a detail pane by construction
        // and asks to be re-read.
        let repeek = repeek_wanted(app);
        refresh_if_due(app, ops, sweep, &mut last_refresh, repeek);
    }
}

#[cfg(feature = "native")]
/// Starts a frame: drains live output, reads the clock and arms the refresh.
fn begin_frame(app: &mut App, ops: &dyn FleetOps) {
    app.drain_live();
    app.busy = app.request_state.busy() || app.live.is_some();
    // Per frame rather than once: the cockpit stays open for hours, and a
    // clock read at start-up would have the job table ageing backwards
    // relative to the wall.
    app.now_ms = wall_clock_ms();
    if app.refresh_deadline_ms.is_none()
        && let Some(now) = app.now_ms
    {
        app.schedule_refresh(now, ops.refresh_interval());
    }
}

#[cfg(feature = "native")]
/// Waits one short tick on whatever is in flight and applies an answer that
/// arrived.
///
/// Whatever is in flight is polled between frames instead of being awaited.
/// Awaiting used to stop the loop dead: no redraw and no key read for the
/// duration, so the `busy` marker the view already knew how to draw could
/// never appear on screen, and a keypress during a refresh was noticed a
/// second later.
async fn settle_in_flight<'a>(
    app: &mut App,
    fresh: &mut Freshness,
    ops: &'a dyn FleetOps,
    state: &mut EventLoopState<'a>,
) {
    let EventLoopState {
        action,
        sweep,
        revoke_queue,
        retries,
    } = state;
    if sweep.is_none() && action.is_none() {
        return;
    }
    tokio::select! {
        biased;
        answer = poll_slot(action) => {
            if let Some(in_flight) = action.take()
            {
                let outcome = revocation_outcome(&in_flight, &answer);
                revoke_queue.extend(finish_request(app, fresh, ops, &in_flight, answer));
                retries.record(app, outcome, Instant::now());
            }
        }
        answer = poll_slot(sweep) => {
            // Sweeps carry reads, never plans; should one ever return
            // a plan, it must not displace an action still in flight.
            if let Some(in_flight) = sweep.take()
            {
                revoke_queue.extend(finish_request(app, fresh, ops, &in_flight, answer));
            }
        }
        () = tokio_time::sleep(Duration::from_millis(30)) => {}
    }
}

#[cfg(feature = "native")]
/// Fills an empty action slot with the next queued revocation, or with a
/// watch heartbeat that is due.
fn start_due_work<'a>(
    app: &mut App,
    ops: &'a dyn FleetOps,
    state: &mut EventLoopState<'a>,
    watch_heartbeat_due: &mut Instant,
) {
    let EventLoopState {
        action,
        revoke_queue,
        retries,
        ..
    } = state;
    retries.release_due(Instant::now(), revoke_queue);
    if action.is_none()
        && let Some(token) = revoke_queue.pop_front()
    {
        *action = start_fenced(app, ops, &Effect::RevokePlan { token });
    }

    // Keep an attached watch alive without making the operator remember a
    // lease protocol. The heartbeat also fetches the bounded status/event
    // snapshot, so progress and a transition to unsupervised are visible
    // on the Sync view even while no key is pressed.
    if action.is_none() && watch_heartbeat_wanted(app) && Instant::now() >= *watch_heartbeat_due {
        let started = start_fenced(app, ops, &Effect::WatchHeartbeat);
        if started.is_some() {
            *watch_heartbeat_due =
                Instant::now() + Duration::from_secs(spacedeck_ops::WATCH_HEARTBEAT_SECS);
        }
        *action = started;
    }
}

#[cfg(feature = "native")]
/// Whether an attached watch is in a state that needs its lease renewed.
fn watch_heartbeat_wanted(app: &App) -> bool {
    app.watch_operation.is_some()
        && app.watch_lifecycle.is_some_and(|lifecycle| {
            matches!(
                lifecycle,
                WatchLifecycle::Starting | WatchLifecycle::Running | WatchLifecycle::Stopping
            )
        })
}

#[cfg(feature = "native")]
/// Whether the timer may re-read a peek that is being watched.
fn repeek_wanted(app: &App) -> bool {
    app.view == View::Sessions
        && app.repeek
        && matches!(app.overlay, Overlay::Detail { .. })
        && app.last_peek.is_some()
}

#[cfg(feature = "native")]
fn refresh_if_due<'a>(
    app: &mut App,
    ops: &'a dyn FleetOps,
    sweep: &mut Option<InFlight<'a>>,
    last_refresh: &mut Instant,
    repeek: bool,
) {
    let idle = app.input.is_none() && (matches!(app.overlay, Overlay::None) || repeek);
    if last_refresh.elapsed() >= ops.refresh_interval() && sweep.is_none() && idle {
        *last_refresh = Instant::now();
        if let Some(now) = app.now_ms {
            app.schedule_refresh(now, ops.refresh_interval());
        }
        let mode = if repeek {
            SweepMode::Repeek
        } else {
            SweepMode::Initial
        };
        *sweep = start_sweep(app, ops, mode);
    }
}

#[cfg(feature = "native")]
async fn wait_for_input(
    input_events: &mut UnboundedReceiver<InputEvent>,
    signals: &mut TerminalSignals,
    poll_for: u64,
) -> Option<InputEvent> {
    #[cfg(unix)]
    {
        tokio::select! {
            biased;
            _ = signals.interrupt.recv() => Some(InputEvent::Hangup),
            _ = signals.hangup.recv() => Some(InputEvent::Hangup),
            _ = signals.terminate.recv() => Some(InputEvent::Hangup),
            event = input_events.recv() => event,
            () = tokio_time::sleep(Duration::from_millis(poll_for)) => None,
        }
    }
    #[cfg(not(unix))]
    {
        let _ = signals;
        tokio::select! {
            event = input_events.recv() => event,
            () = tokio::time::sleep(std::time::Duration::from_millis(poll_for)) => None,
        }
    }
}

#[cfg(feature = "native")]
async fn handle_key_event<'a>(
    controls: &mut TerminalControl<'_>,
    app: &mut App,
    ops: &'a dyn FleetOps,
    action: &mut Option<InFlight<'a>>,
    sweep: &mut Option<InFlight<'a>>,
    revoke_queue: &mut VecDeque<String>,
    key: KeyEvent,
) -> Result<bool, Box<dyn error::Error>> {
    if key.kind == KeyEventKind::Release {
        return Ok(false);
    }
    if key.modifiers.contains(KeyModifiers::CONTROL)
        && let Some(quit) = control_key(app, ops, action, key.code).await
    {
        return Ok(quit);
    }
    let Some(mapped) = map_key(&key) else {
        return Ok(false);
    };
    match apply_key(app, ops, action, sweep, revoke_queue, mapped) {
        KeyOutcome::Quit => Ok(true),
        // The one effect the event loop performs itself: it needs the
        // terminal, which `start` does not hold.
        KeyOutcome::Exec { what, how } => hand_over(controls, app, ops, &what, how)
            .await
            .map(|()| false),
        KeyOutcome::Done => Ok(false),
    }
}

#[cfg(feature = "native")]
/// The two control chords the loop reads itself; `Some(quit)` when `code`
/// was one of them, `None` to leave the key to the key map.
async fn control_key(
    app: &mut App,
    ops: &dyn FleetOps,
    action: &mut Option<InFlight<'_>>,
    code: KeyCode,
) -> Option<bool> {
    match code {
        // In raw mode Ctrl-C is a keystroke, not a signal, and before this it
        // was a keystroke nobody read. Dropping the future closes the SSH
        // channel; the remote outcome is unknown, so say so. With nothing in
        // flight it is the conventional way out, and quits.
        KeyCode::Char('c') => Some(abandon_on_ctrl_c(app, ops, action).await),
        // Ctrl-T switches field in the run view.
        KeyCode::Char('t') => {
            app.toggle_run_field();
            Some(false)
        }
        _ => None,
    }
}

#[cfg(feature = "native")]
/// Ctrl-C: quits when nothing that mutates is out (returns `true`), else
/// abandons the action or live run and says its outcome is unknown.
async fn abandon_on_ctrl_c(
    app: &mut App,
    ops: &dyn FleetOps,
    action: &mut Option<InFlight<'_>>,
) -> bool {
    if ctrl_c_quits(
        action.as_ref().map(|in_flight| &in_flight.ticket),
        app.live.is_some(),
    ) {
        // A read in the action slot is dropped as a sweep would be: its
        // answer changes nothing, so there is nothing to warn about.
        app.quit = true;
        return true;
    }
    if let Some(in_flight) = action.take() {
        app.finish_request(&in_flight.ticket, RequestCompletion::Unchanged);
        if let Some(token) = in_flight.approved_plan_token {
            // Ctrl-C drops the request channel. The server may not have
            // consumed this approval, so revoke it before abandoning.
            let _ = ops.revoke_plan(&token).await;
        }
        app.fail(
            "abandoned on ctrl-c: whatever was started may still be \
             running, and the audit log has no entry for it",
        );
    } else if app.live.is_some() {
        // Dropping the receiver asks the streaming worker to stop sending.
        app.abandon_live_run();
        app.fail(
            "abandoned on ctrl-c: whatever was started may still be \
             running, and the audit log has no entry for it",
        );
    }
    false
}

#[cfg(feature = "native")]
/// What a mapped key left for the caller that holds the terminal.
enum KeyOutcome {
    Quit,
    Exec { what: ExecTarget, how: Placement },
    Done,
}

#[cfg(feature = "native")]
/// Applies one mapped key to the app and the two request slots.
fn apply_key<'a>(
    app: &mut App,
    ops: &'a dyn FleetOps,
    action: &mut Option<InFlight<'a>>,
    sweep: &mut Option<InFlight<'a>>,
    revoke_queue: &mut VecDeque<String>,
    mapped: Key,
) -> KeyOutcome {
    let busy = action.is_some() || app.live.is_some();
    // `y` would dismiss the confirmation and then be refused below, losing
    // the approval with nothing on screen to give it again. The slot is often
    // only a watch heartbeat, so the confirmation stays up for a second `y`.
    if busy
        && mapped == Key::Char('y')
        && matches!(app.overlay, Overlay::Confirm { .. })
        && !app.confirmation_expired()
    {
        app.fail("still waiting on the last action; press y again when it finishes");
        return KeyOutcome::Done;
    }
    let before = app.view;
    let effect = app.on_key(mapped);
    if app.quit {
        return KeyOutcome::Quit;
    }
    note_usage(ops, before, app.view, &effect);
    if let Effect::Exec { what, how } = effect {
        return KeyOutcome::Exec { what, how };
    }
    place_effect(app, ops, action, sweep, revoke_queue, busy, &effect);
    KeyOutcome::Done
}

#[cfg(feature = "native")]
/// Starts a key's effect in the slot it belongs to, queues its revocation, or
/// refuses it while an action is out.
fn place_effect<'a>(
    app: &mut App,
    ops: &'a dyn FleetOps,
    action: &mut Option<InFlight<'a>>,
    sweep: &mut Option<InFlight<'a>>,
    revoke_queue: &mut VecDeque<String>,
    busy: bool,
    effect: &Effect,
) {
    if busy && !matches!(effect, Effect::None) && request_spec(effect).0 != RequestKind::Action {
        // A read asked for while an action is out — the refresh of a view
        // just switched to — goes to the sweep slot instead of being
        // refused. Refusing it left the new view unread until the next
        // timer, with "still waiting on the last action" as its only text.
        *sweep = start_fenced(app, ops, effect);
    } else if let (true, Effect::RevokePlan { token }) = (busy, effect) {
        // A declined or expired plan is withdrawn after the action, never
        // dropped: the plan stays spendable until revoked or expired.
        revoke_queue.push_back(token.clone());
    } else if busy && !matches!(effect, Effect::None) {
        // One action at a time. A second fan-out stacked behind a slow one
        // would land on a screen the operator is no longer looking at.
        app.fail("still waiting on the last action; ctrl-c abandons it");
    } else {
        let started = start_fenced(app, ops, effect);
        // A manual refresh of the same view supersedes an automatic sweep
        // already waiting in the other slot. Dropping that future lets
        // later automatic refreshes start.
        if started.as_ref().is_some_and(|next| {
            sweep
                .as_ref()
                .is_some_and(|current| current.ticket.kind == next.ticket.kind)
        }) {
            *sweep = None;
        }
        *action = started;
    }
}

/// Whether Ctrl-C quits: yes, unless a mutation or a live run is out.
///
/// A read in the action slot (the refresh of a view just switched to) used to
/// block the quit and draw the mutation's "may still be running, no audit
/// entry" sentence, while `q` in the same state quit at once.
#[cfg(feature = "native")]
fn ctrl_c_quits(action: Option<&RequestTicket>, live: bool) -> bool {
    !live && !action.is_some_and(|ticket| ticket.mutating)
}

/// The crossterm event poll timeout in milliseconds.
///
/// Poll briefly (10 ms) while something is running so the frame rate stays
/// high enough for the marker to read as motion; the long poll (200 ms) is what
/// keeps an idle cockpit from spinning the CPU. An active live run streams output
/// without an action ticket, so it must short-poll too or live output lags behind
/// remote execution.
#[cfg(feature = "native")]
#[must_use]
const fn event_poll_timeout_millis(sweep: bool, action: bool, live: bool) -> u64 {
    if sweep || action || live { 10 } else { 200 }
}

/// The wall clock, in milliseconds since the Unix epoch.
///
/// Native only. `spacedeck_tui` also compiles for `wasm32-unknown-unknown`,
/// where `SystemTime::now` panics, so the browser cockpit supplies its own and
/// this never appears in a shared path.
#[cfg(feature = "native")]
fn wall_clock_ms() -> Option<u64> {
    SystemTime::now()
        .duration_since(time::UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_millis()).ok())
}

#[cfg(feature = "native")]
/// Polls an optional in-flight future; an empty slot never completes.
///
/// So that a `select!` over two slots needs no arms for the four ways they
/// can be empty.
async fn poll_slot(slot: &mut Option<InFlight<'_>>) -> Answer {
    match slot {
        Some(in_flight) => in_flight.future.as_mut().await,
        None => future::pending().await,
    }
}

#[cfg(feature = "native")]
/// The way out of the event loop: abandons both slots and sends every
/// revocation still waiting, each token once, so no plan this cockpit dropped
/// outlives it unrevoked unless its revocation fails.
async fn leave(
    app: &mut App,
    ops: &dyn FleetOps,
    action: &mut Option<InFlight<'_>>,
    sweep: &mut Option<InFlight<'_>>,
    revoke_queue: &mut VecDeque<String>,
) {
    let mut sent = Vec::new();
    sent.extend(abandon_inflight(app, ops, action).await);
    sent.extend(abandon_inflight(app, ops, sweep).await);
    for token in revoke_queue.drain(..) {
        if !sent.contains(&token) {
            let _ = ops.revoke_plan(&token).await;
            sent.push(token);
        }
    }
}

#[cfg(feature = "native")]
/// Returns the approval it revoked, if any.
async fn abandon_inflight(
    app: &mut App,
    ops: &dyn FleetOps,
    slot: &mut Option<InFlight<'_>>,
) -> Option<String> {
    let in_flight = slot.take()?;
    app.finish_request(&in_flight.ticket, RequestCompletion::Unchanged);
    // The request outcome is unknown after its channel is dropped. Revoke
    // its still-live approval once before leaving.
    let token = in_flight.approved_plan_token?;
    let _ = ops.revoke_plan(&token).await;
    Some(token)
}

/// Hands a terminal to a program, and takes it back afterwards.
///
/// Blocking is the point when the cockpit is suspending: it must not repaint
/// over a login shell, and the refresh timer must not fire behind it, so the
/// whole loop stops until the operator exits — the same bargain every terminal
/// tool that shells out makes.
///
/// Inside zellij the bargain is different and better: the multiplexer is asked
/// for a pane, the cockpit keeps drawing, and only an editor replaces the
/// cockpit's own pane (because `E` and `e` need a return point).
///
/// The restore is unconditional. Whatever the program did to the terminal, the
/// cockpit has to come back to a usable one, so raw mode and the alternate
/// screen are re-entered even when the command could not be started at all.
#[cfg(feature = "native")]
async fn hand_over(
    controls: &mut TerminalControl<'_>,
    app: &mut App,
    ops: &dyn FleetOps,
    what: &ExecTarget,
    how: Placement,
) -> Result<(), Box<dyn error::Error>> {
    let (inner, label) = match resolve_exec(app, ops, what).await {
        Ok(pair) => pair,
        Err(message) => {
            app.status = message;
            return Ok(());
        }
    };
    let argv = crate::placed_argv(&inner, how, &label);
    let host = match what {
        ExecTarget::Shell { host } | ExecTarget::Attach { host, .. } => Some(host.as_str()),
        _ => None,
    };

    // A zellij pane runs beside the cockpit, so the terminal never changes
    // hands and there is nothing to restore.
    if !matches!(how, Placement::Suspend) {
        app.status = exec_status(
            &label,
            run_foreground(ops, host, &argv),
            ["opened", "zellij exited", "could not ask zellij for a pane"],
        );
        return Ok(());
    }

    // The terminal changes hands: the same teardown as the end of the run,
    // and on the way back an error returns through `run`'s guard.
    controls.input.pause();
    controls.terminal.release()?;

    println!("spacedeck: {label}  (exit to return to the cockpit)");
    let outcome = run_foreground(ops, host, &argv);

    controls.terminal.reclaim()?;
    controls.input.resume();

    app.status = exec_status(&label, outcome, ["closed", "exited", "could not start it"]);
    Ok(())
}

#[cfg(feature = "native")]
/// Runs the backend's foreground command to completion.
fn run_foreground(
    ops: &dyn FleetOps,
    host: Option<&str>,
    argv: &[String],
) -> Result<ExitStatus, String> {
    ops.foreground_command(host.unwrap_or(""), argv)
        .and_then(|mut command| command.status().map_err(|error| error.to_string()))
}

#[cfg(feature = "native")]
/// The status line for a finished hand-over; `words` are the phrases for
/// success, a non-zero exit and a program that could not start.
fn exec_status(
    label: &str,
    outcome: Result<ExitStatus, String>,
    [done, exited, not_started]: [&str; 3],
) -> String {
    match outcome {
        Ok(status) if status.success() => format!("{label}: {done}"),
        Ok(status) => format!("{label}: {exited} {status}"),
        Err(error) => format!("{label}: {not_started}: {error}"),
    }
}

/// Turns a named intent into an argv and a label.
///
/// This is where the inventory, the environment and the filesystem are allowed
/// to matter, and the state machine deliberately has none of them.
#[cfg(feature = "native")]
async fn resolve_exec(
    app: &App,
    ops: &dyn FleetOps,
    what: &ExecTarget,
) -> Result<(Vec<String>, String), String> {
    match what {
        ExecTarget::Shell { host } => shell_command(ops, host),
        ExecTarget::Attach {
            host,
            session,
            backend,
        } => attach_command(ops, host, session, backend).await,
        ExecTarget::EditConfig => edit_config_command(ops),
        ExecTarget::EditManifest { path } => Ok((vec![editor(), path.clone()], path.clone())),
        ExecTarget::EditLog { job, text } => {
            let _ = app;
            edit_log_command(job, text)
        }
        ExecTarget::EditOutput { hosts, text } => {
            let _ = app;
            edit_output_command(hosts, text)
        }
    }
}

#[cfg(feature = "native")]
/// The argv and label that open a shell on `host`.
fn shell_command(ops: &dyn FleetOps, host: &str) -> Result<(Vec<String>, String), String> {
    let target = ops
        .ssh_target(host)
        .ok_or_else(|| format!("cannot open a shell on {host} from this backend"))?;
    Ok((vec!["ssh".to_owned(), target], host.to_owned()))
}

#[cfg(feature = "native")]
/// The argv and label that open the editor on the configuration file.
fn edit_config_command(ops: &dyn FleetOps) -> Result<(Vec<String>, String), String> {
    let path = ops
        .config_path()
        .ok_or_else(|| "this backend has no configuration file to edit".to_owned())?;
    Ok((vec![editor(), path], "config.toml".to_owned()))
}

#[cfg(feature = "native")]
/// The editor a hand-over opens: `$VISUAL`, then `$EDITOR`, then `vi`.
fn editor() -> String {
    env::var("VISUAL")
        .or_else(|_| env::var("EDITOR"))
        .unwrap_or_else(|_| "vi".to_owned())
}

#[cfg(feature = "native")]
/// The argv and label that attach a terminal to a remote session.
async fn attach_command(
    ops: &dyn FleetOps,
    host: &str,
    session: &str,
    backend: &str,
) -> Result<(Vec<String>, String), String> {
    let argv = ops
        .attach_argv_async(host, session, backend)
        .await
        .map_err(|error| error.message)?
        .ok_or_else(|| {
            format!("cannot attach to {backend} session {host}/{session} from this backend")
        })?;
    Ok((argv, format!("{host}/{session}")))
}

#[cfg(feature = "native")]
/// Writes a job's log text to a private file and names the editor on it.
fn edit_log_command(job: &str, text: &str) -> Result<(Vec<String>, String), String> {
    // Written out rather than piped: an editor wants a file it can
    // search, page and copy from, and a temporary one is cheaper than a
    // pager nobody asked for.
    //
    // Into a mode-0700 directory of this user's own, not straight into
    // a world-writable `/tmp`. The path would otherwise be predictable
    // — one per job id — so another user on a shared host could plant a
    // symlink there and have the cockpit write a job's output wherever
    // that link pointed. The same `statedir` helper the job engine uses
    // for its own state, for the same reason.
    edit_state_file_command(
        "log",
        "logs",
        &format!("{}.log", log_file_stem(job)),
        text,
        format!("log {job}"),
    )
}

#[cfg(feature = "native")]
/// The file name stem for a job's log: the job id with every character that
/// is not ASCII alphanumeric replaced, or `job` when nothing is left.
fn log_file_stem(job: &str) -> String {
    let safe_job = safe_file_stem(job);
    if safe_job.is_empty() {
        "job".to_owned()
    } else {
        safe_job
    }
}

#[cfg(feature = "native")]
/// `text` with every character that is not ASCII alphanumeric replaced by `_`,
/// so it can name a file.
fn safe_file_stem(text: &str) -> String {
    text.chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character
            } else {
                '_'
            }
        })
        .collect::<String>()
}

#[cfg(feature = "native")]
/// Writes a folded run answer to a private file and names the editor on it.
fn edit_output_command(hosts: &str, text: &str) -> Result<(Vec<String>, String), String> {
    let safe_hosts = safe_file_stem(hosts);
    edit_state_file_command(
        "output",
        "outputs",
        &format!("run-{safe_hosts}.out"),
        text,
        format!("run output {hosts}"),
    )
}

#[cfg(feature = "native")]
/// Writes `text` to the file `name` in the private state subdirectory
/// `subdir` and names the editor on it under `label`; `what` names the text
/// when there is no state directory to write it into.
fn edit_state_file_command(
    what: &str,
    subdir: &str,
    name: &str,
    text: &str,
    label: String,
) -> Result<(Vec<String>, String), String> {
    let dir = AuditLog::default_path()
        .and_then(|path| path.parent().map(Path::to_path_buf))
        .ok_or_else(|| format!("no state directory to write the {what} into"))?
        .join(subdir);
    write_editor_file(&dir, name, text)
        .map(|path| (vec![editor(), path.display().to_string()], label))
}

#[cfg(feature = "native")]
/// Creates the private directory `dir` and writes `text` to `name` inside it.
fn write_editor_file(dir: &Path, name: &str, text: &str) -> Result<PathBuf, String> {
    use std::io::Write as _;
    statedir::create_private_dir(dir)
        .map_err(|e| format!("could not create {}: {e}", dir.display()))?;
    let path = dir.join(name);
    let mut file = statedir::open_private(&path, false)
        .map_err(|e| format!("could not write {}: {e}", path.display()))?;
    file.write_all(text.as_bytes())
        .map_err(|e| format!("could not write {}: {e}", path.display()))?;
    Ok(path)
}

#[cfg(feature = "native")]
/// Maps a crossterm key onto the cockpit's own small vocabulary.
///
/// A Ctrl- or Alt-modified character maps to nothing. It used to map to the
/// bare letter, so terminal and multiplexer habits — Ctrl-P, Ctrl-W, or an Esc
/// that tmux merged with the next key into Alt — ran ping, a watch, or
/// whatever that letter does. The chords the cockpit does bind (Ctrl-C,
/// Ctrl-T) are matched before this is reached.
fn map_key(key: &KeyEvent) -> Option<Key> {
    match key.code {
        KeyCode::Char(c) => (!key
            .modifiers
            .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SUPER))
        .then_some(Key::Char(c)),
        code => map_named_key(code),
    }
}

#[cfg(feature = "native")]
/// Maps a key that is not a character onto the cockpit's vocabulary.
fn map_named_key(code: KeyCode) -> Option<Key> {
    Some(match code {
        KeyCode::Enter => Key::Enter,
        KeyCode::Esc => Key::Esc,
        KeyCode::Tab => Key::Tab,
        KeyCode::BackTab => Key::BackTab,
        KeyCode::Backspace => Key::Backspace,
        KeyCode::Up => Key::Up,
        KeyCode::Down => Key::Down,
        _ => return None,
    })
}

/// Folds a finished fleet sweep into the state.
///
/// Split out because the sweep is started in one place and collected in
/// another: the event loop polls it between frames so the cockpit stays live
/// while it runs, and `perform` awaits it when an operator asked for it
/// directly. Both have to reach the same state, so there is one copy of how.
#[cfg(feature = "native")]
fn absorb_fleet(app: &mut App, result: Result<Vec<HostSample>, String>) {
    match result {
        Ok(hosts) => {
            let count = hosts.len();
            let down = hosts.iter().filter(|h| !h.reachable).count();
            app.absorb_fleet(hosts);
            app.status = if down == 0 {
                format!("{count} host(s), all reachable")
            } else {
                format!("{count} host(s), {down} unreachable")
            };
        }
        Err(error) => app.fail(error),
    }
}

/// Puts a string on the system clipboard with OSC 52.
///
/// Chosen because it is the one mechanism that works through ssh and inside
/// zellij: the escape sequence travels to whatever terminal emulator the person
/// is actually sitting at, so a job id copied from a cockpit running on a
/// remote host lands in the local clipboard. An X11 or Wayland clipboard
/// library would copy into the *fleet host's* clipboard, which nobody can
/// paste from.
///
/// # Errors
///
/// Whatever writing to the terminal did.
#[cfg(feature = "native")]
fn yank(text: &str) -> Result<(), String> {
    use base64::Engine as _;
    use std::io::Write as _;

    let encoded = general_purpose::STANDARD.encode(text.as_bytes());
    let mut out = io::stdout();
    write!(out, "\x1b]52;c;{encoded}\x07").map_err(|e| format!("could not copy: {e}"))?;
    out.flush().map_err(|e| format!("could not copy: {e}"))
}

#[cfg(test)]
include!("tests.rs");
