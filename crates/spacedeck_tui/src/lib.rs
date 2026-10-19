//! The terminal cockpit.
//!
//! Seven views over one fleet: hosts, jobs, one job's log, an interactive
//! fan-out, the sync profiles, terminal sessions and the configuration. The
//! crate is split three ways on purpose — [`ops`] is where data comes from,
//! [`app`] is what the cockpit knows, and [`view`] is what it draws — so that
//! the parts a person judges the product by can be tested without a terminal
//! or a fleet.
//!
//! That split is also what the web cockpit needs: under
//! `wasm32-unknown-unknown` the core is types only and the data source becomes
//! an HTTP API, so `ops` gains a second implementation and `app` and `view` are
//! reused untouched. One UI codebase, two targets; view-layer divergence would
//! be a bug rather than a feature.

pub mod adapter;
pub mod app;
pub mod ops;
#[cfg(feature = "http")]
pub mod remote;
pub mod view;

#[cfg(feature = "native")]
use std::time::Instant;

#[cfg(all(feature = "native", unix))]
use futures::FutureExt as _;

#[cfg(feature = "native")]
use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
#[cfg(feature = "native")]
use crossterm::execute;
#[cfg(feature = "native")]
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};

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
    fn enter() -> std::io::Result<Self> {
        Self::enter_with(|| execute!(std::io::stdout(), EnterAlternateScreen))
    }

    /// [`Self::enter`] with the step after raw mode supplied, so a test can
    /// fail it.
    fn enter_with(screen: impl FnOnce() -> std::io::Result<()>) -> std::io::Result<Self> {
        enable_raw_mode()?;
        let guard = Self { armed: true };
        screen()?;
        Ok(guard)
    }

    /// Restores the terminal now and reports what `Drop` would swallow.
    fn restore(mut self) -> std::io::Result<()> {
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

/// Leaves raw mode and the alternate screen and shows the cursor.
///
/// Each step runs whatever the one before it returned, so one failed write
/// cannot leave the others in place; the first failure is reported. Raw mode
/// goes first because it has the widest effect on the shell. `ratatui::restore`
/// is not used: it stops at the first failure and never shows the cursor.
#[cfg(feature = "native")]
fn restore_terminal() -> std::io::Result<()> {
    let raw = disable_raw_mode();
    let screen = execute!(std::io::stdout(), LeaveAlternateScreen);
    let cursor = execute!(std::io::stdout(), crossterm::cursor::Show);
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
    let report = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let _ = restore_terminal();
        report(info);
    }));
}

pub use app::{
    App, BROWSER_ENV_INVALID, ConfirmationMeta, Effect, ExecTarget, Key, OverlayKind, PendingPlan,
    Placement, RequestKind, RequestState, RequestTicket, SelectionIdentity, View,
    display_run_environment, parse_browser_environment,
};
pub use ops::{CapacityRow, FleetOps, JobRow, Listing, LogChunk, RunAnswer, RunRow, SyncRow};

#[cfg(feature = "native")]
pub use ops::NativeOps;

#[cfg(feature = "http")]
pub use remote::HttpOps;

/// How often the cockpit re-reads the fleet while it is showing.
///
/// The sampler's own TTL is what actually bounds the cost — several viewers
/// share one probe stream, so a fast redraw does not become fan-out
/// amplification against the targets. `tui.refresh` overrides it.
pub const REFRESH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);

/// The colour scheme, with `NO_COLOR` overriding the configuration.
///
/// `NO_COLOR` is honoured because it is the one convention every terminal tool
/// is expected to follow and because the answer is unambiguous: the operator
/// has said, for every program on this machine, that colour is not wanted. It
/// costs nothing here, since colour is never the only carrier of state — a
/// job's status is a word, an unreachable host says "unreachable".
///
/// <https://no-color.org>
#[must_use]
pub fn resolve_theme(configured: spacedeck::inventory::Theme) -> spacedeck::inventory::Theme {
    theme_for(
        configured,
        std::env::var_os("NO_COLOR").is_some_and(|v| !v.is_empty()),
    )
}

/// The decision itself, with the environment as a parameter.
#[must_use]
pub fn theme_for(
    configured: spacedeck::inventory::Theme,
    no_color: bool,
) -> spacedeck::inventory::Theme {
    if no_color {
        spacedeck::inventory::Theme::Mono
    } else {
        configured
    }
}

/// Where the cockpit should open a shell, an attach or an editor.
///
/// `auto` resolves here rather than in the state machine, because it is a
/// question about this process's environment: the fleet's shells auto-attach a
/// zellij session on every interactive login, so the cockpit is nearly always
/// *inside* one — and inside a multiplexer, suspending the whole cockpit to
/// hand over the terminal is the wrong default. The multiplexer exists to hold
/// both.
#[must_use]
pub fn resolve_placement(configured: spacedeck::inventory::OpenIn) -> Placement {
    placement_for(configured, std::env::var_os("ZELLIJ").is_some())
}

/// The decision itself, with the environment as a parameter.
///
/// Split out because the workspace forbids `unsafe` and setting an
/// environment variable is `unsafe` in this edition — so a test that wanted to
/// drive the `$ZELLIJ` case could not. Making the input explicit is a better
/// answer than an exception to that rule.
#[must_use]
pub fn placement_for(configured: spacedeck::inventory::OpenIn, inside_zellij: bool) -> Placement {
    use spacedeck::inventory::OpenIn;
    // A placement that names a pane outside zellij has nothing to ask for one,
    // so it falls back rather than failing: the operator asked to open a shell,
    // and where it lands is the smaller half of that.
    if !inside_zellij {
        return Placement::Suspend;
    }
    match configured {
        OpenIn::Auto | OpenIn::Pane => Placement::Pane,
        OpenIn::Tab => Placement::Tab,
        OpenIn::Floating => Placement::Floating,
        OpenIn::Suspend => Placement::Suspend,
    }
}

/// The argv that puts `inner` where `how` says, as a zellij invocation.
///
/// Every flag here was measured against zellij 0.45.1 rather than recalled.
/// `--close-on-exit` so a finished shell does not leave a dead pane; for an
/// editor, `--in-place --blocking --close-replaced-pane`, which replaces the
/// cockpit's own pane until the editor exits and is what makes "on return"
/// mean anything.
#[must_use]
pub fn placed_argv(inner: &[String], how: Placement, label: &str) -> Vec<String> {
    let mut argv: Vec<String> = match how {
        Placement::Suspend => return inner.to_vec(),
        Placement::Pane => vec![
            "zellij".to_owned(),
            "run".to_owned(),
            "--name".to_owned(),
            label.to_owned(),
            "--close-on-exit".to_owned(),
            "--direction".to_owned(),
            "right".to_owned(),
        ],
        Placement::Floating => vec![
            "zellij".to_owned(),
            "run".to_owned(),
            "--name".to_owned(),
            label.to_owned(),
            "--close-on-exit".to_owned(),
            "--floating".to_owned(),
        ],
        Placement::Tab => vec![
            "zellij".to_owned(),
            "run".to_owned(),
            "--name".to_owned(),
            label.to_owned(),
            "--close-on-exit".to_owned(),
        ],
        Placement::InPlace => vec![
            "zellij".to_owned(),
            "run".to_owned(),
            "--name".to_owned(),
            label.to_owned(),
            "--in-place".to_owned(),
            "--blocking".to_owned(),
            "--close-replaced-pane".to_owned(),
        ],
    };
    argv.push("--".to_owned());
    argv.extend(inner.iter().cloned());
    argv
}

/// Runs the cockpit until the operator leaves.
///
/// # Errors
///
/// Terminal setup or teardown failures. Everything else — an unreachable host,
/// a job that vanished — becomes a status line rather than an exit: a cockpit
/// that quits because one machine rebooted is not a cockpit.
#[cfg(feature = "native")]
pub async fn run(
    ops: Box<dyn FleetOps>,
    placement: Placement,
    theme: spacedeck::inventory::Theme,
) -> Result<(), Box<dyn std::error::Error>> {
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
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs())
    );

    restore_terminal_on_panic();
    let guard = TerminalGuard::enter()?;
    let backend = ratatui::backend::CrosstermBackend::new(std::io::stdout());
    let mut terminal = ratatui::Terminal::new(backend)?;

    let result = event_loop(&mut terminal, &mut app, ops.as_ref()).await;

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
        Result<Vec<spacedeck::telemetry::HostSample>, ops::OpsError>,
        /// The trend series per host, read after the sweep.
        crate::ops::Trends,
    ),
    Jobs(Result<crate::ops::JobListing, ops::OpsError>),
    Sessions(Result<Listing<ops::SessionRow>, ops::OpsError>),
    Logs {
        job: String,
        result: Result<LogChunk, ops::OpsError>,
    },
    Peek {
        host: String,
        session: String,
        backend: spacedeck::session::Backend,
        /// Started by the watch timer rather than by a key: dropped if the
        /// operator has since peeked at something else.
        refresh: bool,
        result: Result<String, ops::OpsError>,
    },
    Run {
        /// What came back: the answers, or the face's gate holding the call.
        result: Result<crate::ops::RunAnswer, ops::OpsError>,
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
        outcomes: Vec<spacedeck::contract::HostResult>,
    },
    Cancel {
        result: Result<crate::ops::CancelAnswer, ops::OpsError>,
        jobs: Option<Result<crate::ops::JobListing, ops::OpsError>>,
    },
    Ping(Result<String, ops::OpsError>),
    FreeSlots(Result<std::collections::BTreeMap<String, ops::CapacityRow>, ops::OpsError>),
    IdleGpus(Result<std::collections::BTreeMap<String, usize>, ops::OpsError>),
    Wake {
        result: Result<crate::ops::WakeAnswer, ops::OpsError>,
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
        result: Result<
            crate::ops::Gated<crate::ops::SyncAnswer, crate::ops::SyncRequest>,
            ops::OpsError,
        >,
    },
    WatchStart {
        result: Result<crate::ops::WatchStartAnswer, ops::OpsError>,
    },
    WatchHeartbeat(Result<crate::ops::WatchHeartbeat, ops::OpsError>),
    WatchStatus(Result<crate::ops::WatchStatus, ops::OpsError>),
    WatchStop(Result<crate::ops::WatchStopped, ops::OpsError>),
    Submit {
        result: Result<
            crate::ops::Gated<crate::ops::SubmitAnswer, crate::ops::SubmitRequest>,
            ops::OpsError,
        >,
    },
    Resume {
        result: Result<
            crate::ops::Gated<crate::ops::ResumeAnswer, crate::ops::ResumeRequest>,
            ops::OpsError,
        >,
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
fn request_spec(effect: &Effect) -> (RequestKind, bool) {
    match effect {
        Effect::RefreshFleet => (RequestKind::Fleet, false),
        Effect::RefreshJobs => (RequestKind::Jobs, false),
        Effect::RefreshSessions | Effect::Peek { .. } => (RequestKind::Sessions, false),
        Effect::FetchLogs => (RequestKind::Logs, false),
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
        | Effect::ProposeHost { .. } => (RequestKind::Detail, false),
        Effect::Sync { plan, .. }
        | Effect::Submit { plan, .. }
        | Effect::WatchStart { plan, .. }
        | Effect::WatchGangStart { plan, .. } => (RequestKind::Action, !*plan),
        Effect::WatchStop
        | Effect::Run { .. }
        | Effect::ConfirmRun { .. }
        | Effect::Cancel { .. }
        | Effect::Wake { .. }
        | Effect::Resume { .. }
        | Effect::RevokePlan { .. }
        | Effect::WriteHost { .. } => (RequestKind::Action, true),
        Effect::None
        | Effect::Quit
        | Effect::Exec { .. }
        | Effect::Confirm { .. }
        | Effect::Yank(_) => (RequestKind::Action, false),
    }
}

#[cfg(feature = "native")]
fn attach_ticket<'a>(
    app: &mut App,
    effect: &Effect,
    future: AnswerFuture<'a>,
    approved_plan_token: Option<String>,
) -> InFlight<'a> {
    let (kind, mutating) = request_spec(effect);
    let ticket = app.begin_request(kind, mutating);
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
        Answer::Submit { result } => matches!(result, Err(_) | Ok(crate::ops::Gated::Plan(_))),
        Answer::Resume { result } => matches!(result, Err(_) | Ok(crate::ops::Gated::Plan(_))),
        Answer::Sync { result } => matches!(result, Err(_) | Ok(crate::ops::Gated::Plan(_))),
        Answer::Cancel { result, .. } => {
            matches!(result, Err(_) | Ok(crate::ops::Gated::Plan(_)))
        }
        Answer::Wake { result, .. } => matches!(result, Err(_) | Ok(crate::ops::Gated::Plan(_))),
        Answer::WatchStart { result } => matches!(
            result,
            Err(_) | Ok(crate::ops::WatchStartAnswer::Planned { .. })
        ),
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
    spec: crate::ops::WatchSpec,
    plan: bool,
) -> Option<AnswerFuture<'a>> {
    let nonce = if app.session_nonce.is_empty() {
        "0000000000000000"
    } else {
        app.session_nonce.as_str()
    };
    let fallback_control = crate::ops::WatchControlId::new(format!("tui-watch-{nonce}"))
        .map_err(|error| format!("could not create watch control identity: {error}"));
    let mut request = if plan {
        app.pending_plan = None;
        let control_id = match fallback_control {
            Ok(control_id) => control_id,
            Err(error) => {
                app.fail(error);
                return None;
            }
        };
        crate::ops::WatchStartRequest {
            control_id,
            spec,
            plan_only: true,
            plan_token: None,
            snapshot: None,
        }
    } else if let Some(pending) = app.take_pending_watch() {
        pending
    } else {
        // A watch always goes through a typed preview. This fallback protects
        // callers that construct the effect directly instead of reaching it
        // through the key flow.
        let control_id = match fallback_control {
            Ok(control_id) => control_id,
            Err(error) => {
                app.fail(error);
                return None;
            }
        };
        crate::ops::WatchStartRequest {
            control_id,
            spec,
            plan_only: true,
            plan_token: None,
            snapshot: None,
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
/// Starts the periodic refresh for the view being looked at, if it has one.
///
/// Every view's sweep is started here rather than awaited in place. Awaiting
/// used to stop the loop dead — no redraw and no key read for the duration —
/// which on a fleet with a host switched off was the whole of `connect_timeout`
/// on the Jobs and Sessions views, and only the Fleet view had been given the
/// treatment. A cockpit that freezes for fifteen seconds because one machine
/// rebooted is a cockpit that looks broken exactly when it is needed.
fn start_sweep<'a>(app: &mut App, ops: &'a dyn FleetOps, repeek: bool) -> Option<InFlight<'a>> {
    match app.view {
        View::Sessions if repeek => {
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
        View::Fleet => {
            let future = Box::pin(async move {
                let fleet = ops.fleet().await;
                Answer::Fleet(fleet, ops.trends().await.unwrap_or_default())
            });
            Some(attach_ticket(app, &Effect::RefreshFleet, future, None))
        }
        View::Jobs => {
            let all = app.jobs_all;
            let future =
                Box::pin(async move { Answer::Jobs(ops.jobs_with_diagnostics(all).await) });
            Some(attach_ticket(app, &Effect::RefreshJobs, future, None))
        }
        View::Logs if app.follow && app.log_job.is_some() => {
            let job = app.log_job.clone()?;
            let (offset, stderr) = (app.log_offset, app.log_stderr);
            let future = Box::pin(async move {
                let result = ops.logs(&job, offset, stderr).await;
                Answer::Logs { job, result }
            });
            Some(attach_ticket(app, &Effect::FetchLogs, future, None))
        }
        View::Sessions => {
            let future = Box::pin(async move { Answer::Sessions(ops.sessions().await) });
            Some(attach_ticket(app, &Effect::RefreshSessions, future, None))
        }
        _ => None,
    }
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
#[allow(clippy::too_many_lines)]
fn start<'a>(app: &mut App, ops: &'a dyn FleetOps, effect: Effect) -> Option<AnswerFuture<'a>> {
    app.alarm = false;
    let all = app.jobs_all;
    Some(match effect {
        Effect::None | Effect::Quit => return None,
        // The event loop intercepts this one before `start` is reached,
        // because it needs the terminal. Handled rather than `unreachable!`:
        // a cockpit that panics because a match arm moved is worse than one
        // that says it could not do the thing.
        Effect::Exec { .. } => {
            "that can only be opened from the cockpit's own loop".clone_into(&mut app.status);
            return None;
        }
        // Likewise: a confirmation is answered by a keystroke, not performed.
        // Reaching here means an effect was gated twice.
        Effect::Confirm { plan, then } => {
            app.overlay = crate::app::Overlay::Confirm { plan, then };
            return None;
        }
        Effect::Yank(text) => {
            app.status = match yank(&text) {
                Ok(()) => format!("copied: {text}"),
                Err(message) => message,
            };
            return None;
        }
        Effect::RefreshFleet => Box::pin(async move {
            let fleet = ops.fleet().await;
            Answer::Fleet(fleet, ops.trends().await.unwrap_or_default())
        }),
        Effect::RefreshJobs => {
            Box::pin(async move { Answer::Jobs(ops.jobs_with_diagnostics(all).await) })
        }
        Effect::RefreshSessions => Box::pin(async move { Answer::Sessions(ops.sessions().await) }),
        Effect::FetchLogs => {
            let job = app.log_job.clone()?;
            let (offset, stderr) = (app.log_offset, app.log_stderr);
            Box::pin(async move {
                let result = ops.logs(&job, offset, stderr).await;
                Answer::Logs { job, result }
            })
        }
        Effect::Run {
            host_set,
            command,
            cwd,
            env,
        } => {
            // The cockpit joining the safety rail the CLI and MCP
            // already share: anything past `autoconfirm_max_hosts` shows its
            // resolved hosts and waits for `y` before a byte is sent.
            //
            // `confirmed` is a one-shot the approval set, taken here. Raising
            // the threshold to the approved count instead would have been one
            // line and would have removed the rail for the rest of the session
            // — the second wide run of the evening would go without asking.
            let approved = std::mem::take(&mut app.confirmed);
            if !approved
                && let Some(hosts) = ops.resolve(&host_set)
                && hosts.len() > app.autoconfirm_max_hosts
            {
                app.overlay = crate::app::Overlay::Confirm {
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
            Box::pin(async move {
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
            })
        }
        Effect::ConfirmRun {
            host_set,
            command,
            cwd,
            env,
            plan_token,
        } => {
            app.status = format!("confirming on {host_set}");
            Box::pin(async move {
                let result = ops
                    .confirm_run_with_context(
                        &host_set,
                        &command,
                        cwd.as_deref(),
                        &env,
                        &plan_token,
                    )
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
        Effect::Cancel { job } => {
            let request = app
                .take_pending_cancel()
                .unwrap_or_else(|| crate::ops::CancelRequest::new(job));
            Box::pin(async move {
                let result = ops.cancel(&request).await;
                let jobs = if matches!(&result, Ok(crate::ops::Gated::Completed(_))) {
                    Some(ops.jobs_with_diagnostics(all).await)
                } else {
                    None
                };
                Answer::Cancel { result, jobs }
            })
        }
        Effect::Ping { host } => Box::pin(async move { Answer::Ping(ops.ping(&host).await) }),
        Effect::FreeSlots => Box::pin(async move { Answer::FreeSlots(ops.free_slots().await) }),
        Effect::IdleGpus => Box::pin(async move { Answer::IdleGpus(ops.idle_gpus().await) }),
        Effect::Wake { host } => {
            // Without an approved plan this is the plan request: `W` asks the
            // backend first, so the confirmation is its plan (and a host that
            // cannot be woken is refused before anything asks "wake it?").
            let request = app.take_pending_wake().unwrap_or_else(|| {
                let mut request = crate::ops::WakeRequest::new(host);
                request.plan_only = true;
                request
            });
            Box::pin(async move {
                let result = ops.wake(&request).await;
                Answer::Wake { result }
            })
        }
        Effect::Ledger => Box::pin(async move { Answer::Ledger(ops.ledger().await) }),
        Effect::Checks => Box::pin(async move { Answer::Checks(ops.checks().await) }),
        Effect::HostDetail { host } => Box::pin(async move {
            let result = ops.host_detail(&host).await;
            Answer::HostDetail { host, result }
        }),
        Effect::JobDetail { job } => {
            Box::pin(async move { Answer::JobDetail(Box::new(ops.job_detail(&job).await)) })
        }
        Effect::History => Box::pin(async move { Answer::History(ops.history().await) }),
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
        Effect::Sync { profile, on, plan } => {
            let mut request = crate::ops::SyncRequest::new(profile);
            request.on = on;
            request.plan_only = plan;
            if plan {
                app.pending_plan = None;
            } else if let Some(pending) = app.take_pending_sync() {
                request = pending;
            }
            Box::pin(async move {
                let result = ops.sync(&request).await;
                Answer::Sync { result }
            })
        }
        Effect::WatchStart { profile, on, plan } => watch_start_future(
            app,
            ops,
            crate::ops::WatchSpec::Sync(crate::ops::SyncWatchSpec { profile, on }),
            plan,
        )?,
        Effect::WatchGangStart {
            gang_id,
            run_id,
            on,
            plan,
        } => {
            let run_id = match run_id.map(spacedeck::run::RunId::parse).transpose() {
                Ok(run_id) => run_id,
                Err(error) => {
                    app.fail(format!("invalid gang watch run identity: {error}"));
                    return None;
                }
            };
            watch_start_future(
                app,
                ops,
                crate::ops::WatchSpec::Gang(crate::ops::GangWatchSpec {
                    gang_id,
                    run_id,
                    on,
                    interval_secs: 2,
                    grace_secs: spacedeck::launch::DEFAULT_KILL_GRACE_SECS,
                }),
                plan,
            )?
        }
        Effect::WatchHeartbeat => {
            let operation_id = app.watch_operation.clone().or_else(|| {
                app.fail("no backend watch is active");
                None
            })?;
            let Some(control_id) = app.watch_control_id.clone() else {
                app.fail("backend watch control identity is unavailable");
                return None;
            };
            let request = crate::ops::WatchControlRequest::new(operation_id, control_id)
                .map_err(|error| error.to_string())
                .ok()?;
            Box::pin(async move {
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
            })
        }
        Effect::WatchStatus => {
            let operation_id = app.watch_operation.clone()?;
            let Some(control_id) = app.watch_control_id.clone() else {
                app.fail("backend watch control identity is unavailable");
                return None;
            };
            let request = crate::ops::WatchControlRequest::new(operation_id, control_id)
                .map_err(|error| error.to_string())
                .ok()?;
            Box::pin(async move { Answer::WatchStatus(ops.watch_status(&request).await) })
        }
        Effect::WatchStop => {
            let operation_id = app.watch_operation.clone().or_else(|| {
                app.fail("no backend watch is active");
                None
            })?;
            let Some(control_id) = app.watch_control_id.clone() else {
                app.fail("backend watch control identity is unavailable");
                return None;
            };
            let request = crate::ops::WatchControlRequest::new(operation_id, control_id)
                .map_err(|error| error.to_string())
                .ok()?;
            Box::pin(async move { Answer::WatchStop(ops.watch_stop(&request).await) })
        }
        Effect::Submit {
            manifest,
            token,
            on,
            plan,
        } => {
            let input = if app.submit_text_mode || !ops.reads_inventory() {
                crate::ops::ManifestInput::Text(manifest.clone())
            } else {
                crate::ops::ManifestInput::File(manifest.clone())
            };
            let has_pending_plan = matches!(
                app.pending_plan.as_ref(),
                Some(crate::app::PendingPlan::Submit(_))
            );
            let mut request = crate::ops::SubmitRequest {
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
            let mut request = crate::ops::ResumeRequest::new(manifest);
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
            Box::pin(async move {
                let result = ops.resume(&request).await;
                Answer::Resume { result }
            })
        }
        Effect::Plans => Box::pin(async move { Answer::Plans(ops.plans().await) }),
        Effect::RevokePlan { token } => Box::pin(async move {
            let result = ops.revoke_plan(&token).await;
            let plans = ops.plans().await.ok();
            Answer::RevokePlan { result, plans }
        }),
        Effect::ProposeHost { alias } => Box::pin(async move {
            let result = ops.propose_host(&alias).await;
            Answer::ProposeHost { alias, result }
        }),
        Effect::WriteHost { alias } => {
            Box::pin(async move { Answer::WriteHost(ops.write_host(&alias).await) })
        }
    })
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
    let owned = app.finish_request(&in_flight.ticket, mutation_completed);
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
    let token = match answer {
        Answer::Run {
            result: Ok(crate::ops::RunAnswer::NeedsConfirmation { token, .. }),
            ..
        } => Some(token.clone()),
        Answer::Sync {
            result: Ok(crate::ops::Gated::Plan(plan)),
        } => Some(plan.token.clone()),
        Answer::Submit {
            result: Ok(crate::ops::Gated::Plan(plan)),
        } => Some(plan.token.clone()),
        Answer::Resume {
            result: Ok(crate::ops::Gated::Plan(plan)),
        } => Some(plan.token.clone()),
        Answer::Cancel {
            result: Ok(crate::ops::Gated::Plan(plan)),
            ..
        } => Some(plan.token.clone()),
        Answer::Wake {
            result: Ok(crate::ops::Gated::Plan(plan)),
        } => Some(plan.token.clone()),
        Answer::WatchStart {
            result: Ok(crate::ops::WatchStartAnswer::Planned { plan_token, .. }),
        } => Some(plan_token.clone()),
        _ => None,
    }?;
    (!token.is_empty()).then_some(token)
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
        Answer::Run { result, .. } => matches!(result, Ok(crate::ops::RunAnswer::Rows(_))),
        Answer::Sync { result, .. } => {
            matches!(result, Ok(crate::ops::Gated::Completed(_)))
        }
        Answer::Submit { result, .. } => {
            matches!(result, Ok(crate::ops::Gated::Completed(_)))
        }
        Answer::Resume { result, .. } => {
            matches!(result, Ok(crate::ops::Gated::Completed(_)))
        }
        Answer::WatchStart { result } => {
            matches!(result, Ok(crate::ops::WatchStartAnswer::Started(_)))
        }
        Answer::WatchStop(result) => result.is_ok(),
        Answer::Cancel { result, .. } => {
            matches!(result, Ok(crate::ops::Gated::Completed(_)))
        }
        Answer::Wake { result, .. } => {
            matches!(result, Ok(crate::ops::Gated::Completed(_)))
        }
        Answer::RevokePlan { result, .. } | Answer::WriteHost(result) => result.is_ok(),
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
fn plan_lines(
    summary: &str,
    hosts: &[String],
    jobs: &[spacedeck::manifest::JobPreview],
) -> Vec<String> {
    let host_line = if hosts.is_empty() {
        "hosts: (none)".to_owned()
    } else {
        format!("hosts: {}", hosts.join(", "))
    };
    let mut lines = vec![summary.to_owned(), host_line];
    if !jobs.is_empty() && !summary.contains("command:") {
        let mut commands = String::new();
        spacedeck::manifest::append_command_previews(&mut commands, jobs);
        lines.push(commands);
    }
    lines
}

/// A status line for rows read from a state file, naming what did not parse.
///
/// Silence here would let a half-damaged audit trail read as a short one.
#[must_use]
pub fn counted_status(summary: String, skipped: usize) -> String {
    if skipped == 0 {
        summary
    } else {
        format!("{summary}; {skipped} unreadable line(s) skipped")
    }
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
#[allow(clippy::too_many_lines)]
fn absorb(app: &mut App, fresh: &mut Freshness, ops: &dyn FleetOps, answer: Answer) {
    app.alarm = false;
    match answer {
        Answer::Fleet(Ok(hosts), trends) => {
            fresh.mark(View::Fleet);
            app.trends = trends;
            absorb_fleet(app, Ok(hosts));
        }
        Answer::Fleet(Err(error), _) => {
            app.load_failed(View::Fleet, fresh.stale(View::Fleet, error.message));
        }
        Answer::Jobs(Ok(result)) => {
            fresh.mark(View::Jobs);
            app.status = crate::app::jobs_summary(&result.listing);
            app.absorb_jobs_with_diagnostics(result);
        }
        Answer::Jobs(Err(error)) => {
            app.load_failed(View::Jobs, fresh.stale(View::Jobs, error.message));
        }
        Answer::Sessions(Ok(listing)) => {
            fresh.mark(View::Sessions);
            app.status = crate::app::sessions_summary(&listing);
            app.absorb_sessions_listing(listing);
        }
        Answer::Sessions(Err(error)) => {
            app.load_failed(View::Sessions, fresh.stale(View::Sessions, error.message));
        }
        Answer::Logs { job, result } => {
            // Only if it is still the log being looked at: the operator may
            // have opened another job's log while this chunk was in flight.
            if app.log_job.as_deref() != Some(job.as_str()) {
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
        Answer::Peek {
            host,
            session,
            backend,
            refresh,
            result,
        } => {
            if refresh && app.last_peek.as_ref() != Some(&(host.clone(), session.clone(), backend))
            {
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
        Answer::Run {
            result: Ok(crate::ops::RunAnswer::Rows(results)),
            outcomes,
            ..
        } => app.absorb_run_rows(results, &outcomes),
        // The remote face's gate held it. The summary is what the rail exists
        // for, so it is read here and confirmed here — the reply used to be a
        // refusal telling a phone to go and find a shell.
        Answer::Run {
            result:
                Ok(crate::ops::RunAnswer::NeedsConfirmation {
                    token,
                    expires_at,
                    summary,
                }),
            host_set,
            command,
            cwd,
            env,
            ..
        } => {
            app.show_confirmation(
                format!("{summary}\n\nplan token {token}"),
                crate::app::Effect::ConfirmRun {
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
        Answer::Cancel { result, jobs } => match result {
            Err(error) => app.fail(error.message),
            Ok(crate::ops::Gated::Plan(plan)) => {
                let token = (!plan.token.is_empty()).then(|| plan.token.clone());
                let expires_at = (plan.expires_at != 0).then_some(plan.expires_at);
                let mut request = plan.request;
                request.plan_only = false;
                request.plan_token.clone_from(&token);
                let job = request.job.clone();
                app.set_pending_plan(crate::app::PendingPlan::Cancel(request));
                app.show_confirmation(
                    crate::app::plan_text_with_jobs(
                        &plan.summary,
                        &plan.hosts,
                        plan.jobs.as_deref().unwrap_or(&[]),
                    ),
                    crate::app::Effect::Cancel { job },
                    token,
                    expires_at,
                    Some(plan.action),
                );
            }
            Ok(crate::ops::Gated::Completed(answer)) => {
                app.overlay = crate::app::Overlay::None;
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
        },
        Answer::Wake { result } => match result {
            Err(error) => app.fail(error.message),
            Ok(crate::ops::Gated::Plan(plan)) => {
                let token = (!plan.token.is_empty()).then(|| plan.token.clone());
                let expires_at = (plan.expires_at != 0).then_some(plan.expires_at);
                let mut request = plan.request;
                request.plan_only = false;
                request.plan_token.clone_from(&token);
                let host = request.host.clone();
                app.set_pending_plan(crate::app::PendingPlan::Wake(request));
                app.show_confirmation(
                    crate::app::plan_text_with_jobs(
                        &plan.summary,
                        &plan.hosts,
                        plan.jobs.as_deref().unwrap_or(&[]),
                    ),
                    crate::app::Effect::Wake { host },
                    token,
                    expires_at,
                    Some(plan.action),
                );
            }
            Ok(crate::ops::Gated::Completed(answer)) => {
                app.overlay = crate::app::Overlay::None;
                adapter::show_woken(app, &answer);
            }
        },
        Answer::WatchStart { result } => match result {
            Err(error) => app.fail(error.message),
            Ok(crate::ops::WatchStartAnswer::Planned {
                plan_token,
                expires_at,
                summary,
                mut request,
            }) => {
                request.plan_only = false;
                request.plan_token = Some(plan_token.clone());
                let run_id = request
                    .snapshot
                    .as_ref()
                    .and_then(|snapshot| snapshot.run_id.as_ref())
                    .map(|run_id| run_id.as_str().to_owned())
                    .or_else(|| match &request.spec {
                        crate::ops::WatchSpec::Gang(spec) => spec
                            .run_id
                            .as_ref()
                            .map(|run_id| run_id.as_str().to_owned()),
                        crate::ops::WatchSpec::Sync(_) => None,
                    });
                let effect = match &request.spec {
                    crate::ops::WatchSpec::Sync(spec) => Effect::WatchStart {
                        profile: spec.profile.clone(),
                        on: spec.on.clone(),
                        plan: false,
                    },
                    crate::ops::WatchSpec::Gang(spec) => Effect::WatchGangStart {
                        gang_id: spec.gang_id.clone(),
                        run_id: spec
                            .run_id
                            .as_ref()
                            .map(|run_id| run_id.as_str().to_owned()),
                        on: spec.on.clone(),
                        plan: false,
                    },
                };
                app.set_pending_plan(crate::app::PendingPlan::Watch(request));
                let summary = run_id.map_or(summary.clone(), |run_id| {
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
            Ok(crate::ops::WatchStartAnswer::Started(started)) => {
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
                if started.kind == crate::ops::WatchKind::Sync
                    && let Some(profile) =
                        app.selected_profile().map(|profile| profile.name.clone())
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
        },
        Answer::WatchHeartbeat(result) => match result {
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
        },
        Answer::WatchStatus(result) => match result {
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
                if answer.kind == crate::ops::WatchKind::Sync
                    && let Some(profile) =
                        app.selected_profile().map(|profile| profile.name.clone())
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
        },
        Answer::WatchStop(result) => match result {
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
        },
        Answer::Ping(Ok(message)) => {
            app.status = message;
        }
        Answer::Ping(Err(error)) => app.fail(error.message),
        Answer::Submit { result, .. } => match result {
            Err(error) => app.fail(error.message),
            Ok(crate::ops::Gated::Plan(plan)) => {
                let token = (!plan.token.is_empty()).then(|| plan.token.clone());
                let expires_at = (plan.expires_at != 0).then_some(plan.expires_at);
                let run_id = plan.run_id.clone();
                let mut request = plan.request;
                request.plan_only = false;
                request.plan_token.clone_from(&token);
                let manifest = match &request.manifest {
                    crate::ops::ManifestInput::File(path) => {
                        app.submit_text_mode = false;
                        path.clone()
                    }
                    crate::ops::ManifestInput::Text(text) => {
                        app.submit_text_mode = true;
                        app.submit_text.clone_from(text);
                        text.clone()
                    }
                };
                let mut plan_text = crate::app::plan_text_with_jobs(
                    &plan.summary,
                    &plan.hosts,
                    plan.jobs.as_deref().unwrap_or(&[]),
                );
                app.submit_plan_lines = plan_lines(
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
                app.set_pending_plan(crate::app::PendingPlan::Submit(request.clone()));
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
            Ok(crate::ops::Gated::Completed(answer)) => {
                app.submit_plan_lines.clear();
                app.submit_plan_token = None;
                app.submit_plan_expires_at = None;
                app.overlay = crate::app::Overlay::None;
                app.status = adapter::submit_status(&answer);
            }
        },
        Answer::Resume { result, .. } => match result {
            Err(error) => {
                let refused = error.kind == crate::ops::OpsErrorKind::Refused;
                let message = error.message;
                app.fail(message.clone());
                if refused {
                    app.show_detail(
                        "resume refused".to_owned(),
                        message.lines().map(ToOwned::to_owned).collect(),
                    );
                }
            }
            Ok(crate::ops::Gated::Plan(plan)) => {
                let token = (!plan.token.is_empty()).then(|| plan.token.clone());
                let expires_at = (plan.expires_at != 0).then_some(plan.expires_at);
                let mut request = plan.request;
                request.plan_only = false;
                request.plan_token.clone_from(&token);
                let manifest = request.manifest_id.clone();
                let run_id = request.run_id.clone();
                let on = request.on.clone();
                app.set_pending_plan(crate::app::PendingPlan::Resume(request.clone()));
                let mut summary = crate::app::plan_text_with_jobs(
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
            Ok(crate::ops::Gated::Completed(answer)) => {
                app.overlay = crate::app::Overlay::None;
                app.status = adapter::resume_status(&answer);
            }
        },
        Answer::WriteHost(result) => match result {
            Ok(message) => {
                app.status = message;
                app.candidates = ops.candidate_hosts();
                app.config_hosts = ops.config_hosts();
            }
            Err(error) => app.fail(error.message),
        },
        Answer::IdleGpus(Ok(idle)) => {
            let cards: usize = idle.values().sum();
            app.status = if idle.is_empty() {
                "no card was idle for the whole window".to_owned()
            } else {
                format!("{cards} idle card(s) on {} host(s)", idle.len())
            };
            app.idle_gpus = idle;
        }
        Answer::Ledger(Ok(read)) => {
            app.status = counted_status(
                format!("{} manifest(s) in the ledger", read.rows.len()),
                read.skipped,
            );
            app.ledger = read.rows;
        }
        Answer::Checks(Ok(rows)) => {
            let bad = rows.iter().filter(|c| c.verdict != "ok").count();
            app.status = if bad == 0 {
                "every check passed".to_owned()
            } else {
                format!("{bad} check(s) want attention")
            };
            app.checks = rows;
        }
        Answer::FreeSlots(Ok(slots)) => {
            let free: u32 = slots.values().map(|row| row.free).sum();
            app.free_slots = slots;
            app.status = format!("{free} slot(s) free across the fleet");
        }
        Answer::HostDetail { host, result } => match result {
            Ok(facts) => app.show_host_detail(host, facts),
            Err(error) => app.fail(error),
        },
        Answer::JobDetail(result) => match *result {
            Ok(detail) => app.show_job_detail(&detail),
            Err(error) => app.fail(error),
        },
        Answer::History(Ok(read)) => {
            app.status = counted_status(
                format!("{} record(s) of history", read.rows.len()),
                read.skipped,
            );
            app.history = read.rows;
            app.manifests = recent_manifests(&app.history, ops.manifests());
            app.config_sets = ops.config_sets();
        }
        Answer::Sync { result, .. } => match result {
            Err(error) => app.fail(error.message),
            Ok(crate::ops::Gated::Plan(plan)) => {
                let token = (!plan.token.is_empty()).then(|| plan.token.clone());
                let expires_at = (plan.expires_at != 0).then_some(plan.expires_at);
                let mut request = plan.request;
                request.plan_only = false;
                request.plan_token.clone_from(&token);
                let profile = request.profile.clone();
                let on = request.on.clone();
                app.set_pending_plan(crate::app::PendingPlan::Sync(request));
                app.show_confirmation(
                    crate::app::plan_text_with_jobs(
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
            Ok(crate::ops::Gated::Completed(answer)) => {
                app.overlay = crate::app::Overlay::None;
                app.absorb_sync_result(answer);
            }
        },
        Answer::Plans(result) => {
            match result {
                Ok(plans) => app.config_plans = plans,
                Err(error) => app.fail(error),
            }
            app.config_hosts = ops.config_hosts();
            app.config_sets = ops.config_sets();
            app.candidates = ops.candidate_hosts();
        }
        Answer::RevokePlan { result, plans } => {
            match result {
                Ok(message) => app.status = message,
                Err(error) => app.fail(error.message),
            }
            if let Some(plans) = plans {
                app.config_plans = plans;
            }
        }
        Answer::Run {
            result: Err(error), ..
        }
        | Answer::FreeSlots(Err(error))
        | Answer::IdleGpus(Err(error))
        | Answer::Ledger(Err(error))
        | Answer::Checks(Err(error))
        | Answer::History(Err(error)) => app.fail(error),
        Answer::ProposeHost { alias, result } => match result {
            Ok(block) => {
                // Propose, never grant. The preview is the whole of what this
                // does; writing it needs a second keystroke that names the host.
                let mut body: Vec<String> = block.lines().map(ToOwned::to_owned).collect();
                body.push(String::new());
                body.push("press y to write this into the inventory".to_owned());
                app.overlay = crate::app::Overlay::Confirm {
                    plan: format!(
                        "add {alias} to the inventory — this is a grant of access\n\n{}",
                        body.join("\n")
                    ),
                    then: Box::new(Effect::WriteHost { alias }),
                };
            }
            Err(error) => app.fail(error),
        },
    }
}

#[cfg(feature = "native")]
/// The loop proper, so the restore above runs on every path out of it.
async fn event_loop(
    terminal: &mut ratatui::Terminal<ratatui::backend::CrosstermBackend<std::io::Stdout>>,
    app: &mut App,
    ops: &dyn FleetOps,
) -> Result<(), Box<dyn std::error::Error>> {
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
    let mut sweep = start_sweep(app, ops, false);
    let mut action: Option<InFlight<'_>> = None;
    let mut revoke_queue = std::collections::VecDeque::new();
    let mut retries = RevokeRetryClock::default();
    // Every way out, a failed draw or key read included, passes through
    // `leave`, so no approval in flight or revocation waiting is dropped
    // with the loop.
    let outcome = drive(
        terminal,
        app,
        ops,
        &mut action,
        &mut sweep,
        &mut revoke_queue,
        &mut retries,
    )
    .await;
    revoke_queue.extend(retries.take_all());
    leave(app, ops, &mut action, &mut sweep, &mut revoke_queue).await;
    outcome
}

#[cfg(feature = "native")]
/// Revocations waiting out a retry delay, on the terminal's monotonic clock.
#[derive(Default)]
struct RevokeRetryClock {
    retries: crate::app::RevokeRetries,
    due: Vec<(Instant, String)>,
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
    fn release_due(&mut self, now: Instant, queue: &mut std::collections::VecDeque<String>) {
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
    terminal: &mut ratatui::Terminal<ratatui::backend::CrosstermBackend<std::io::Stdout>>,
    app: &mut App,
    ops: &'a dyn FleetOps,
    action: &mut Option<InFlight<'a>>,
    sweep: &mut Option<InFlight<'a>>,
    revoke_queue: &mut std::collections::VecDeque<String>,
    retries: &mut RevokeRetryClock,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut fresh = Freshness::default();
    let mut last_refresh = Instant::now();
    let mut watch_heartbeat_due =
        Instant::now() + std::time::Duration::from_secs(spacedeck::ops::WATCH_HEARTBEAT_SECS);
    // SIGTERM is Unix's; elsewhere (a compile surface only, native Windows
    // being a non-goal) the cockpit is left by its keys.
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;

    loop {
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
        terminal.draw(|frame| view::draw(frame, app))?;

        // Whatever is in flight is polled between frames instead of being
        // awaited. Awaiting used to stop the loop dead: no redraw and no key
        // read for the duration, so the `busy` marker the view already knew
        // how to draw could never appear on screen, and a keypress during a
        // refresh was noticed a second later.
        if sweep.is_some() || action.is_some() {
            tokio::select! {
                biased;
                answer = poll_slot(action) => {
                    if let Some(in_flight) = action.take()
                    {
                        let outcome = revocation_outcome(&in_flight, &answer);
                        revoke_queue.extend(finish_request(app, &mut fresh, ops, &in_flight, answer));
                        retries.record(app, outcome, Instant::now());
                    }
                }
                answer = poll_slot(sweep) => {
                    // Sweeps carry reads, never plans; should one ever return
                    // a plan, it must not displace an action still in flight.
                    if let Some(in_flight) = sweep.take()
                    {
                        revoke_queue.extend(finish_request(app, &mut fresh, ops, &in_flight, answer));
                    }
                }
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
            }
        }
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
        if action.is_none()
            && app.watch_operation.is_some()
            && app.watch_lifecycle.is_some_and(|lifecycle| {
                matches!(
                    lifecycle,
                    crate::ops::WatchLifecycle::Starting
                        | crate::ops::WatchLifecycle::Running
                        | crate::ops::WatchLifecycle::Stopping
                )
            })
            && Instant::now() >= watch_heartbeat_due
        {
            let started = start_fenced(app, ops, &Effect::WatchHeartbeat);
            if started.is_some() {
                watch_heartbeat_due = Instant::now()
                    + std::time::Duration::from_secs(spacedeck::ops::WATCH_HEARTBEAT_SECS);
            }
            *action = started;
        }

        // Poll briefly while something is running so the frame rate stays
        // high enough for the marker to read as motion; the long poll is what
        // keeps an idle cockpit from spinning the CPU.
        let poll_for =
            event_poll_timeout_millis(sweep.is_some(), action.is_some(), app.live.is_some());
        if event::poll(std::time::Duration::from_millis(poll_for))?
            && let Event::Key(key) = event::read()?
            && handle_key_event(terminal, app, ops, action, sweep, revoke_queue, key).await?
        {
            return Ok(());
        }

        // `kill <pid>` from another terminal is how an operator gets out of a
        // cockpit that is stuck, and the default disposition exits without
        // unwinding — past the restore, leaving raw mode behind. Treated as
        // a quit, so the restore runs.
        #[cfg(unix)]
        let terminated = terminate.recv().now_or_never().is_some();
        #[cfg(not(unix))]
        let terminated = false;
        if terminated {
            return Ok(());
        }

        // Paused while a text field has focus and while a modal is up: a
        // table that re-sorts under the cursor mid-keystroke is how the wrong
        // job gets cancelled, and a confirmation whose plan changes while it
        // is being read is not a confirmation.
        // The one overlay the timer may refresh under: a peek being watched
        // (`w` on the Sessions view), which is a detail pane by construction
        // and asks to be re-read.
        let repeek = app.view == View::Sessions
            && app.repeek
            && matches!(app.overlay, crate::app::Overlay::Detail { .. })
            && app.last_peek.is_some();
        let idle =
            app.input.is_none() && (matches!(app.overlay, crate::app::Overlay::None) || repeek);
        if last_refresh.elapsed() >= ops.refresh_interval() && sweep.is_none() && idle {
            last_refresh = Instant::now();
            if let Some(now) = app.now_ms {
                app.schedule_refresh(now, ops.refresh_interval());
            }
            *sweep = start_sweep(app, ops, repeek);
        }
    }
}

#[cfg(feature = "native")]
async fn handle_key_event<'a>(
    terminal: &mut ratatui::Terminal<ratatui::backend::CrosstermBackend<std::io::Stdout>>,
    app: &mut App,
    ops: &'a dyn FleetOps,
    action: &mut Option<InFlight<'a>>,
    sweep: &mut Option<InFlight<'a>>,
    revoke_queue: &mut std::collections::VecDeque<String>,
    key: crossterm::event::KeyEvent,
) -> Result<bool, Box<dyn std::error::Error>> {
    if key.kind == KeyEventKind::Release {
        return Ok(false);
    }
    let control = key.modifiers.contains(KeyModifiers::CONTROL);
    if control && key.code == KeyCode::Char('c') {
        // In raw mode Ctrl-C is a keystroke, not a signal, and before this it
        // was a keystroke nobody read. Dropping the future closes the SSH
        // channel; the remote outcome is unknown, so say so. With nothing in
        // flight it is the conventional way out, and quits.
        if ctrl_c_quits(
            action.as_ref().map(|in_flight| &in_flight.ticket),
            app.live.is_some(),
        ) {
            // A read in the action slot is dropped as a sweep would be: its
            // answer changes nothing, so there is nothing to warn about.
            app.quit = true;
            return Ok(true);
        }
        if let Some(in_flight) = action.take() {
            app.finish_request(&in_flight.ticket, false);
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
    } else if control && key.code == KeyCode::Char('t') {
        // Ctrl-T switches field in the run view.
        app.toggle_run_field();
    } else if let Some(mapped) = map_key(&key) {
        match apply_key(app, ops, action, sweep, revoke_queue, mapped) {
            KeyOutcome::Quit => return Ok(true),
            // The one effect the event loop performs itself: it needs the
            // terminal, which `start` does not hold.
            KeyOutcome::Exec { what, how } => hand_over(terminal, app, ops, &what, how).await?,
            KeyOutcome::Done => {}
        }
    }
    Ok(false)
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
    revoke_queue: &mut std::collections::VecDeque<String>,
    mapped: Key,
) -> KeyOutcome {
    let busy = action.is_some() || app.live.is_some();
    // `y` would dismiss the confirmation and then be refused below, losing
    // the approval with nothing on screen to give it again. The slot is often
    // only a watch heartbeat, so the confirmation stays up for a second `y`.
    if busy
        && mapped == Key::Char('y')
        && matches!(app.overlay, crate::app::Overlay::Confirm { .. })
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
    if busy && !matches!(effect, Effect::None) && request_spec(&effect).0 != RequestKind::Action {
        // A read asked for while an action is out — the refresh of a view
        // just switched to — goes to the sweep slot instead of being
        // refused. Refusing it left the new view unread until the next
        // timer, with "still waiting on the last action" as its only text.
        *sweep = start_fenced(app, ops, &effect);
    } else if let (true, Effect::RevokePlan { token }) = (busy, &effect) {
        // A declined or expired plan is withdrawn after the action, never
        // dropped: the plan stays spendable until revoked or expired.
        revoke_queue.push_back(token.clone());
    } else if busy && !matches!(effect, Effect::None) {
        // One action at a time. A second fan-out stacked behind a slow one
        // would land on a screen the operator is no longer looking at.
        app.fail("still waiting on the last action; ctrl-c abandons it");
    } else {
        let started = start_fenced(app, ops, &effect);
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
    KeyOutcome::Done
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
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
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
        None => std::future::pending().await,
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
    revoke_queue: &mut std::collections::VecDeque<String>,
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
    app.finish_request(&in_flight.ticket, false);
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
    terminal: &mut ratatui::Terminal<ratatui::backend::CrosstermBackend<std::io::Stdout>>,
    app: &mut App,
    ops: &dyn FleetOps,
    what: &ExecTarget,
    how: Placement,
) -> Result<(), Box<dyn std::error::Error>> {
    let (inner, label) = match resolve_exec(app, ops, what).await {
        Ok(pair) => pair,
        Err(message) => {
            app.status = message;
            return Ok(());
        }
    };
    let argv = placed_argv(&inner, how, &label);
    let host = match what {
        ExecTarget::Shell { host } | ExecTarget::Attach { host, .. } => Some(host.as_str()),
        _ => None,
    };

    // A zellij pane runs beside the cockpit, so the terminal never changes
    // hands and there is nothing to restore.
    if !matches!(how, Placement::Suspend) {
        let command = host.map_or_else(
            || ops.foreground_command("", &argv),
            |host| ops.foreground_command(host, &argv),
        );
        app.status = match command
            .and_then(|mut command| command.status().map_err(|error| error.to_string()))
        {
            Ok(status) if status.success() => format!("{label}: opened"),
            Ok(status) => format!("{label}: zellij exited {status}"),
            Err(error) => format!("{label}: could not ask zellij for a pane: {error}"),
        };
        return Ok(());
    }

    // The terminal changes hands: the same teardown as the end of the run,
    // and on the way back an error returns through `run`'s guard.
    restore_terminal()?;

    println!("spacedeck: {label}  (exit to return to the cockpit)");
    let outcome = host
        .map_or_else(
            || ops.foreground_command("", &argv),
            |host| ops.foreground_command(host, &argv),
        )
        .and_then(|mut command| command.status().map_err(|error| error.to_string()));

    enable_raw_mode()?;
    execute!(terminal.backend_mut(), EnterAlternateScreen)?;
    terminal.clear()?;

    app.status = match outcome {
        Ok(status) if status.success() => format!("{label}: closed"),
        Ok(status) => format!("{label}: exited {status}"),
        Err(error) => format!("{label}: could not start it: {error}"),
    };
    Ok(())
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
    let editor = || {
        std::env::var("VISUAL")
            .or_else(|_| std::env::var("EDITOR"))
            .unwrap_or_else(|_| "vi".to_owned())
    };
    match what {
        ExecTarget::Shell { host } => {
            let target = ops
                .ssh_target(host)
                .ok_or_else(|| format!("cannot open a shell on {host} from this backend"))?;
            Ok((vec!["ssh".to_owned(), target], host.clone()))
        }
        ExecTarget::Attach {
            host,
            session,
            backend,
        } => {
            let argv = ops
                .attach_argv_async(host, session, backend)
                .await
                .map_err(|error| error.message)?
                .ok_or_else(|| {
                    format!("cannot attach to {backend} session {host}/{session} from this backend")
                })?;
            Ok((argv, format!("{host}/{session}")))
        }
        ExecTarget::EditConfig => {
            let path = ops
                .config_path()
                .ok_or_else(|| "this backend has no configuration file to edit".to_owned())?;
            Ok((vec![editor(), path], "config.toml".to_owned()))
        }
        ExecTarget::EditManifest { path } => Ok((vec![editor(), path.clone()], path.clone())),
        ExecTarget::EditLog { job, text } => {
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
            let dir = spacedeck::audit::AuditLog::default_path()
                .and_then(|path| path.parent().map(std::path::Path::to_path_buf))
                .ok_or_else(|| "no state directory to write the log into".to_owned())?
                .join("logs");
            spacedeck::statedir::create_private_dir(&dir)
                .map_err(|e| format!("could not create {}: {e}", dir.display()))?;
            let safe_job = job
                .chars()
                .map(|character| {
                    if character.is_ascii_alphanumeric() {
                        character
                    } else {
                        '_'
                    }
                })
                .collect::<String>();
            let safe_job = if safe_job.is_empty() {
                "job"
            } else {
                safe_job.as_str()
            };
            let path = dir.join(format!("{safe_job}.log"));
            {
                use std::io::Write as _;
                let mut file = spacedeck::statedir::open_private(&path, false)
                    .map_err(|e| format!("could not write {}: {e}", path.display()))?;
                file.write_all(text.as_bytes())
                    .map_err(|e| format!("could not write {}: {e}", path.display()))?;
            }
            let _ = app;
            Ok((
                vec![editor(), path.display().to_string()],
                format!("log {job}"),
            ))
        }
        ExecTarget::EditOutput { hosts, text } => {
            let dir = spacedeck::audit::AuditLog::default_path()
                .and_then(|path| path.parent().map(std::path::Path::to_path_buf))
                .ok_or_else(|| "no state directory to write the output into".to_owned())?
                .join("outputs");
            spacedeck::statedir::create_private_dir(&dir)
                .map_err(|e| format!("could not create {}: {e}", dir.display()))?;
            let safe_hosts = hosts
                .chars()
                .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '_' })
                .collect::<String>();
            let path = dir.join(format!("run-{safe_hosts}.out"));
            {
                use std::io::Write as _;
                let mut file = spacedeck::statedir::open_private(&path, false)
                    .map_err(|e| format!("could not write {}: {e}", path.display()))?;
                file.write_all(text.as_bytes())
                    .map_err(|e| format!("could not write {}: {e}", path.display()))?;
            }
            let _ = app;
            Ok((
                vec![editor(), path.display().to_string()],
                format!("run output {hosts}"),
            ))
        }
    }
}

#[cfg(feature = "native")]
/// Maps a crossterm key onto the cockpit's own small vocabulary.
///
/// A Ctrl- or Alt-modified character maps to nothing. It used to map to the
/// bare letter, so terminal and multiplexer habits — Ctrl-P, Ctrl-W, or an Esc
/// that tmux merged with the next key into Alt — ran ping, a watch, or
/// whatever that letter does. The chords the cockpit does bind (Ctrl-C,
/// Ctrl-T) are matched before this is reached.
fn map_key(key: &crossterm::event::KeyEvent) -> Option<Key> {
    if matches!(key.code, KeyCode::Char(_))
        && key
            .modifiers
            .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT | KeyModifiers::SUPER)
    {
        return None;
    }
    Some(match key.code {
        KeyCode::Char(c) => Key::Char(c),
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
fn absorb_fleet(app: &mut App, result: Result<Vec<spacedeck::telemetry::HostSample>, String>) {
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

    let encoded = base64::engine::general_purpose::STANDARD.encode(text.as_bytes());
    let mut out = std::io::stdout();
    write!(out, "\x1b]52;c;{encoded}\x07").map_err(|e| format!("could not copy: {e}"))?;
    out.flush().map_err(|e| format!("could not copy: {e}"))
}

#[cfg(all(test, feature = "native"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod placement_tests {
    use super::{Placement, placed_argv};

    fn ssh() -> Vec<String> {
        vec!["ssh".to_owned(), "user@fieldnode".to_owned()]
    }

    /// Suspending hands the terminal over unchanged.
    ///
    /// Outside zellij there is nothing to ask for a pane, and wrapping the
    /// command in something that is not installed would turn "open a shell"
    /// into "command not found".
    #[test]
    fn suspending_runs_the_command_itself_and_nothing_around_it() {
        assert_eq!(placed_argv(&ssh(), Placement::Suspend, "fieldnode"), ssh());
    }

    /// A pane is named, closes when the shell exits, and opens beside the
    /// cockpit rather than over it.
    #[test]
    fn a_pane_is_named_and_closes_with_the_shell() {
        let argv = placed_argv(&ssh(), Placement::Pane, "fieldnode");
        assert_eq!(argv[0], "zellij");
        assert_eq!(argv[1], "run");
        assert!(argv.contains(&"--name".to_owned()));
        assert!(argv.contains(&"fieldnode".to_owned()));
        assert!(argv.contains(&"--close-on-exit".to_owned()));
        assert!(argv.contains(&"--direction".to_owned()));
        // The command comes after `--`, so a flag in it is the shell's and not
        // zellij's.
        let separator = argv.iter().position(|a| a == "--").unwrap();
        assert_eq!(&argv[separator + 1..], ssh().as_slice());
    }

    #[test]
    fn a_floating_pane_asks_for_one() {
        let argv = placed_argv(&ssh(), Placement::Floating, "fieldnode");
        assert!(argv.contains(&"--floating".to_owned()));
    }

    /// An editor replaces the cockpit's own pane and blocks until it exits.
    ///
    /// `E` and `e` need a return point: "on return, re-validate the config" is
    /// only meaningful if there is a moment that counts as the return, and a
    /// pane opened beside the cockpit never produces one.
    #[test]
    fn an_editor_replaces_the_cockpits_pane_and_blocks() {
        let argv = placed_argv(
            &["vi".to_owned(), "/tmp/config.toml".to_owned()],
            Placement::InPlace,
            "config.toml",
        );
        assert!(argv.contains(&"--in-place".to_owned()));
        assert!(argv.contains(&"--blocking".to_owned()));
        assert!(argv.contains(&"--close-replaced-pane".to_owned()));
    }

    /// `auto` reads the environment, and a named zellij placement outside
    /// zellij falls back rather than failing.
    #[test]
    fn placement_resolves_against_the_environment_and_falls_back_safely() {
        use spacedeck::inventory::OpenIn;

        let outside = |configured| super::placement_for(configured, false);
        let inside = |configured| super::placement_for(configured, true);

        assert_eq!(outside(OpenIn::Auto), Placement::Suspend);
        assert_eq!(
            outside(OpenIn::Pane),
            Placement::Suspend,
            "a pane outside zellij has nothing to ask for one"
        );
        assert_eq!(outside(OpenIn::Floating), Placement::Suspend);

        assert_eq!(inside(OpenIn::Auto), Placement::Pane);
        assert_eq!(inside(OpenIn::Tab), Placement::Tab);
        assert_eq!(inside(OpenIn::Floating), Placement::Floating);
        assert_eq!(
            inside(OpenIn::Suspend),
            Placement::Suspend,
            "an explicit suspend is honoured inside zellij too"
        );
    }
}

#[cfg(all(test, feature = "native"))]
mod key_tests {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    use crate::app::Key;

    /// Ctrl- and Alt-letters are not the bare letter: Ctrl-P used to
    /// ping and Ctrl-G to toggle the GPU filter.
    #[test]
    fn a_modified_letter_is_not_the_bare_letter() {
        let key = |code, modifiers| super::map_key(&KeyEvent::new(code, modifiers));
        assert_eq!(
            key(KeyCode::Char('p'), KeyModifiers::NONE),
            Some(Key::Char('p'))
        );
        assert_eq!(
            key(KeyCode::Char('P'), KeyModifiers::SHIFT),
            Some(Key::Char('P'))
        );
        assert_eq!(key(KeyCode::Char('p'), KeyModifiers::CONTROL), None);
        assert_eq!(key(KeyCode::Char('g'), KeyModifiers::ALT), None);
        assert_eq!(key(KeyCode::Char('j'), KeyModifiers::CONTROL), None);
        assert_eq!(key(KeyCode::Enter, KeyModifiers::NONE), Some(Key::Enter));
        assert_eq!(
            key(KeyCode::BackTab, KeyModifiers::SHIFT),
            Some(Key::BackTab)
        );
    }
}

#[cfg(all(test, feature = "native"))]
mod ctrl_c_tests {
    use crate::app::{App, RequestKind};

    /// Ctrl-C quits unless something that changes the fleet is out: a read
    /// in the action slot is dropped like a sweep, with no "may still be
    /// running" sentence.
    #[test]
    fn ctrl_c_quits_over_a_read_and_abandons_only_a_mutation() {
        let mut app = App::new(Vec::new());
        let read = app.begin_request(RequestKind::Jobs, false);
        assert!(super::ctrl_c_quits(Some(&read), false));
        assert!(super::ctrl_c_quits(None, false));
        let mutation = app.begin_request(RequestKind::Action, true);
        assert!(!super::ctrl_c_quits(Some(&mutation), false));
        assert!(!super::ctrl_c_quits(None, true), "a live run is a mutation");
    }
}

#[cfg(all(test, feature = "native"))]
mod poll_tests {
    /// An active live run, sweep, or action selects the short poll timeout (10 ms)
    /// to keep animations smooth and stream draining prompt, while an idle cockpit
    /// falls back to the long poll timeout (200 ms) to keep CPU idle.
    #[test]
    fn active_live_run_triggers_short_poll_and_idle_cockpit_long_polls() {
        assert_eq!(super::event_poll_timeout_millis(false, false, false), 200);
        assert_eq!(super::event_poll_timeout_millis(false, false, true), 10);
        assert_eq!(super::event_poll_timeout_millis(true, false, false), 10);
        assert_eq!(super::event_poll_timeout_millis(false, true, false), 10);
        assert_eq!(super::event_poll_timeout_millis(true, true, true), 10);
    }
}

#[cfg(all(test, feature = "native"))]
mod theme_tests {
    use spacedeck::inventory::Theme;

    /// `NO_COLOR` overrides the configuration, and an empty value does not.
    ///
    /// The convention is explicit that the variable must be *set and
    /// non-empty*; treating `NO_COLOR=` as a request for monochrome would make
    /// an empty export from a shell profile silently drop every colour.
    #[test]
    fn no_color_wins_over_the_configured_theme_when_it_is_set() {
        assert_eq!(super::theme_for(Theme::Dark, true), Theme::Mono);
        assert_eq!(super::theme_for(Theme::Light, true), Theme::Mono);
        assert_eq!(super::theme_for(Theme::Dark, false), Theme::Dark);
        assert_eq!(super::theme_for(Theme::Light, false), Theme::Light);
    }
}

#[cfg(all(test, feature = "native"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod sweep_tests {
    use super::{Answer, Freshness, absorb, finish_request, start, start_fenced, start_sweep};
    use crate::View;
    use crate::app::App;
    use crate::ops::{
        CancelAnswer, CancelRequest, CannedOps, FleetOps, Gated, JobListing, JobRow, Listing,
        LogChunk, OpsError, OpsFuture, Plan, ResumeAnswer, ResumeRequest, RunAnswer, WakeRequest,
    };
    use spacedeck::telemetry::{GpuSample, HostSample};
    use std::sync::{Arc, Mutex};

    /// Each canned cancel and wake answer shows the status line
    /// and alarm the fixture records. The browser cockpit reads the same file
    /// through its own absorb, so the two faces cannot drift apart.
    #[test]
    fn cancel_and_wake_answers_show_the_status_both_faces_share() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/status_parity.json")).unwrap();
        let cases = fixture["cases"].as_array().unwrap();
        assert!(!cases.is_empty());
        for case in cases {
            let name = case["name"].as_str().unwrap();
            let answer = match (case.get("cancel"), case.get("wake")) {
                (Some(cancel), None) => Answer::Cancel {
                    result: Ok(Gated::Completed(
                        serde_json::from_value(cancel.clone()).unwrap(),
                    )),
                    jobs: None,
                },
                (None, Some(wake)) => Answer::Wake {
                    result: Ok(Gated::Completed(
                        serde_json::from_value(wake.clone()).unwrap(),
                    )),
                },
                _ => panic!("{name}: a case holds exactly one of cancel or wake"),
            };
            let mut app = App::new(Vec::new());
            absorb(
                &mut app,
                &mut Freshness::default(),
                &CannedOps::default(),
                answer,
            );
            assert_eq!(app.status, case["status"].as_str().unwrap(), "{name}");
            assert_eq!(app.alarm, case["alarm"].as_bool().unwrap(), "{name}");
        }
    }

    #[test]
    fn failed_approved_submit_and_run_return_their_token_for_one_revocation() {
        let submit = Answer::Submit {
            result: Err(OpsError::refused("submit failed")),
        };
        let run = Answer::Run {
            result: Err("run failed".to_owned().into()),
            host_set: "edge".to_owned(),
            command: vec!["true".to_owned()],
            cwd: None,
            env: Vec::new(),
            outcomes: Vec::new(),
        };
        assert_eq!(
            super::approved_plan_token_to_revoke(Some("submit-token"), &submit).as_deref(),
            Some("submit-token")
        );
        assert_eq!(
            super::approved_plan_token_to_revoke(Some("run-token"), &run).as_deref(),
            Some("run-token")
        );
    }

    #[test]
    fn successful_approved_submit_does_not_return_its_token_for_revocation() {
        let answer = Answer::Submit {
            result: Ok(Gated::Completed(crate::ops::SubmitAnswer::Already(
                crate::ops::AlreadySubmitted {
                    schema: "v1".to_owned(),
                    ok: true,
                    idempotent: true,
                    manifest_id: "manifest".to_owned(),
                    run_id: None,
                    note: "already accepted".to_owned(),
                },
            ))),
        };
        assert_eq!(
            super::approved_plan_token_to_revoke(Some("submit-token"), &answer),
            None
        );
    }

    #[test]
    fn an_approved_plan_answer_retires_the_old_token_while_the_new_plan_stays_held() {
        let answer = Answer::Submit {
            result: Ok(Gated::Plan(Plan {
                token: "replacement-token".to_owned(),
                expires_at: 10,
                action: "submit".to_owned(),
                summary: "retry".to_owned(),
                hosts: Vec::new(),
                next_step: "retry".to_owned(),
                jobs: None,
                run_id: None,
                request: crate::ops::SubmitRequest::text("manifest", "idempotency"),
            })),
        };
        assert_eq!(
            super::approved_plan_token_to_revoke(Some("approved-token"), &answer).as_deref(),
            Some("approved-token")
        );
    }

    #[test]
    fn approved_effects_capture_tokens_from_every_pending_plan_kind() {
        let effect_token = |plan: crate::app::PendingPlan, effect: crate::Effect| {
            let mut app = App::new(Vec::new());
            app.set_pending_plan(plan);
            super::approved_plan_token(&app, &effect)
        };
        let mut submit = crate::ops::SubmitRequest::text("manifest", "submit-id");
        submit.plan_token = Some("submit-plan".to_owned());
        assert_eq!(
            effect_token(
                crate::app::PendingPlan::Submit(submit),
                crate::Effect::Submit {
                    manifest: "manifest".to_owned(),
                    token: "submit-id".to_owned(),
                    on: None,
                    plan: false,
                }
            )
            .as_deref(),
            Some("submit-plan")
        );
        let mut resume = ResumeRequest::new("manifest");
        resume.plan_token = Some("resume-plan".to_owned());
        assert_eq!(
            effect_token(
                crate::app::PendingPlan::Resume(resume),
                crate::Effect::Resume {
                    manifest: "manifest".to_owned(),
                    run_id: None,
                    on: None,
                }
            )
            .as_deref(),
            Some("resume-plan")
        );
        let mut sync = crate::ops::SyncRequest::new("profile");
        sync.plan_token = Some("sync-plan".to_owned());
        assert_eq!(
            effect_token(
                crate::app::PendingPlan::Sync(sync),
                crate::Effect::Sync {
                    profile: "profile".to_owned(),
                    on: None,
                    plan: false,
                }
            )
            .as_deref(),
            Some("sync-plan")
        );
        let mut cancel = CancelRequest::new("job");
        cancel.plan_token = Some("cancel-plan".to_owned());
        assert_eq!(
            effect_token(
                crate::app::PendingPlan::Cancel(cancel),
                crate::Effect::Cancel {
                    job: "job".to_owned(),
                }
            )
            .as_deref(),
            Some("cancel-plan")
        );
        let mut wake = WakeRequest::new("host");
        wake.plan_token = Some("wake-plan".to_owned());
        assert_eq!(
            effect_token(
                crate::app::PendingPlan::Wake(wake),
                crate::Effect::Wake {
                    host: "host".to_owned(),
                }
            )
            .as_deref(),
            Some("wake-plan")
        );
        let watch = crate::ops::WatchStartRequest {
            control_id: crate::ops::WatchControlId::new("tui-watch-test-0001").unwrap(),
            spec: crate::ops::WatchSpec::Sync(crate::ops::SyncWatchSpec {
                profile: "profile".to_owned(),
                on: None,
            }),
            plan_only: false,
            plan_token: Some("watch-plan".to_owned()),
            snapshot: None,
        };
        assert_eq!(
            effect_token(
                crate::app::PendingPlan::Watch(watch),
                crate::Effect::WatchStart {
                    profile: "profile".to_owned(),
                    on: None,
                    plan: false,
                }
            )
            .as_deref(),
            Some("watch-plan")
        );
    }

    struct PeekRecordingOps {
        canned: CannedOps,
        requested: Arc<Mutex<Vec<spacedeck::session::Backend>>>,
    }

    impl FleetOps for PeekRecordingOps {
        fn fleet(&self) -> OpsFuture<'_, Result<Vec<spacedeck::telemetry::HostSample>, OpsError>> {
            self.canned.fleet()
        }

        fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
            self.canned.jobs(all)
        }

        fn logs<'a>(
            &'a self,
            job: &'a str,
            offset: u64,
            stderr: bool,
        ) -> OpsFuture<'a, Result<LogChunk, OpsError>> {
            self.canned.logs(job, offset, stderr)
        }

        fn sync_profiles(&self) -> Vec<crate::ops::SyncRow> {
            self.canned.sync_profiles()
        }

        fn run<'a>(
            &'a self,
            host_set: &'a str,
            command: &'a [String],
            cwd: Option<&'a str>,
            env: &'a [String],
        ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
            self.canned.run(host_set, command, cwd, env)
        }

        fn cancel<'a>(
            &'a self,
            request: &'a CancelRequest,
        ) -> OpsFuture<'a, Result<CancelAnswer, OpsError>> {
            self.canned.cancel(request)
        }

        fn ssh_target(&self, host: &str) -> Option<String> {
            self.canned.ssh_target(host)
        }

        fn peek_for_backend<'a>(
            &'a self,
            _host: &'a str,
            _session: &'a str,
            backend: spacedeck::session::Backend,
        ) -> OpsFuture<'a, Result<String, OpsError>> {
            self.requested.lock().unwrap().push(backend);
            Box::pin(async { Ok("pane".to_owned()) })
        }
    }

    #[tokio::test]
    async fn session_repeek_preserves_the_selected_backend() {
        let requested = Arc::new(Mutex::new(Vec::new()));
        let ops = PeekRecordingOps {
            canned: CannedOps::default(),
            requested: Arc::clone(&requested),
        };
        let mut app = App::new(Vec::new());
        app.view = View::Sessions;
        app.last_peek = Some((
            "edge".to_owned(),
            "main".to_owned(),
            spacedeck::session::Backend::Zellij,
        ));

        let sweep = start_sweep(&mut app, &ops, true).expect("session re-peek");
        match sweep.future.await {
            Answer::Peek {
                backend,
                refresh: true,
                result: Ok(text),
                ..
            } => {
                assert_eq!(backend, spacedeck::session::Backend::Zellij);
                assert_eq!(text, "pane");
            }
            _ => panic!("expected a successful session re-peek"),
        }
        assert_eq!(
            requested.lock().unwrap().as_slice(),
            [spacedeck::session::Backend::Zellij]
        );
    }

    #[derive(Clone)]
    struct ResumeRecordingOps {
        canned: CannedOps,
        requests: Arc<Mutex<Vec<ResumeRequest>>>,
        diagnostic_jobs: Arc<Mutex<std::collections::VecDeque<Result<JobListing, OpsError>>>>,
        cancel_completed: bool,
    }

    impl FleetOps for ResumeRecordingOps {
        fn fleet(&self) -> OpsFuture<'_, Result<Vec<spacedeck::telemetry::HostSample>, OpsError>> {
            self.canned.fleet()
        }

        fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
            self.canned.jobs(all)
        }

        fn jobs_with_diagnostics(&self, all: bool) -> OpsFuture<'_, Result<JobListing, OpsError>> {
            Box::pin(async move {
                if let Ok(mut results) = self.diagnostic_jobs.lock()
                    && let Some(result) = results.pop_front()
                {
                    return result;
                }
                self.canned.jobs(all).await.map(JobListing::from)
            })
        }

        fn logs<'a>(
            &'a self,
            job: &'a str,
            offset: u64,
            stderr: bool,
        ) -> OpsFuture<'a, Result<LogChunk, OpsError>> {
            self.canned.logs(job, offset, stderr)
        }

        fn sync_profiles(&self) -> Vec<crate::ops::SyncRow> {
            self.canned.sync_profiles()
        }

        fn run<'a>(
            &'a self,
            host_set: &'a str,
            command: &'a [String],
            cwd: Option<&'a str>,
            env: &'a [String],
        ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
            self.canned.run(host_set, command, cwd, env)
        }

        fn cancel<'a>(
            &'a self,
            request: &'a CancelRequest,
        ) -> OpsFuture<'a, Result<CancelAnswer, OpsError>> {
            if self.cancel_completed {
                Box::pin(async {
                    Ok(Gated::Completed(crate::ops::Cancelled {
                        schema: "spacedeck/v1".to_owned(),
                        ok: true,
                        cancelled: Vec::new(),
                        summary: crate::ops::CancelSummary {
                            total: 0,
                            not_stopped: 0,
                        },
                        unreachable: Vec::new(),
                    }))
                })
            } else {
                self.canned.cancel(request)
            }
        }

        fn ssh_target(&self, host: &str) -> Option<String> {
            self.canned.ssh_target(host)
        }

        fn resume<'a>(
            &'a self,
            request: &'a ResumeRequest,
        ) -> OpsFuture<'a, Result<Gated<ResumeAnswer, ResumeRequest>, OpsError>> {
            let request = request.clone();
            let requests = Arc::clone(&self.requests);
            Box::pin(async move {
                requests
                    .lock()
                    .expect("resume request lock")
                    .push(request.clone());
                if request.plan_only {
                    let run_id = request.run_id.clone().unwrap_or_else(|| "a".repeat(64));
                    let mut request = request;
                    request.run_id = Some(run_id.clone());
                    Ok(Gated::Plan(Plan {
                        token: "resume-plan".to_owned(),
                        expires_at: u64::MAX,
                        action: "resume".to_owned(),
                        run_id: Some(run_id),
                        summary: "resume narrowed manifest\nLiveness uncertain for retained \
                            job(s):\n  sd-01JQZ000000000000000000000 on work-1: \
                            process_group_liveness_unknown"
                            .to_owned(),
                        hosts: vec!["work-1".to_owned()],
                        next_step: "press y".to_owned(),
                        jobs: None,
                        request,
                    }))
                } else {
                    Ok(Gated::Completed(ResumeAnswer::Preview(
                        crate::ops::ResumePreview {
                            schema: "spacedeck/v1".to_owned(),
                            ok: true,
                            manifest_id: request.manifest_id,
                            run_id: request.run_id.clone(),
                            found_on: "work-1".to_owned(),
                            total: 1,
                            already_placed: 1,
                            remaining: 0,
                            placed_now: 0,
                            unread_excluded: Vec::new(),
                            liveness_errors: vec![crate::ops::ResumeLivenessError {
                                host: "work-1".to_owned(),
                                job_id: "sd-01JQZ000000000000000000000".to_owned(),
                                liveness_error: "process_group_liveness_unknown".to_owned(),
                            }],
                        },
                    )))
                }
            })
        }
    }

    fn job(id: &str) -> JobRow {
        JobRow {
            id: id.to_owned(),
            run_id: None,
            host: "edge".to_owned(),
            tag: None,
            manifest: None,
            gang: None,
            status: spacedeck::job::JobStatus::Running,
            liveness_error: None,
        }
    }

    #[tokio::test]
    async fn native_resume_preserves_narrowing_through_plan_and_confirmation() {
        let ops = ResumeRecordingOps {
            canned: CannedOps::default(),
            requests: Arc::new(Mutex::new(Vec::new())),
            diagnostic_jobs: Arc::new(Mutex::new(std::collections::VecDeque::new())),
            cancel_completed: false,
        };
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        let effect = crate::Effect::Resume {
            manifest: "sweep".to_owned(),
            run_id: None,
            on: Some("@work".to_owned()),
        };
        let first = super::start(&mut app, &ops, effect).expect("resume plan request");
        absorb(&mut app, &mut fresh, &ops, first.await);
        assert_eq!(
            ops.requests.lock().expect("resume request lock")[0].on,
            Some("@work".to_owned())
        );
        let crate::app::Overlay::Confirm { plan, then } = app.overlay.clone() else {
            panic!("resume plan did not ask for confirmation")
        };
        assert!(plan.contains("process_group_liveness_unknown"), "{plan}");
        assert!(plan.contains(&"a".repeat(64)), "{plan}");
        assert_eq!(
            *then,
            crate::Effect::Resume {
                manifest: "sweep".to_owned(),
                run_id: Some("a".repeat(64)),
                on: Some("@work".to_owned()),
            }
        );

        let approved = app.on_key(crate::Key::Char('y'));
        let second = super::start(&mut app, &ops, approved).expect("approved resume");
        absorb(&mut app, &mut fresh, &ops, second.await);
        let requests = ops.requests.lock().expect("resume request lock");
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[1].on, Some("@work".to_owned()));
        assert_eq!(requests[1].run_id, Some("a".repeat(64)));
        assert!(!requests[1].plan_only);
        assert_eq!(requests[1].plan_token.as_deref(), Some("resume-plan"));
        assert!(app.status.contains("work-1"), "{}", app.status);
        assert!(app.status.contains(&format!("run-id {}", "a".repeat(64))));
        assert!(
            app.status.contains("process_group_liveness_unknown"),
            "{}",
            app.status
        );
    }

    #[tokio::test]
    async fn explicit_resume_run_id_survives_preview_and_approval() {
        let run_id = "c".repeat(64);
        let ops = ResumeRecordingOps {
            canned: CannedOps::default(),
            requests: Arc::new(Mutex::new(Vec::new())),
            diagnostic_jobs: Arc::new(Mutex::new(std::collections::VecDeque::new())),
            cancel_completed: false,
        };
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        let effect = crate::Effect::Resume {
            manifest: "sweep".to_owned(),
            run_id: Some(run_id.clone()),
            on: None,
        };
        let preview = super::start(&mut app, &ops, effect).expect("resume plan request");
        absorb(&mut app, &mut fresh, &ops, preview.await);

        let crate::app::Overlay::Confirm { then, .. } = app.overlay.clone() else {
            panic!("resume plan did not ask for confirmation")
        };
        assert_eq!(
            *then,
            crate::Effect::Resume {
                manifest: "sweep".to_owned(),
                run_id: Some(run_id.clone()),
                on: None,
            }
        );

        let approved = app.on_key(crate::Key::Char('y'));
        let placement = super::start(&mut app, &ops, approved).expect("approved resume");
        absorb(&mut app, &mut fresh, &ops, placement.await);
        let requests = ops.requests.lock().expect("resume request lock");
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].run_id, Some(run_id.clone()));
        assert_eq!(requests[1].run_id, Some(run_id.clone()));
        assert!(app.status.contains(&format!("run-id {run_id}")));
    }

    #[test]
    fn typed_resume_refusal_is_retained_in_the_scrollable_detail_overlay() {
        let ids = ["a".repeat(64), "b".repeat(64), "c".repeat(64)];
        let message = format!(
            "ambiguous run; use resume sweep --run-id ID\ncandidate IDs:\n{}",
            ids.join("\n")
        );
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::Resume {
                result: Err(crate::ops::OpsError::refused(message.clone())),
            },
        );

        assert_eq!(app.failure.as_deref(), Some(message.as_str()));
        let crate::app::Overlay::Detail { title, body } = app.overlay else {
            panic!("refusal should open its scrollable details")
        };
        assert_eq!(title, "resume refused");
        assert_eq!(body.join("\n"), message);
    }

    #[test]
    fn submit_status_exposes_full_run_identity_for_new_and_replayed_submissions() {
        let run_id = "b".repeat(64);
        let replay = crate::ops::SubmitAnswer::Already(crate::ops::AlreadySubmitted {
            schema: "spacedeck/v1".to_owned(),
            ok: true,
            idempotent: true,
            manifest_id: "sweep".to_owned(),
            run_id: Some(run_id.clone()),
            note: "same token".to_owned(),
        });
        let placed = crate::ops::SubmitAnswer::Placed(crate::ops::Submitted {
            schema: "spacedeck/v1".to_owned(),
            ok: true,
            manifest_id: "sweep".to_owned(),
            run_id: Some(run_id.clone()),
            total: 0,
            finished: Vec::new(),
            running: Vec::new(),
            unplaced: Vec::new(),
            note: String::new(),
        });

        assert!(crate::adapter::submit_status(&replay).contains(&format!("run-id {run_id}")));
        assert!(crate::adapter::submit_status(&placed).contains(&format!("run-id {run_id}")));
    }

    #[test]
    fn gang_watch_plan_keeps_the_selected_run_in_the_confirmation_request() {
        let run_id = "e".repeat(64);
        let typed_run_id = spacedeck::run::RunId::parse(run_id.clone()).unwrap();
        let snapshot = crate::ops::GangWatchSnapshot {
            manifest_id: "study-42".to_owned(),
            run_id: Some(typed_run_id.clone()),
            found_on: "edge".to_owned(),
            members: Vec::new(),
            policy: crate::ops::WatchPolicy::Kill,
            grace_secs: 5,
        };
        let request = crate::ops::WatchStartRequest {
            control_id: crate::ops::WatchControlId::new("tui-watch-test-0001")
                .expect("watch control identity"),
            spec: crate::ops::WatchSpec::Gang(crate::ops::GangWatchSpec {
                gang_id: "study-42".to_owned(),
                run_id: Some(typed_run_id),
                on: "@all".to_owned(),
                interval_secs: 2,
                grace_secs: 5,
            }),
            plan_only: true,
            plan_token: None,
            snapshot: Some(snapshot),
        };
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();

        absorb(
            &mut app,
            &mut fresh,
            &ops,
            Answer::WatchStart {
                result: Ok(crate::ops::WatchStartAnswer::Planned {
                    plan_token: "watch-plan".to_owned(),
                    expires_at: u64::MAX,
                    summary: "watch gang study-42".to_owned(),
                    request,
                }),
            },
        );

        let crate::app::Overlay::Confirm { plan, then } = app.overlay.clone() else {
            panic!("gang watch plan should ask for confirmation")
        };
        assert!(plan.contains(&run_id), "{plan}");
        assert_eq!(
            *then,
            crate::Effect::WatchGangStart {
                gang_id: "study-42".to_owned(),
                run_id: Some(run_id.clone()),
                on: "@all".to_owned(),
                plan: false,
            }
        );
        let Some(crate::app::PendingPlan::Watch(request)) = app.pending_plan else {
            panic!("canonical watch request should remain pending")
        };
        assert_eq!(
            request
                .snapshot
                .as_ref()
                .and_then(|snapshot| snapshot.run_id.as_ref()),
            Some(&spacedeck::run::RunId::parse(run_id).unwrap())
        );
    }

    #[test]
    fn malformed_explicit_gang_watch_run_id_fails_closed() {
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        let future = start(
            &mut app,
            &ops,
            crate::Effect::WatchGangStart {
                gang_id: "study-42".to_owned(),
                run_id: Some("legacy-name".to_owned()),
                on: "@all".to_owned(),
                plan: true,
            },
        );

        assert!(future.is_none());
        assert!(app.status.contains("invalid gang watch run identity"));
    }

    /// The read-path counter hears about a view the person opened and about a
    /// peek, and about nothing else a keystroke does.
    #[test]
    fn a_view_change_and_a_peek_are_counted_and_a_keystroke_that_is_neither_is_not() {
        let ops = CannedOps::default();
        super::note_usage(&ops, View::Fleet, View::Sessions, &crate::Effect::None);
        super::note_usage(
            &ops,
            View::Sessions,
            View::Sessions,
            &crate::Effect::RefreshSessions,
        );
        super::note_usage(
            &ops,
            View::Sessions,
            View::Sessions,
            &crate::Effect::Peek {
                host: "h1".to_owned(),
                session: "main".to_owned(),
                backend: spacedeck::session::Backend::Tmux,
            },
        );
        super::note_usage(&ops, View::Sessions, View::Sessions, &crate::Effect::None);
        let noted = ops.noted.lock().unwrap().clone();
        assert_eq!(noted, vec!["view sessions".to_owned(), "peek".to_owned()]);
    }

    /// A refresh that fails keeps the rows and says how old they are.
    ///
    /// Leaving the table up is the right call; leaving it up looking current
    /// is not. The operator reads `running` off a table that stopped
    /// updating, and the status line is the only place that can say so.
    #[test]
    fn a_failed_refresh_keeps_the_rows_and_dates_them() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::Jobs(Ok(JobListing::from(Listing::complete(vec![job("sd-1")])))),
        );
        assert_eq!(app.jobs.len(), 1);
        assert!(!app.alarm);

        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::Jobs(Err("the server answered 502".into())),
        );
        assert_eq!(app.jobs.len(), 1, "a failure must not blank the table");
        assert!(app.alarm, "a failure is drawn as one");
        assert!(
            app.status.contains("502") && app.status.contains("showing data from"),
            "{}",
            app.status
        );

        // A view that never had data has nothing to date.
        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::Fleet(Err("down".into()), std::collections::BTreeMap::new()),
        );
        assert_eq!(app.status, "down");
    }

    fn job_result(id: &str, retention_warnings: &[&str]) -> JobListing {
        JobListing {
            listing: Listing::complete(vec![job(id)]),
            retention_warnings: retention_warnings
                .iter()
                .map(|warning| (*warning).to_owned())
                .collect(),
        }
    }

    fn diagnostic_ops(
        results: Vec<Result<JobListing, OpsError>>,
        cancel_completed: bool,
    ) -> ResumeRecordingOps {
        ResumeRecordingOps {
            canned: CannedOps::default(),
            requests: Arc::new(Mutex::new(Vec::new())),
            diagnostic_jobs: Arc::new(Mutex::new(results.into())),
            cancel_completed,
        }
    }

    #[tokio::test]
    async fn native_jobs_refresh_keeps_diagnostics_clears_them_and_dates_failures() {
        let ops = diagnostic_ops(
            vec![
                Ok(job_result("sd-initial", &["edge"])),
                Ok(job_result("sd-refreshed", &[])),
                Err("jobs refresh failed".into()),
            ],
            false,
        );
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        app.view = View::Jobs;

        let mut initial = start_sweep(&mut app, &ops, false).expect("initial jobs sweep");
        let answer = initial.future.as_mut().await;
        finish_request(&mut app, &mut fresh, &ops, &initial, answer);
        assert_eq!(app.jobs[0].id, "sd-initial");
        assert_eq!(app.jobs_retention_warnings, vec!["edge"]);

        let mut refresh = start_fenced(&mut app, &ops, &crate::Effect::RefreshJobs)
            .expect("explicit jobs refresh");
        let answer = refresh.future.as_mut().await;
        finish_request(&mut app, &mut fresh, &ops, &refresh, answer);
        assert_eq!(app.jobs[0].id, "sd-refreshed");
        assert!(app.jobs_retention_warnings.is_empty());

        let mut failed =
            start_fenced(&mut app, &ops, &crate::Effect::RefreshJobs).expect("failed jobs refresh");
        let answer = failed.future.as_mut().await;
        finish_request(&mut app, &mut fresh, &ops, &failed, answer);
        assert_eq!(app.jobs[0].id, "sd-refreshed");
        assert!(app.load_errors.contains_key(&View::Jobs));
        assert!(app.alarm);
    }

    #[tokio::test]
    async fn native_cancel_refresh_keeps_retention_diagnostics_and_cancel_status() {
        let ops = diagnostic_ops(vec![Ok(job_result("sd-after-cancel", &["edge"]))], true);
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        let answer = start(
            &mut app,
            &ops,
            crate::Effect::Cancel {
                job: "sd-before-cancel".to_owned(),
            },
        )
        .expect("cancel operation");

        absorb(&mut app, &mut fresh, &ops, answer.await);
        assert_eq!(app.jobs[0].id, "sd-after-cancel");
        assert_eq!(app.jobs_retention_warnings, vec!["edge"]);
        assert_eq!(app.status, "cancel: 0/0 job(s) stopped");
        assert!(!app.alarm);

        let failed_ops = diagnostic_ops(vec![Err("post-cancel refresh failed".into())], true);
        let mut retained = App::new(Vec::new());
        retained.absorb_jobs_with_diagnostics(JobListing {
            listing: Listing::complete(vec![job("sd-retained")]),
            retention_warnings: vec!["old-host".to_owned()],
        });
        let answer = start(
            &mut retained,
            &failed_ops,
            crate::Effect::Cancel {
                job: "sd-before-cancel".to_owned(),
            },
        )
        .expect("cancel operation with failed refresh");
        absorb(
            &mut retained,
            &mut Freshness::default(),
            &failed_ops,
            answer.await,
        );
        assert_eq!(retained.jobs[0].id, "sd-retained");
        assert_eq!(retained.jobs_retention_warnings, vec!["old-host"]);
        assert!(retained.load_errors.contains_key(&View::Jobs));
        assert_eq!(retained.status, "cancel: 0/0 job(s) stopped");
        assert!(retained.alarm, "refresh failure must remain signaled");
    }

    #[test]
    fn an_authoritative_expired_gang_watch_is_shown_as_unsupervised() {
        let mut app = App::new(Vec::new());
        let run_id = "f".repeat(64);
        app.watch_operation = Some("watch-1".to_owned());
        app.watch_kind = Some(crate::ops::WatchKind::Gang);
        app.watch_gang_id = Some("study-42".to_owned());
        let mut fresh = Freshness::default();
        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::WatchStatus(Ok(crate::ops::WatchStatus {
                operation_id: "watch-1".to_owned(),
                kind: crate::ops::WatchKind::Gang,
                lifecycle: crate::ops::WatchLifecycle::Unsupervised,
                lease_secs: None,
                error: None,
                snapshot: Some(crate::ops::GangWatchSnapshot {
                    manifest_id: "study-42".to_owned(),
                    run_id: Some(spacedeck::run::RunId::parse(run_id.clone()).unwrap()),
                    found_on: "edge".to_owned(),
                    members: Vec::new(),
                    policy: crate::ops::WatchPolicy::Notify,
                    grace_secs: 1,
                }),
                events: Vec::new(),
                dropped_events: 0,
            })),
        );
        assert_eq!(
            app.watch_lifecycle,
            Some(crate::ops::WatchLifecycle::Unsupervised)
        );
        assert_eq!(app.watch_gang_id.as_deref(), Some("study-42"));
        assert_eq!(app.watch_run_id.as_deref(), Some(run_id.as_str()));
        assert!(app.status.contains("unsupervised"), "{}", app.status);
        assert!(app.status.contains(&format!("run-id {run_id}")));
    }

    /// Hosts that could not be asked are said, not swallowed.
    #[test]
    fn an_unreachable_host_is_announced_next_to_the_count() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::Jobs(Ok(JobListing::from(Listing {
                rows: vec![job("sd-1")],
                unreachable: 2,
            }))),
        );
        assert_eq!(
            app.status,
            "1 job(s), 1 active — 2 host(s) unreachable, not counted"
        );
        assert!(!app.alarm);
    }

    #[test]
    fn recent_submit_history_reorders_only_available_native_files() {
        let history = vec![crate::ops::HistoryRow {
            at: "now".to_owned(),
            action: "submit".to_owned(),
            on: "@all".to_owned(),
            argv: vec!["/manifests/recent.toml".to_owned()],
            plan_only: false,
        }];
        let ordered = super::recent_manifests(
            &history,
            vec![
                "/manifests/old.toml".to_owned(),
                "/manifests/recent.toml".to_owned(),
            ],
        );
        assert_eq!(
            ordered,
            vec![
                "/manifests/recent.toml".to_owned(),
                "/manifests/old.toml".to_owned()
            ]
        );

        let stale = super::recent_manifests(&history, vec!["/manifests/old.toml".to_owned()]);
        assert_eq!(stale, vec!["/manifests/old.toml".to_owned()]);
    }

    /// An action the operator asked for is a future that borrows no state.
    ///
    /// This is what lets the loop draw and read keys while the fleet is being
    /// asked: `start` gives the future back, and only `absorb` touches the
    /// cockpit again.
    #[tokio::test]
    async fn an_action_is_started_then_absorbed_with_the_state_free_in_between() {
        let ops = CannedOps {
            run: vec![crate::ops::RunRow {
                hosts: "edge".to_owned(),
                exit: Some(0),
                output: "ok".to_owned(),
            }],
            ..CannedOps::default()
        };
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        let work = super::start(
            &mut app,
            &ops,
            crate::Effect::Run {
                host_set: "edge".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
            },
        )
        .expect("a run is a wait");
        // The state is ours to draw and change while the run is out.
        assert_eq!(app.status, "running on edge");
        app.view = View::Jobs;
        let answer = work.await;
        absorb(&mut app, &mut fresh, &ops, answer);
        assert_eq!(app.run_results.len(), 1);
        assert_eq!(
            app.status,
            "1 host(s): 1 ok, 0 failed, 0 unreachable — 1 distinct answer(s)"
        );
        assert_eq!(app.view, View::Jobs, "moving view meanwhile is allowed");
    }

    /// `tui --remote` runs come back whole, with the hosts that did not run
    /// handed over beside the rows; those hosts must read `unreachable`, not
    /// as empty rows under "N distinct answer(s)".
    #[tokio::test]
    async fn a_whole_run_from_a_remote_source_shows_the_hosts_that_did_not_run() {
        let mut down = spacedeck::contract::HostResult::ok("node1", 0, String::new(), 5);
        down.status = spacedeck::contract::HostStatus::Unreachable;
        down.exit = None;
        down.error = Some("could not reach node1: No route to host".to_owned());
        let ops = CannedOps {
            run: vec![crate::ops::RunRow {
                hosts: "node1".to_owned(),
                exit: None,
                output: String::new(),
            }],
            run_outcomes: std::sync::Arc::new(std::sync::Mutex::new(vec![down])),
            ..CannedOps::default()
        };
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        let work = super::start(
            &mut app,
            &ops,
            crate::Effect::Run {
                host_set: "node1".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
            },
        )
        .expect("a run is a wait");
        let answer = work.await;
        absorb(&mut app, &mut fresh, &ops, answer);
        let outcome = app.row_outcome(&app.run_results[0]).expect("an outcome");
        assert_eq!(outcome.status, spacedeck::contract::HostStatus::Unreachable);
        assert!(app.status.contains("1 unreachable"), "{}", app.status);
        assert!(app.alarm);
        assert!(
            crate::ops::FleetOps::take_run_outcomes(&ops).is_empty(),
            "outcomes are taken once"
        );
    }

    /// The native executor sends an unapproved wake as a plan request, so
    /// `W` alone can never put a packet on the wire.
    #[tokio::test]
    async fn the_first_wake_is_a_plan_request() {
        let ops = CannedOps {
            plans_wakes: true,
            ..CannedOps::default()
        };
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        let work = super::start(
            &mut app,
            &ops,
            crate::Effect::Wake {
                host: "edge".to_owned(),
            },
        )
        .expect("a wake is a wait");
        let answer = work.await;
        absorb(&mut app, &mut fresh, &ops, answer);
        let wakes = ops.wakes.lock().unwrap().clone();
        assert_eq!(wakes.len(), 1);
        assert!(wakes[0].plan_only, "{wakes:?}");
        assert!(wakes[0].plan_token.is_none(), "{wakes:?}");
        assert!(matches!(app.overlay, crate::app::Overlay::Confirm { .. }));

        // Only `y` on that plan sends the request that consumes it.
        let effect = app.on_key(crate::Key::Char('y'));
        let work = super::start(&mut app, &ops, effect).expect("the approved wake");
        let _ = work.await;
        let wakes = ops.wakes.lock().unwrap().clone();
        assert!(!wakes[1].plan_only, "{wakes:?}");
        assert_eq!(wakes[1].plan_token.as_deref(), Some("canned-wake-plan"));
    }

    #[tokio::test]
    async fn an_expired_typed_plan_dispatches_its_revocation() {
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        app.show_confirmation(
            "resume manifest.toml".to_owned(),
            crate::Effect::Resume {
                manifest: "manifest.toml".to_owned(),
                run_id: None,
                on: None,
            },
            Some("plan-resume".to_owned()),
            Some(10),
            Some("resume".to_owned()),
        );
        app.now_ms = Some(10_000);

        let effect = app.on_key(crate::Key::Char('y'));
        let crate::Effect::RevokePlan { token } = effect else {
            panic!("expired confirmation should revoke its token");
        };
        assert_eq!(token, "plan-resume");
        let Some(future) = super::start(&mut app, &ops, crate::Effect::RevokePlan { token }) else {
            panic!("revocation should dispatch as an operation");
        };
        assert!(matches!(future.await, super::Answer::RevokePlan { .. }));
    }

    /// A confirmation answered while the action slot holds another request
    /// (often only a watch heartbeat). `y` keeps it up for a second press
    /// instead of dropping the approval; `n` withdraws the plan after the
    /// action instead of refusing the withdrawal.
    #[test]
    fn a_confirmation_answered_while_the_action_slot_is_busy_keeps_its_plan() {
        let ops = CannedOps::default();
        for key in ['y', 'n'] {
            let mut app = App::new(Vec::new());
            app.show_confirmation(
                "resume manifest.toml".to_owned(),
                crate::Effect::Resume {
                    manifest: "manifest.toml".to_owned(),
                    run_id: None,
                    on: None,
                },
                Some("plan-resume".to_owned()),
                None,
                None,
            );
            let busy: super::AnswerFuture<'_> = Box::pin(std::future::pending());
            let mut action = Some(super::attach_ticket(
                &mut app,
                &crate::Effect::WatchHeartbeat,
                busy,
                None,
            ));
            let mut sweep = None;
            let mut revoke_queue = std::collections::VecDeque::new();

            let outcome = super::apply_key(
                &mut app,
                &ops,
                &mut action,
                &mut sweep,
                &mut revoke_queue,
                crate::Key::Char(key),
            );

            assert!(matches!(outcome, super::KeyOutcome::Done));
            if key == 'y' {
                assert!(
                    matches!(app.overlay, crate::app::Overlay::Confirm { .. }),
                    "{:?}",
                    app.overlay
                );
                assert_eq!(
                    app.confirmation
                        .as_ref()
                        .and_then(|confirmation| confirmation.plan_token.as_deref()),
                    Some("plan-resume")
                );
                assert!(revoke_queue.is_empty());
            } else {
                assert!(app.confirmation.is_none());
                assert_eq!(revoke_queue, ["plan-resume"]);
            }
        }
    }

    struct RevokeRecordingOps {
        canned: CannedOps,
        revoked: Arc<Mutex<Vec<String>>>,
    }

    impl FleetOps for RevokeRecordingOps {
        fn fleet(&self) -> OpsFuture<'_, Result<Vec<spacedeck::telemetry::HostSample>, OpsError>> {
            self.canned.fleet()
        }

        fn jobs(&self, all: bool) -> OpsFuture<'_, Result<Listing<JobRow>, OpsError>> {
            self.canned.jobs(all)
        }

        fn logs<'a>(
            &'a self,
            job: &'a str,
            offset: u64,
            stderr: bool,
        ) -> OpsFuture<'a, Result<LogChunk, OpsError>> {
            self.canned.logs(job, offset, stderr)
        }

        fn sync_profiles(&self) -> Vec<crate::ops::SyncRow> {
            self.canned.sync_profiles()
        }

        fn run<'a>(
            &'a self,
            host_set: &'a str,
            command: &'a [String],
            cwd: Option<&'a str>,
            env: &'a [String],
        ) -> OpsFuture<'a, Result<RunAnswer, OpsError>> {
            self.canned.run(host_set, command, cwd, env)
        }

        fn cancel<'a>(
            &'a self,
            request: &'a CancelRequest,
        ) -> OpsFuture<'a, Result<CancelAnswer, OpsError>> {
            self.canned.cancel(request)
        }

        fn ssh_target(&self, host: &str) -> Option<String> {
            self.canned.ssh_target(host)
        }

        fn revoke_plan<'a>(&'a self, token: &'a str) -> OpsFuture<'a, Result<String, OpsError>> {
            self.revoked.lock().unwrap().push(token.to_owned());
            Box::pin(async { Ok("revoked".to_owned()) })
        }
    }

    /// A revocation that fails retryably is sent again after its wait, until
    /// the retries run out; one that succeeds or is refused is not.
    #[test]
    fn a_failed_revocation_is_retried_after_its_wait_and_then_left_to_its_ttl() {
        let mut app = App::new(Vec::new());
        let withdraw = crate::Effect::RevokePlan {
            token: "withdrawn".to_owned(),
        };
        let token = super::approved_plan_token(&app, &withdraw);
        let busy: super::AnswerFuture<'_> = Box::pin(std::future::pending());
        let in_flight = super::attach_ticket(&mut app, &withdraw, busy, token);
        let failed = |retryable| super::Answer::RevokePlan {
            result: Err(OpsError::transport("server gone", retryable)),
            plans: None,
        };
        let succeeded = super::Answer::RevokePlan {
            result: Ok("revoked".to_owned()),
            plans: None,
        };
        assert_eq!(
            super::revocation_outcome(&in_flight, &failed(true)),
            Some(("withdrawn".to_owned(), Some(true)))
        );
        assert_eq!(
            super::revocation_outcome(&in_flight, &succeeded),
            Some(("withdrawn".to_owned(), None))
        );
        assert_eq!(
            super::revocation_outcome(&in_flight, &super::Answer::Plans(Ok(Vec::new()))),
            None
        );

        let start = std::time::Instant::now();
        let mut clock = super::RevokeRetryClock::default();
        let mut queue = std::collections::VecDeque::new();
        let mut now = start;
        for delay in crate::app::REVOKE_RETRY_DELAYS {
            clock.record(
                &mut app,
                super::revocation_outcome(&in_flight, &failed(true)),
                now,
            );
            assert!(
                app.status
                    .contains(&format!("retrying in {}s", delay.as_secs())),
                "{}",
                app.status
            );
            clock.release_due(
                now + delay.saturating_sub(std::time::Duration::from_millis(1)),
                &mut queue,
            );
            assert!(queue.is_empty(), "released before its wait: {queue:?}");
            now += delay;
            clock.release_due(now, &mut queue);
            assert_eq!(queue, ["withdrawn"]);
            queue.clear();
        }
        clock.record(
            &mut app,
            super::revocation_outcome(&in_flight, &failed(true)),
            now,
        );
        assert!(app.status.contains("expires on its own"), "{}", app.status);
        clock.release_due(now + std::time::Duration::from_secs(3_600), &mut queue);
        assert!(queue.is_empty(), "retried past its bound: {queue:?}");

        // Not retryable: left to the TTL at once. Success: forgotten.
        clock.record(&mut app, Some(("refused".to_owned(), Some(false))), now);
        clock.record(&mut app, Some(("retry".to_owned(), Some(true))), now);
        clock.record(&mut app, Some(("ok".to_owned(), Some(true))), now);
        clock.record(&mut app, Some(("ok".to_owned(), None)), now);
        let mut left = clock.take_all();
        left.sort();
        assert_eq!(left, ["retry"]);
    }

    /// Leaving the cockpit sends the revocation it was waiting on and every
    /// one still queued behind it, rather than dropping them with the loop.
    #[tokio::test]
    async fn leaving_resends_the_inflight_revocation_and_drains_the_queue() {
        let revoked = Arc::new(Mutex::new(Vec::new()));
        let ops = RevokeRecordingOps {
            canned: CannedOps::default(),
            revoked: Arc::clone(&revoked),
        };
        let mut app = App::new(Vec::new());
        let withdraw = crate::Effect::RevokePlan {
            token: "withdrawn".to_owned(),
        };
        let token = super::approved_plan_token(&app, &withdraw);
        let busy: super::AnswerFuture<'_> = Box::pin(std::future::pending());
        let mut action = Some(super::attach_ticket(&mut app, &withdraw, busy, token));
        let mut sweep = None;
        let mut revoke_queue =
            std::collections::VecDeque::from(["queued-a".to_owned(), "queued-b".to_owned()]);

        super::leave(&mut app, &ops, &mut action, &mut sweep, &mut revoke_queue).await;

        assert!(action.is_none());
        assert!(revoke_queue.is_empty());
        assert_eq!(
            revoked.lock().unwrap().as_slice(),
            ["withdrawn", "queued-a", "queued-b"]
        );
    }

    /// A waiting retry that is also in flight or already queued is sent once
    /// on the way out, not once per place it waits.
    #[tokio::test]
    async fn leaving_sends_each_waiting_revocation_once() {
        let revoked = Arc::new(Mutex::new(Vec::new()));
        let ops = RevokeRecordingOps {
            canned: CannedOps::default(),
            revoked: Arc::clone(&revoked),
        };
        let mut app = App::new(Vec::new());
        let withdraw = crate::Effect::RevokePlan {
            token: "withdrawn".to_owned(),
        };
        let token = super::approved_plan_token(&app, &withdraw);
        let busy: super::AnswerFuture<'_> = Box::pin(std::future::pending());
        let mut action = Some(super::attach_ticket(&mut app, &withdraw, busy, token));
        let mut sweep = None;
        let mut revoke_queue =
            std::collections::VecDeque::from(["queued", "withdrawn", "queued"].map(str::to_owned));

        super::leave(&mut app, &ops, &mut action, &mut sweep, &mut revoke_queue).await;

        assert_eq!(revoked.lock().unwrap().as_slice(), ["withdrawn", "queued"]);
    }

    #[test]
    fn a_delayed_run_plan_preserves_context_after_form_edits() {
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        app.run_cwd = "/tmp/edited".to_owned();
        app.run_env = "OTHER".to_owned();
        absorb(
            &mut app,
            &mut fresh,
            &ops,
            super::Answer::Run {
                result: Ok(crate::ops::RunAnswer::NeedsConfirmation {
                    token: "held-token".to_owned(),
                    expires_at: 4_000_000_000,
                    summary: "held run".to_owned(),
                }),
                host_set: "h1,h2,h3".to_owned(),
                command: vec!["true".to_owned()],
                cwd: Some("/tmp/original".to_owned()),
                env: vec!["PATH".to_owned()],
                outcomes: Vec::new(),
            },
        );
        assert_eq!(
            app.on_key(crate::Key::Char('y')),
            crate::Effect::ConfirmRun {
                host_set: "h1,h2,h3".to_owned(),
                command: vec!["true".to_owned()],
                cwd: Some("/tmp/original".to_owned()),
                env: vec!["PATH".to_owned()],
                plan_token: "held-token".to_owned(),
            }
        );
    }

    /// A completed mutation remains visible even when the operator moved the
    /// result cursor while it was running. Its target is carried by the
    /// mutation itself; only a read snapshot needs the old selection.
    #[tokio::test]
    async fn a_completed_mutation_is_not_lost_after_cursor_move() {
        let ops = CannedOps {
            run: vec![crate::ops::RunRow {
                hosts: "edge".to_owned(),
                exit: Some(0),
                output: "ok".to_owned(),
            }],
            ..CannedOps::default()
        };
        let mut app = App::new(Vec::new());
        app.view = View::Run;
        let Some(mut in_flight) = super::start_fenced(
            &mut app,
            &ops,
            &crate::Effect::Run {
                host_set: "edge".to_owned(),
                command: vec!["true".to_owned()],
                cwd: None,
                env: Vec::new(),
            },
        ) else {
            panic!("run should yield a future")
        };
        app.result_cursor = 1;
        let answer = in_flight.future.as_mut().await;
        super::finish_request(
            &mut app,
            &mut Freshness::default(),
            &ops,
            &in_flight,
            answer,
        );
        assert_eq!(app.run_results.len(), 1);
        assert_eq!(
            app.status,
            "1 host(s): 1 ok, 0 failed, 0 unreachable — 1 distinct answer(s)"
        );
    }

    #[tokio::test]
    async fn a_plan_arriving_after_selection_change_returns_its_token_for_revocation() {
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        let in_flight = super::start_fenced(
            &mut app,
            &ops,
            &crate::Effect::Wake {
                host: "work-1".to_owned(),
            },
        )
        .expect("wake preview starts");
        app.view = View::Config;
        let answer = super::Answer::Wake {
            result: Ok(Gated::Plan(Plan {
                token: "stale-wake-plan".to_owned(),
                expires_at: u64::MAX,
                action: "wake".to_owned(),
                run_id: None,
                summary: "wake a host".to_owned(),
                hosts: vec!["work-1".to_owned()],
                next_step: "confirm".to_owned(),
                jobs: None,
                request: WakeRequest::new("work-1"),
            })),
        };

        let token = super::finish_request(
            &mut app,
            &mut Freshness::default(),
            &ops,
            &in_flight,
            answer,
        );
        assert_eq!(token.first().map(String::as_str), Some("stale-wake-plan"));
        assert!(app.confirmation.is_none());

        let revoke = crate::Effect::RevokePlan {
            token: token.into_iter().next().expect("orphan token"),
        };
        let future = super::start(&mut app, &ops, revoke).expect("revocation starts");
        assert!(matches!(future.await, super::Answer::RevokePlan { .. }));
    }

    /// An approved wake that fails before the server spends its approval
    /// returns that approval for revocation, through the real request path.
    #[tokio::test]
    async fn a_failed_approved_wake_returns_its_approval_for_revocation() {
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        let mut wake = WakeRequest::new("work-1");
        wake.plan_token = Some("wake-plan".to_owned());
        app.set_pending_plan(crate::app::PendingPlan::Wake(wake));
        let in_flight = super::start_fenced(
            &mut app,
            &ops,
            &crate::Effect::Wake {
                host: "work-1".to_owned(),
            },
        )
        .expect("approved wake starts");
        assert_eq!(in_flight.approved_plan_token.as_deref(), Some("wake-plan"));

        let tokens = super::finish_request(
            &mut app,
            &mut Freshness::default(),
            &ops,
            &in_flight,
            super::Answer::Wake {
                result: Err(OpsError::refused("relay unreachable")),
            },
        );
        assert_eq!(tokens, ["wake-plan"]);
    }

    #[test]
    fn native_host_detail_answer_uses_latest_fleet_memory_before_capabilities() {
        let mut sample = HostSample {
            host: "dgx-queue-01".to_owned(),
            ..HostSample::default()
        };
        sample.gpus = vec![GpuSample {
            index: 0,
            name: "NVIDIA A100".to_owned(),
            memory_total_mb: Some(8192),
            memory_used_mb: Some(4096),
            memory: None,
            utilization_pct: 0,
            utilization_unknown: false,
            temperature_c: 40,
            temperature_unknown: false,
            uuid: None,
        }];
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![sample]);
        absorb(
            &mut app,
            &mut Freshness::default(),
            &CannedOps::default(),
            Answer::HostDetail {
                host: "dgx-queue-01".to_owned(),
                result: Ok(vec![("jobs".to_owned(), "Supported".to_owned())]),
            },
        );
        let crate::app::Overlay::Detail { body, .. } = app.overlay else {
            panic!("host detail answer did not open a detail overlay");
        };
        assert_eq!(body[0], "latest Fleet sample");
        assert_eq!(body[1], "gpu0 memory  4/8GiB");
        assert!(body[2].starts_with("jobs"), "{body:?}");
    }

    #[test]
    fn failed_string_mutations_do_not_advance_the_generation() {
        let mut app = App::new(Vec::new());
        let revoke = app.begin_request(crate::RequestKind::Action, true);
        assert!(!super::mutation_completed(
            &revoke,
            &super::Answer::RevokePlan {
                result: Err("revoke refused".into()),
                plans: None,
            }
        ));
        assert!(app.finish_request(&revoke, false));

        let write = app.begin_request(crate::RequestKind::Action, true);
        assert!(!super::mutation_completed(
            &write,
            &super::Answer::WriteHost(Err("write refused".into()))
        ));
        assert!(app.finish_request(&write, false));
        assert_eq!(app.request_state.mutation_generation(), 0);
    }

    /// A yank and a confirmation are over when `start` returns.
    #[test]
    fn an_effect_with_no_wait_returns_no_future() {
        let ops = CannedOps::default();
        let mut app = App::new(Vec::new());
        assert!(super::start(&mut app, &ops, crate::Effect::None).is_none());
        let confirm = crate::Effect::Confirm {
            plan: "run x on 5 host(s)".to_owned(),
            then: Box::new(crate::Effect::None),
        };
        assert!(super::start(&mut app, &ops, confirm).is_none());
        assert!(matches!(app.overlay, crate::app::Overlay::Confirm { .. }));
    }

    /// A log chunk that arrives for a job no longer being looked at is dropped.
    ///
    /// The sweep is started against one job and the operator opens another
    /// before it lands. Splicing the old job's bytes onto the new one's pane
    /// renders a log that never existed.
    #[test]
    fn a_late_log_chunk_for_another_job_is_dropped() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        app.log_job = Some("sd-2".to_owned());
        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::Logs {
                job: "sd-1".to_owned(),
                result: Ok(LogChunk {
                    text: "from the other job\n".to_owned(),
                    next_offset: 19,
                    generation: 0,
                }),
            },
        );
        assert!(app.log_text.is_empty(), "{:?}", app.log_text);
        assert_eq!(app.log_offset, 0);
        let _ = View::Logs;
    }
}

/// On a private pseudo-terminal.
///
/// The test binary runs itself again in a new session (`setsid`) whose
/// standard streams are a fresh PTY's slave side, so crossterm switches that
/// PTY into raw mode; the terminal running the tests is never touched. The
/// child fails a setup step after raw mode is on, or panics after hiding the
/// cursor; the parent reads everything written to the PTY and its line
/// discipline afterwards.
#[cfg(all(test, feature = "native", target_os = "linux"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod terminal_lifecycle_tests {
    use super::{TerminalGuard, restore_terminal_on_panic};
    use rustix::termios::{LocalModes, isatty, tcgetattr};
    use std::io::Read as _;
    use std::os::fd::OwnedFd;
    use std::process::{Command, Stdio};

    const ENTER_SCREEN: &[u8] = b"\x1b[?1049h";
    const LEAVE_SCREEN: &[u8] = b"\x1b[?1049l";
    const HIDE_CURSOR: &[u8] = b"\x1b[?25l";
    const SHOW_CURSOR: &[u8] = b"\x1b[?25h";
    const RAW_ON: &str = "child: raw mode on";
    const PANIC: &str = "injected panic after hiding the cursor";

    /// The child's side. In the ordinary suite the switch is unset and this
    /// returns at once.
    #[test]
    fn pty_child() {
        let Ok(mode) = std::env::var("SPACEDECK_TUI_PTY_CHILD") else {
            return;
        };
        // crossterm falls back to `/dev/tty` when stdin is no terminal; the
        // child refuses to go on rather than reach for any terminal but the
        // PTY it was given.
        assert!(
            isatty(std::io::stdin()),
            "the child's stdin must be the PTY"
        );
        let raw_on = || {
            let modes = tcgetattr(std::io::stdin()).unwrap().local_modes;
            if !modes.contains(LocalModes::ICANON) && !modes.contains(LocalModes::ECHO) {
                println!("{RAW_ON}");
            }
        };
        restore_terminal_on_panic();
        match mode.as_str() {
            "setup-error" => {
                let entered = TerminalGuard::enter_with(|| {
                    raw_on();
                    crossterm::execute!(
                        std::io::stdout(),
                        crossterm::terminal::EnterAlternateScreen
                    )?;
                    Err(std::io::Error::other("injected setup failure"))
                });
                assert!(entered.is_err(), "the injected failure is returned");
            }
            "panic" | "panic-unguarded" => {
                let guard = TerminalGuard::enter().unwrap();
                raw_on();
                crossterm::execute!(std::io::stdout(), crossterm::cursor::Hide).unwrap();
                if mode == "panic-unguarded" {
                    // Nothing unwinds past the guard, as under `panic =
                    // "abort"` or in a thread that never reaches it: only the
                    // hook can restore the terminal.
                    std::mem::forget(guard);
                }
                panic!("{PANIC}");
            }
            other => panic!("unknown child mode {other:?}"),
        }
    }

    struct Outcome {
        code: Option<i32>,
        output: Vec<u8>,
        modes: LocalModes,
    }

    fn open_pty() -> (OwnedFd, OwnedFd) {
        use rustix::fs::{Mode, OFlags};
        use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
        let master =
            openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY | OpenptFlags::CLOEXEC).unwrap();
        grantpt(&master).unwrap();
        unlockpt(&master).unwrap();
        let name = ptsname(&master, Vec::new()).unwrap();
        let slave = rustix::fs::open(
            name.as_c_str(),
            OFlags::RDWR | OFlags::NOCTTY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .unwrap();
        (master, slave)
    }

    fn run_child(mode: &str) -> Outcome {
        let (master, slave) = open_pty();
        let cooked = tcgetattr(&slave).unwrap().local_modes;
        assert!(
            cooked.contains(LocalModes::ICANON | LocalModes::ECHO),
            "a fresh PTY starts cooked: {cooked:?}"
        );
        // Drained while the child runs: a PTY buffers only a few KiB, and a
        // child blocked on a full one would never exit.
        let mut master = std::fs::File::from(master);
        let reader = std::thread::spawn(move || {
            let mut output = Vec::new();
            // Ends in EIO once every slave descriptor is closed.
            let _ = master.read_to_end(&mut output);
            output
        });
        let mut child = Command::new("setsid")
            .arg("--wait")
            .arg(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "terminal_lifecycle_tests::pty_child",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("SPACEDECK_TUI_PTY_CHILD", mode)
            .env("RUST_BACKTRACE", "0")
            .stdin(Stdio::from(slave.try_clone().unwrap()))
            .stdout(Stdio::from(slave.try_clone().unwrap()))
            .stderr(Stdio::from(slave.try_clone().unwrap()))
            .spawn()
            .expect("setsid starts the child");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if std::time::Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("the {mode} child did not exit within 60 s");
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        };
        let modes = tcgetattr(&slave).unwrap().local_modes;
        drop(slave);
        Outcome {
            code: status.code(),
            output: reader.join().unwrap(),
            modes,
        }
    }

    fn find(haystack: &[u8], needle: &[u8], from: usize) -> Option<usize> {
        haystack
            .get(from..)?
            .windows(needle.len())
            .position(|window| window == needle)
            .map(|at| at + from)
    }

    /// Raw mode was on in the child and is off again, and the screen and
    /// cursor were given back after `after`, the last thing set up.
    fn assert_restored(mode: &str, outcome: &Outcome, after: &[u8]) -> usize {
        let text = String::from_utf8_lossy(&outcome.output);
        assert!(
            text.contains(RAW_ON),
            "{mode}: raw mode never came on: {text:?}"
        );
        assert!(
            outcome
                .modes
                .contains(LocalModes::ICANON | LocalModes::ECHO),
            "{mode}: the PTY was left in raw mode: {:?}",
            outcome.modes
        );
        let entered = find(&outcome.output, ENTER_SCREEN, 0)
            .unwrap_or_else(|| panic!("{mode}: never entered the alternate screen: {text:?}"));
        let set_up = find(&outcome.output, after, entered)
            .unwrap_or_else(|| panic!("{mode}: setup did not get that far: {text:?}"));
        let left = find(&outcome.output, LEAVE_SCREEN, set_up)
            .unwrap_or_else(|| panic!("{mode}: the alternate screen was not left: {text:?}"));
        let shown = find(&outcome.output, SHOW_CURSOR, set_up)
            .unwrap_or_else(|| panic!("{mode}: the cursor was not shown: {text:?}"));
        left.max(shown)
    }

    #[test]
    fn a_setup_failure_after_raw_mode_restores_the_terminal() {
        let outcome = run_child("setup-error");
        assert_eq!(
            outcome.code,
            Some(0),
            "{}",
            String::from_utf8_lossy(&outcome.output)
        );
        assert_restored("setup-error", &outcome, ENTER_SCREEN);
    }

    #[test]
    fn a_panic_after_hiding_the_cursor_restores_the_terminal_before_reporting() {
        for mode in ["panic", "panic-unguarded"] {
            let outcome = run_child(mode);
            let text = String::from_utf8_lossy(&outcome.output).into_owned();
            assert_eq!(outcome.code, Some(101), "{mode}: {text}");
            let restored = assert_restored(mode, &outcome, HIDE_CURSOR);
            let reported = find(&outcome.output, PANIC.as_bytes(), 0)
                .unwrap_or_else(|| panic!("{mode}: the panic was not reported: {text:?}"));
            assert!(
                restored < reported,
                "{mode}: the panic was reported before the terminal was restored: {text:?}"
            );
        }
    }
}
