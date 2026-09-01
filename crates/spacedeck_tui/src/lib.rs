//! The terminal cockpit.
//!
//! Five views over one fleet: hosts, jobs, one job's log, an interactive
//! fan-out, and the sync profiles. The crate is split three ways on purpose —
//! [`ops`] is where data comes from, [`app`] is what the cockpit knows, and
//! [`view`] is what it draws — so that the parts a person judges the product by
//! can be tested without a terminal or a fleet.
//!
//! That split is also what the web cockpit needs: under
//! `wasm32-unknown-unknown` the core is types only and the data source becomes
//! an HTTP API, so `ops` gains a second implementation and `app` and `view` are
//! reused untouched. One UI codebase, two targets; view-layer divergence would
//! be a bug rather than a feature.

pub mod app;
pub mod ops;
#[cfg(feature = "http")]
pub mod remote;
pub mod view;

#[cfg(feature = "native")]
use std::time::Instant;

#[cfg(feature = "native")]
use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
#[cfg(feature = "native")]
use crossterm::execute;
#[cfg(feature = "native")]
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};

pub use app::{App, Effect, Key, View};
pub use ops::{FleetOps, JobRow, LogChunk, RunRow, SyncRow};

#[cfg(feature = "native")]
pub use ops::NativeOps;

#[cfg(feature = "http")]
pub use remote::HttpOps;

/// How often the cockpit re-reads the fleet while it is showing.
///
/// The sampler's own TTL is what actually bounds the cost — several viewers
/// share one probe stream, so a fast redraw does not become fan-out
/// amplification against the targets.
pub const REFRESH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);

/// Runs the cockpit until the operator leaves.
///
/// # Errors
///
/// Terminal setup or teardown failures. Everything else — an unreachable host,
/// a job that vanished — becomes a status line rather than an exit: a cockpit
/// that quits because one machine rebooted is not a cockpit.
#[cfg(feature = "native")]
pub async fn run(ops: Box<dyn FleetOps>) -> Result<(), Box<dyn std::error::Error>> {
    let mut app = App::new(ops.sync_profiles());

    enable_raw_mode()?;
    let mut out = std::io::stdout();
    execute!(out, EnterAlternateScreen)?;
    let backend = ratatui::backend::CrosstermBackend::new(out);
    let mut terminal = ratatui::Terminal::new(backend)?;

    // Restoring the terminal must happen whatever ends the loop: leaving a
    // shell in raw mode with no cursor is a rude thing to do to somebody whose
    // fleet just broke.
    let result = event_loop(&mut terminal, &mut app, ops.as_ref()).await;

    disable_raw_mode()?;
    execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    terminal.show_cursor()?;
    result
}

#[cfg(feature = "native")]
/// The loop proper, so the restore above runs on every path out of it.
async fn event_loop(
    terminal: &mut ratatui::Terminal<ratatui::backend::CrosstermBackend<std::io::Stdout>>,
    app: &mut App,
    ops: &dyn FleetOps,
) -> Result<(), Box<dyn std::error::Error>> {
    // The first fleet sweep is started rather than awaited, so the cockpit
    // draws its frame immediately instead of showing nothing until the slowest
    // host answers — which on a fleet with a machine switched off is the whole
    // of `connect_timeout`.
    let mut inflight = Some(ops.fleet());
    app.busy = true;
    let mut last_refresh = Instant::now();

    loop {
        terminal.draw(|frame| view::draw(frame, app))?;

        // A sweep in flight is polled between frames instead of being awaited,
        // which is the difference between a cockpit that is thinking and one
        // that is frozen. Awaiting it here used to stop the loop dead: no
        // redraw and no key read for the duration, so the `busy` marker the
        // view already knew how to draw could never appear on screen, and a
        // keypress during a refresh was noticed a second later. Only the
        // periodic fleet sweep is treated this way — an effect the operator
        // asked for by pressing a key is one they are waiting on deliberately.
        if let Some(fleet) = inflight.as_mut() {
            tokio::select! {
                biased;
                result = fleet => {
                    absorb_fleet(app, result);
                    inflight = None;
                    app.busy = false;
                }
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
            }
        }

        // Poll briefly while a sweep is running so the frame rate stays high
        // enough for the marker to read as motion; the long poll is what keeps
        // an idle cockpit from spinning the CPU.
        let poll_for = if inflight.is_some() { 10 } else { 200 };
        if event::poll(std::time::Duration::from_millis(poll_for))? {
            if let Event::Key(key) = event::read()? {
                if key.kind != KeyEventKind::Release {
                    // Ctrl-T switches field in the run view; it is the one
                    // binding that cannot be a printable character, because
                    // the run view swallows those on purpose.
                    if key.modifiers.contains(KeyModifiers::CONTROL)
                        && key.code == KeyCode::Char('t')
                    {
                        app.toggle_run_field();
                    } else if let Some(mapped) = map_key(key.code) {
                        let effect = app.on_key(mapped);
                        if app.quit {
                            return Ok(());
                        }
                        perform(app, ops, effect).await;
                    }
                }
            }
        }

        if last_refresh.elapsed() >= REFRESH_INTERVAL && inflight.is_none() {
            last_refresh = Instant::now();
            match app.view {
                // The fleet sweep is the slow one and the one that runs
                // whether or not anybody asked, so it is the one that must not
                // block the loop.
                View::Fleet => {
                    inflight = Some(ops.fleet());
                    app.busy = true;
                }
                View::Jobs => perform(app, ops, Effect::RefreshJobs).await,
                View::Logs if app.follow && app.log_job.is_some() => {
                    perform(app, ops, Effect::FetchLogs).await;
                }
                _ => {}
            }
        }
    }
}

#[cfg(feature = "native")]
/// Maps a crossterm key onto the cockpit's own small vocabulary.
fn map_key(code: KeyCode) -> Option<Key> {
    Some(match code {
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
        Err(error) => app.status = error,
    }
}

/// Carries out one effect and folds the answer into the state.
///
/// Every failure becomes a status line. The cockpit's job is to keep
/// showing what it can, and an error dialog over a fleet view is a worse
/// answer than a fleet view with one red row.
#[cfg(feature = "native")]
async fn perform(app: &mut App, ops: &dyn FleetOps, effect: Effect) {
    match effect {
        Effect::None | Effect::Quit => {}
        Effect::RefreshFleet => {
            app.busy = true;
            let result = ops.fleet().await;
            absorb_fleet(app, result);
            app.busy = false;
        }
        Effect::RefreshJobs => {
            app.busy = true;
            match ops.jobs().await {
                Ok(jobs) => {
                    let active = jobs.iter().filter(|j| !j.status.is_terminal()).count();
                    let total = jobs.len();
                    app.absorb_jobs(jobs);
                    app.status = format!("{total} job(s), {active} active");
                }
                Err(error) => app.status = error,
            }
            app.busy = false;
        }
        Effect::FetchLogs => {
            let Some(job) = app.log_job.clone() else {
                return;
            };
            match ops.logs(&job, app.log_offset).await {
                Ok(chunk) => app.absorb_logs(&chunk),
                Err(error) => app.status = error,
            }
        }
        Effect::Run { host_set, command } => {
            app.busy = true;
            app.status = format!("running on {host_set}");
            match ops.run(&host_set, &command).await {
                Ok(results) => {
                    app.status = format!("{} distinct answer(s)", results.len());
                    app.run_results = results;
                }
                Err(error) => app.status = error,
            }
            app.busy = false;
        }
        Effect::Cancel { job } => {
            app.busy = true;
            app.status = match ops.cancel(&job).await {
                Ok(message) | Err(message) => message,
            };
            app.busy = false;
            if let Ok(jobs) = ops.jobs().await {
                app.absorb_jobs(jobs);
            }
        }
    }
}
