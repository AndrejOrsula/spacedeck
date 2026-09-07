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
use futures::FutureExt as _;

#[cfg(feature = "native")]
use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
#[cfg(feature = "native")]
use crossterm::execute;
#[cfg(feature = "native")]
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};

pub use app::{App, Effect, ExecTarget, Key, Placement, View};
pub use ops::{FleetOps, JobRow, Listing, LogChunk, RunAnswer, RunRow, SyncRow};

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
    // One nonce per cockpit, so a retry after a dropped connection within this
    // session is the same submission and a new cockpit is a new one.
    app.session_nonce = format!(
        "{:x}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs())
    );

    // A panic anywhere below unwinds straight past the restore after the
    // loop, and leaves the shell in raw mode on the alternate screen with no
    // cursor: the operator's terminal is broken exactly when the cockpit has
    // just told them nothing. The hook restores the terminal first and then
    // reports the panic the way Rust would have, so the message is readable.
    let report = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let _ = disable_raw_mode();
        let _ = execute!(std::io::stdout(), LeaveAlternateScreen);
        report(info);
    }));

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
    Jobs(Result<Listing<JobRow>, ops::OpsError>),
    Sessions(Result<Listing<ops::SessionRow>, ops::OpsError>),
    Logs {
        job: String,
        result: Result<LogChunk, ops::OpsError>,
    },
    Peek {
        host: String,
        session: String,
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
    },
    Cancel {
        message: String,
        jobs: Option<Listing<JobRow>>,
    },
    Ping(String),
    FreeSlots(Result<std::collections::BTreeMap<String, u32>, ops::OpsError>),
    IdleGpus(Result<std::collections::BTreeMap<String, usize>, ops::OpsError>),
    Wake(String),
    Ledger(Result<Vec<ops::LedgerRow>, ops::OpsError>),
    Checks(Result<Vec<ops::CheckRow>, ops::OpsError>),
    HostDetail {
        host: String,
        result: Result<Vec<(String, String)>, ops::OpsError>,
    },
    JobDetail(Result<ops::JobDetail, ops::OpsError>),
    History(Result<Vec<ops::HistoryRow>, ops::OpsError>),
    Sync {
        profile: String,
        on: Option<String>,
        plan: bool,
        result: Result<Vec<String>, ops::OpsError>,
    },
    Submit(String),
    Resume(String),
    Plans(Result<Vec<ops::PlanRow>, ops::OpsError>),
    RevokePlan {
        message: String,
        plans: Option<Vec<ops::PlanRow>>,
    },
    ProposeHost {
        alias: String,
        result: Result<String, ops::OpsError>,
    },
    WriteHost(String),
}

#[cfg(feature = "native")]
type AnswerFuture<'a> = ops::OpsFuture<'a, Answer>;

#[cfg(feature = "native")]
/// Starts the periodic refresh for the view being looked at, if it has one.
///
/// Every view's sweep is started here rather than awaited in place. Awaiting
/// used to stop the loop dead — no redraw and no key read for the duration —
/// which on a fleet with a host switched off was the whole of `connect_timeout`
/// on the Jobs and Sessions views, and only the Fleet view had been given the
/// treatment. A cockpit that freezes for fifteen seconds because one machine
/// rebooted is a cockpit that looks broken exactly when it is needed.
fn start_sweep<'a>(app: &App, ops: &'a dyn FleetOps, repeek: bool) -> Option<AnswerFuture<'a>> {
    match app.view {
        View::Sessions if repeek => {
            let (host, session) = app.last_peek.clone()?;
            Some(Box::pin(async move {
                let result = ops.peek(&host, &session).await;
                Answer::Peek {
                    host,
                    session,
                    refresh: true,
                    result,
                }
            }))
        }
        View::Fleet => Some(Box::pin(async move {
            let fleet = ops.fleet().await;
            Answer::Fleet(fleet, ops.trends().await.unwrap_or_default())
        })),
        View::Jobs => {
            let all = app.jobs_all;
            Some(Box::pin(async move { Answer::Jobs(ops.jobs(all).await) }))
        }
        View::Logs if app.follow && app.log_job.is_some() => {
            let job = app.log_job.clone()?;
            let (offset, stderr) = (app.log_offset, app.log_stderr);
            Some(Box::pin(async move {
                let result = ops.logs(&job, offset, stderr).await;
                Answer::Logs { job, result }
            }))
        }
        View::Sessions => Some(Box::pin(
            async move { Answer::Sessions(ops.sessions().await) },
        )),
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
        Effect::RefreshJobs => Box::pin(async move { Answer::Jobs(ops.jobs(all).await) }),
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
            if !approved {
                if let Some(hosts) = ops.resolve(&host_set) {
                    if hosts.len() > app.autoconfirm_max_hosts {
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
                }
            }
            app.status = format!("running on {host_set}");
            // Line by line where the source can, so the view folds as the
            // answers grow (clush's `-bL`); the one-shot path otherwise.
            match ops.run_live(&host_set, &command, cwd.as_deref(), &env) {
                Ok(Some(events)) => {
                    app.begin_live_run(events);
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
                Answer::Run {
                    result,
                    host_set,
                    command,
                }
            })
        }
        Effect::ConfirmRun {
            host_set,
            command,
            plan_token,
        } => {
            app.status = format!("confirming on {host_set}");
            Box::pin(async move {
                let result = ops.confirm_run(&host_set, &command, &plan_token).await;
                Answer::Run {
                    result,
                    host_set,
                    command,
                }
            })
        }
        Effect::Cancel { job } => Box::pin(async move {
            let message = match ops.cancel(&job).await {
                Ok(message) => message,
                Err(error) => error.message,
            };
            let jobs = ops.jobs(all).await.ok();
            Answer::Cancel { message, jobs }
        }),
        Effect::Ping { host } => Box::pin(async move {
            Answer::Ping(match ops.ping(&host).await {
                Ok(message) => message,
                Err(error) => error.message,
            })
        }),
        Effect::FreeSlots => Box::pin(async move { Answer::FreeSlots(ops.free_slots().await) }),
        Effect::IdleGpus => Box::pin(async move { Answer::IdleGpus(ops.idle_gpus().await) }),
        Effect::Wake { host } => Box::pin(async move {
            Answer::Wake(match ops.wake(&host).await {
                Ok(message) => message,
                Err(error) => error.message,
            })
        }),
        Effect::Ledger => Box::pin(async move { Answer::Ledger(ops.ledger().await) }),
        Effect::Checks => Box::pin(async move { Answer::Checks(ops.checks().await) }),
        Effect::HostDetail { host } => Box::pin(async move {
            let result = ops.host_detail(&host).await;
            Answer::HostDetail { host, result }
        }),
        Effect::JobDetail { job } => {
            Box::pin(async move { Answer::JobDetail(ops.job_detail(&job).await) })
        }
        Effect::History => Box::pin(async move { Answer::History(ops.history().await) }),
        Effect::Peek { host, session } => Box::pin(async move {
            let result = ops.peek(&host, &session).await;
            Answer::Peek {
                host,
                session,
                refresh: false,
                result,
            }
        }),
        Effect::Sync { profile, on, plan } => Box::pin(async move {
            let result = ops.sync(&profile, on.as_deref(), plan).await;
            Answer::Sync {
                profile,
                on,
                plan,
                result,
            }
        }),
        Effect::Submit {
            manifest,
            token,
            on,
            plan,
        } => Box::pin(async move {
            Answer::Submit(
                match ops.submit(&manifest, &token, on.as_deref(), plan).await {
                    Ok(message) => message,
                    Err(error) => error.message,
                },
            )
        }),
        Effect::Resume { manifest } => Box::pin(async move {
            Answer::Resume(match ops.resume(&manifest).await {
                Ok(message) => message,
                Err(error) => error.message,
            })
        }),
        Effect::Plans => Box::pin(async move { Answer::Plans(ops.plans().await) }),
        Effect::RevokePlan { token } => Box::pin(async move {
            let message = match ops.revoke_plan(&token).await {
                Ok(message) => message,
                Err(error) => error.message,
            };
            let plans = ops.plans().await.ok();
            Answer::RevokePlan { message, plans }
        }),
        Effect::ProposeHost { alias } => Box::pin(async move {
            let result = ops.propose_host(&alias).await;
            Answer::ProposeHost { alias, result }
        }),
        Effect::WriteHost { alias } => Box::pin(async move {
            Answer::WriteHost(match ops.write_host(&alias).await {
                Ok(message) => message,
                Err(error) => error.message,
            })
        }),
    })
}

#[cfg(feature = "native")]
/// When each view last had a good answer, so a failure can say how old what
/// is on screen is.
///
/// A refresh that fails leaves the previous rows up, on purpose. Without a
/// timestamp those rows look current, and an operator reading a job as
/// `running` off a table that stopped updating ten minutes ago is being
/// misled by the cockpit's own restraint.
#[derive(Default)]
struct Freshness {
    good: std::collections::BTreeMap<View, Instant>,
}

#[cfg(feature = "native")]
impl Freshness {
    fn mark(&mut self, view: View) {
        self.good.insert(view, Instant::now());
    }

    /// The failure message, with the age of what is still on screen.
    fn stale(&self, view: View, error: String) -> String {
        match self.good.get(&view) {
            Some(at) => format!(
                "{error} — showing data from {}s ago",
                at.elapsed().as_secs()
            ),
            None => error,
        }
    }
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
        Answer::Fleet(Err(error), _) => app.fail(fresh.stale(View::Fleet, error.message)),
        Answer::Jobs(Ok(listing)) => {
            fresh.mark(View::Jobs);
            app.status = crate::app::jobs_summary(&listing);
            app.absorb_jobs(listing.rows);
        }
        Answer::Jobs(Err(error)) => app.fail(fresh.stale(View::Jobs, error.message)),
        Answer::Sessions(Ok(listing)) => {
            fresh.mark(View::Sessions);
            app.status = crate::app::sessions_summary(&listing);
            app.absorb_sessions(listing.rows);
        }
        Answer::Sessions(Err(error)) => app.fail(fresh.stale(View::Sessions, error.message)),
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
            refresh,
            result,
        } => {
            if refresh && app.last_peek.as_ref() != Some(&(host.clone(), session.clone())) {
                return;
            }
            match result {
                Ok(text) => {
                    app.show_detail(
                        format!("{host}/{session}"),
                        text.lines().map(ToOwned::to_owned).collect(),
                    );
                    app.last_peek = Some((host, session));
                }
                Err(error) => app.fail(error),
            }
        }
        Answer::Run {
            result: Ok(crate::ops::RunAnswer::Rows(results)),
            ..
        } => {
            app.status = format!("{} distinct answer(s)", results.len());
            app.run_results = results;
            app.diff_marks.clear();
            app.result_cursor = 0;
        }
        // The remote face's gate held it. The summary is what the rail exists
        // for, so it is read here and confirmed here — the reply used to be a
        // refusal telling a phone to go and find a shell.
        Answer::Run {
            result: Ok(crate::ops::RunAnswer::NeedsConfirmation { token, summary }),
            host_set,
            command,
        } => {
            app.overlay = crate::app::Overlay::Confirm {
                plan: format!("{summary}\n\nplan token {token}"),
                then: Box::new(crate::app::Effect::ConfirmRun {
                    host_set,
                    command,
                    plan_token: token,
                }),
            };
        }
        Answer::Cancel { message, jobs } => {
            app.status = message;
            if let Some(listing) = jobs {
                app.absorb_jobs(listing.rows);
            }
        }
        Answer::Ping(message) | Answer::Resume(message) | Answer::Wake(message) => {
            app.status = message;
        }
        Answer::Submit(message) => {
            app.status = message;
            app.overlay = crate::app::Overlay::None;
        }
        Answer::WriteHost(message) => {
            app.status = message;
            app.candidates = ops.candidate_hosts();
            app.config_hosts = ops.config_hosts();
        }
        Answer::IdleGpus(Ok(idle)) => {
            let cards: usize = idle.values().sum();
            app.status = if idle.is_empty() {
                "no card was idle for the whole window".to_owned()
            } else {
                format!("{cards} idle card(s) on {} host(s)", idle.len())
            };
            app.idle_gpus = idle;
        }
        Answer::Ledger(Ok(rows)) => {
            app.status = format!("{} manifest(s) in the ledger", rows.len());
            app.ledger = rows;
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
            let free: u32 = slots.values().sum();
            app.free_slots = slots;
            app.status = format!("{free} slot(s) free across the fleet");
        }
        Answer::HostDetail { host, result } => match result {
            Ok(facts) => {
                let body = facts
                    .into_iter()
                    .map(|(label, value)| format!("{label:<16} {value}"))
                    .collect();
                app.show_detail(host, body);
            }
            Err(error) => app.fail(error),
        },
        Answer::JobDetail(Ok(detail)) => app.show_job_detail(&detail),
        Answer::History(Ok(rows)) => {
            app.status = format!("{} record(s) of history", rows.len());
            app.history = rows;
            app.manifests = ops.manifests();
        }
        Answer::Sync {
            profile,
            on,
            plan,
            result,
        } => match result {
            Ok(lines) if plan => {
                // Plan is not optional here: a push profile with a typo in
                // `exclude` is how a `.git/` lands on five hosts, and the dry
                // run is the only thing between the two.
                app.overlay = crate::app::Overlay::Confirm {
                    plan: format!("sync {profile}\n\n{}", lines.join("\n")),
                    then: Box::new(Effect::Sync {
                        profile,
                        on,
                        plan: false,
                    }),
                };
            }
            Ok(lines) => app.status = lines.first().cloned().unwrap_or(profile),
            Err(error) => app.fail(error),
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
        Answer::RevokePlan { message, plans } => {
            app.status = message;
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
        | Answer::JobDetail(Err(error))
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
    let mut sweep: Option<AnswerFuture<'_>> = Some(Box::pin(async move {
        let fleet = ops.fleet().await;
        Answer::Fleet(fleet, ops.trends().await.unwrap_or_default())
    }));
    let mut action: Option<AnswerFuture<'_>> = None;
    let mut fresh = Freshness::default();
    let mut last_refresh = Instant::now();
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;

    loop {
        app.drain_live();
        app.busy = sweep.is_some() || action.is_some() || app.live.is_some();
        // Per frame rather than once: the cockpit stays open for hours, and a
        // clock read at start-up would have the job table ageing backwards
        // relative to the wall.
        app.now_ms = wall_clock_ms();
        terminal.draw(|frame| view::draw(frame, app))?;

        // Whatever is in flight is polled between frames instead of being
        // awaited. Awaiting used to stop the loop dead: no redraw and no key
        // read for the duration, so the `busy` marker the view already knew
        // how to draw could never appear on screen, and a keypress during a
        // refresh was noticed a second later.
        if sweep.is_some() || action.is_some() {
            tokio::select! {
                biased;
                answer = poll_slot(&mut action) => {
                    absorb(app, &mut fresh, ops, answer);
                    action = None;
                }
                answer = poll_slot(&mut sweep) => {
                    absorb(app, &mut fresh, ops, answer);
                    sweep = None;
                }
                () = tokio::time::sleep(std::time::Duration::from_millis(30)) => {}
            }
        }

        // Poll briefly while something is running so the frame rate stays
        // high enough for the marker to read as motion; the long poll is what
        // keeps an idle cockpit from spinning the CPU.
        let poll_for = if sweep.is_some() || action.is_some() {
            10
        } else {
            200
        };
        if event::poll(std::time::Duration::from_millis(poll_for))? {
            if let Event::Key(key) = event::read()? {
                if key.kind != KeyEventKind::Release {
                    let control = key.modifiers.contains(KeyModifiers::CONTROL);
                    if control && key.code == KeyCode::Char('c') {
                        // In raw mode Ctrl-C is a keystroke, not a signal, and
                        // before this it was a keystroke nobody read: a `run`
                        // against a command that hung had no way out but a
                        // `kill` from another terminal. Dropping the future
                        // closes the SSH channel; whether the remote side
                        // noticed is not knowable from here, and the status
                        // line says so.
                        if action.take().is_some() {
                            app.fail(
                                "abandoned on ctrl-c: whatever was started may still be \
                                 running, and the audit log has no entry for it",
                            );
                        }
                    } else if control && key.code == KeyCode::Char('t') {
                        // Ctrl-T switches field in the run view; it is the one
                        // binding that cannot be a printable character, because
                        // the run view swallows those on purpose.
                        app.toggle_run_field();
                    } else if let Some(mapped) = map_key(key.code) {
                        let before = app.view;
                        let effect = app.on_key(mapped);
                        if app.quit {
                            return Ok(());
                        }
                        note_usage(ops, before, app.view, &effect);
                        // The one effect the event loop performs itself: it
                        // needs the terminal, which `start` does not hold.
                        if let Effect::Exec { what, how } = &effect {
                            hand_over(terminal, app, ops, what, *how)?;
                        } else if action.is_some() && !matches!(effect, Effect::None) {
                            // One action at a time. A second fan-out stacked
                            // behind a slow one would land on a screen the
                            // operator is no longer looking at, and two
                            // answers racing for the same status line is how
                            // one of them is never seen.
                            app.fail("still waiting on the last action; ctrl-c abandons it");
                        } else {
                            action = start(app, ops, effect);
                        }
                    }
                }
            }
        }

        // `kill <pid>` from another terminal is how an operator gets out of a
        // cockpit that is stuck, and the default disposition exits without
        // unwinding — past the restore, leaving raw mode behind. Treated as
        // a quit, so the restore runs.
        if terminate.recv().now_or_never().is_some() {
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
            && app.follow
            && matches!(app.overlay, crate::app::Overlay::Detail { .. })
            && app.last_peek.is_some();
        let idle =
            app.input.is_none() && (matches!(app.overlay, crate::app::Overlay::None) || repeek);
        if last_refresh.elapsed() >= ops.refresh_interval() && sweep.is_none() && idle {
            last_refresh = Instant::now();
            sweep = start_sweep(app, ops, repeek);
        }
    }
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
async fn poll_slot(slot: &mut Option<AnswerFuture<'_>>) -> Answer {
    match slot {
        Some(future) => future.await,
        None => std::future::pending().await,
    }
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
fn hand_over(
    terminal: &mut ratatui::Terminal<ratatui::backend::CrosstermBackend<std::io::Stdout>>,
    app: &mut App,
    ops: &dyn FleetOps,
    what: &ExecTarget,
    how: Placement,
) -> Result<(), Box<dyn std::error::Error>> {
    let (inner, label) = match resolve_exec(app, ops, what) {
        Ok(pair) => pair,
        Err(message) => {
            app.status = message;
            return Ok(());
        }
    };
    let argv = placed_argv(&inner, how, &label);

    // A zellij pane runs beside the cockpit, so the terminal never changes
    // hands and there is nothing to restore.
    if !matches!(how, Placement::Suspend) {
        app.status = match std::process::Command::new(&argv[0])
            .args(&argv[1..])
            .status()
        {
            Ok(status) if status.success() => format!("{label}: opened"),
            Ok(status) => format!("{label}: zellij exited {status}"),
            Err(error) => format!("{label}: could not ask zellij for a pane: {error}"),
        };
        return Ok(());
    }

    disable_raw_mode()?;
    execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    terminal.show_cursor()?;

    println!("spacedeck: {label}  (exit to return to the cockpit)");
    let outcome = std::process::Command::new(&argv[0])
        .args(&argv[1..])
        .status();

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
fn resolve_exec(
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
        ExecTarget::Attach { host, session } => {
            let argv = ops
                .attach_argv(host, session)
                .ok_or_else(|| format!("cannot attach to {host}/{session} from this backend"))?;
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
            let path = dir.join(format!("{job}.log"));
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
    use super::{placed_argv, Placement};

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
    use super::{absorb, Answer, Freshness};
    use crate::app::App;
    use crate::ops::{CannedOps, JobRow, Listing, LogChunk};
    use crate::View;

    fn job(id: &str) -> JobRow {
        JobRow {
            id: id.to_owned(),
            host: "edge".to_owned(),
            tag: None,
            manifest: None,
            status: spacedeck::job::JobStatus::Running,
        }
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
            Answer::Jobs(Ok(Listing::complete(vec![job("sd-1")]))),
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

    /// Hosts that could not be asked are said, not swallowed.
    #[test]
    fn an_unreachable_host_is_announced_next_to_the_count() {
        let mut app = App::new(Vec::new());
        let mut fresh = Freshness::default();
        absorb(
            &mut app,
            &mut fresh,
            &CannedOps::default(),
            Answer::Jobs(Ok(Listing {
                rows: vec![job("sd-1")],
                unreachable: 2,
            })),
        );
        assert_eq!(
            app.status,
            "1 job(s), 1 active — 2 host(s) unreachable, not counted"
        );
        assert!(!app.alarm);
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
        assert_eq!(app.status, "1 distinct answer(s)");
        assert_eq!(app.view, View::Jobs, "moving view meanwhile is allowed");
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
