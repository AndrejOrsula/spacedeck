//! Rendering: [`App`] in, widgets out.
//!
//! Every function here is a pure read of the state, so a test can render into a
//! `TestBackend` buffer and assert on what an operator would actually see. That
//! matters more for a cockpit than for most code: the whole product is what is
//! on the screen, and "it compiles" says nothing about whether a host that is
//! down looks any different from one that is idle.

use std::fmt::Write as _;

use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph, Row, Table, Tabs, Wrap};
use ratatui::Frame;

use crate::app::{App, InputKind, Overlay, RunField, View};
use spacedeck::inventory::Theme;

/// The palette, as roles rather than colours.
///
/// One place decides what "good", "bad" and "quiet" look like, so `mono` is a
/// single answer rather than fifteen `if` statements — and so the rule that
/// colour is never the only carrier of state stays checkable: every role here
/// accompanies a word on screen, it does not replace one.
struct Palette {
    good: Color,
    bad: Color,
    quiet: Color,
    accent: Color,
    warn: Color,
}

impl Palette {
    fn of(app: &App) -> Self {
        match app.theme {
            // Nothing at all. `Color::Reset` is the terminal's own foreground,
            // which is the only choice that is right on e-ink, on a light
            // terminal and through a phone's ssh client alike.
            Theme::Mono => Self {
                good: Color::Reset,
                bad: Color::Reset,
                quiet: Color::Reset,
                accent: Color::Reset,
                warn: Color::Reset,
            },
            // Darker variants, because the bright ones are unreadable on a
            // light background — which is the whole reason this theme exists.
            Theme::Light => Self {
                good: Color::Green,
                bad: Color::Red,
                quiet: Color::Gray,
                accent: Color::Blue,
                warn: Color::Magenta,
            },
            Theme::Dark => Self {
                good: Color::Green,
                bad: Color::Red,
                quiet: Color::DarkGray,
                accent: Color::Cyan,
                warn: Color::Yellow,
            },
        }
    }
}

/// Draws the whole cockpit.
pub fn draw(frame: &mut Frame, app: &App) {
    let areas = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Min(1),
            Constraint::Length(1),
        ])
        .split(frame.area());

    draw_tabs(frame, areas[0], app);
    match app.view {
        View::Fleet => draw_fleet(frame, areas[1], app),
        View::Jobs => draw_jobs(frame, areas[1], app),
        View::Logs => draw_logs(frame, areas[1], app),
        View::Run => draw_run(frame, areas[1], app),
        View::Sync => draw_sync(frame, areas[1], app),
        View::Sessions => draw_sessions(frame, areas[1], app),
        View::Config => draw_config(frame, areas[1], app),
    }
    draw_status(frame, areas[2], app);
    // Overlays last, so they are over everything and nothing draws over them.
    match &app.overlay {
        Overlay::None => {}
        Overlay::Help => draw_help(frame, areas[1], app),
        Overlay::Confirm { plan, .. } => draw_confirm(frame, areas[1], app, plan),
        Overlay::Detail { title, body } => draw_detail(frame, areas[1], title, body),
        Overlay::Submit => draw_submit(frame, areas[1], app),
    }
}

/// A centred box of a given size, clamped to the area it covers.
fn modal_sized(area: Rect, width: u16, height: u16) -> Rect {
    let width = width.min(area.width);
    let height = height.min(area.height);
    Rect {
        x: area.x + (area.width - width) / 2,
        y: area.y + (area.height - height) / 2,
        width,
        height,
    }
}

/// A centred box, sized as a fraction of the area it covers.
fn modal(area: Rect, percent_x: u16, percent_y: u16) -> Rect {
    let vertical = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Percentage((100 - percent_y) / 2),
            Constraint::Percentage(percent_y),
            Constraint::Percentage((100 - percent_y) / 2),
        ])
        .split(area);
    Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage((100 - percent_x) / 2),
            Constraint::Percentage(percent_x),
            Constraint::Percentage((100 - percent_x) / 2),
        ])
        .split(vertical[1])[1]
}

/// Every binding for the current view.
///
/// Rendered from `App::bindings`, which is also what the test asserts against —
/// so the overlay cannot fall behind the keys the state machine accepts.
fn draw_help(frame: &mut Frame, area: Rect, app: &App) {
    let bindings = app.bindings();
    // Sized to its content rather than to a fraction of the screen: a help
    // overlay that silently drops the last four bindings is worse than no help
    // overlay, because it looks complete. Clamped to the area, so a short
    // terminal shows what fits and the rest is still in the CLI reference.
    let rows_needed = u16::try_from(bindings.len())
        .unwrap_or(u16::MAX)
        .saturating_add(2);
    let area = modal_sized(area, 62, rows_needed);
    let rows: Vec<Row> = app
        .bindings()
        .into_iter()
        .map(|(key, what)| Row::new(vec![key.to_owned(), what.to_owned()]))
        .collect();
    let table = Table::new(rows, [Constraint::Length(14), Constraint::Min(10)]).block(
        Block::default()
            .borders(Borders::ALL)
            .title(format!("{} — any key closes", app.view.title())),
    );
    frame.render_widget(ratatui::widgets::Clear, area);
    frame.render_widget(table, area);
}

/// A plan, and the one key that approves it.
fn draw_confirm(frame: &mut Frame, area: Rect, app: &App, plan: &str) {
    let palette = Palette::of(app);
    let area = modal(area, 70, 40);
    let paragraph = Paragraph::new(plan.to_owned())
        .wrap(Wrap { trim: false })
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(palette.warn))
                .title("confirm — y to go ahead, anything else cancels"),
        );
    frame.render_widget(ratatui::widgets::Clear, area);
    frame.render_widget(paragraph, area);
}

fn draw_detail(frame: &mut Frame, area: Rect, title: &str, body: &[String]) {
    let area = modal(area, 70, 60);
    let paragraph = Paragraph::new(body.join("\n"))
        .wrap(Wrap { trim: false })
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(format!("{title} — any key closes")),
        );
    frame.render_widget(ratatui::widgets::Clear, area);
    frame.render_widget(paragraph, area);
}

fn draw_submit(frame: &mut Frame, area: Rect, app: &App) {
    let area = modal(area, 70, 60);
    frame.render_widget(ratatui::widgets::Clear, area);
    let inner = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(3), Constraint::Length(3)])
        .split(area);

    if app.manifests.is_empty() {
        frame.render_widget(
            placeholder("no manifests found; set [tui] manifest_dirs, or use : submit <file>"),
            inner[0],
        );
    } else {
        let rows: Vec<Row> = app
            .manifests
            .iter()
            .enumerate()
            .map(|(index, path)| {
                let row = Row::new(vec![path.clone()]);
                if index == app.manifest_cursor {
                    row.style(Style::default().add_modifier(Modifier::REVERSED))
                } else {
                    row
                }
            })
            .collect();
        frame.render_widget(
            Table::new(rows, [Constraint::Min(10)]).block(
                Block::default()
                    .borders(Borders::ALL)
                    .title("submit — p: plan, enter: queue, e: edit, t: token, esc: close"),
            ),
            inner[0],
        );
    }
    frame.render_widget(
        Paragraph::new(app.submit_token.clone()).block(
            Block::default()
                .borders(Borders::ALL)
                .title("idempotency token — t to edit"),
        ),
        inner[1],
    );
}

fn draw_tabs(frame: &mut Frame, area: Rect, app: &App) {
    let palette = Palette::of(app);
    let titles: Vec<Line> = View::ALL
        .iter()
        .enumerate()
        .map(|(index, view)| {
            Line::from(vec![
                Span::styled(
                    format!("{} ", index + 1),
                    Style::default().fg(palette.quiet),
                ),
                Span::raw(view.title()),
            ])
        })
        .collect();
    let selected = View::ALL.iter().position(|v| *v == app.view).unwrap_or(0);
    let tabs = Tabs::new(titles)
        .select(selected)
        .block(Block::default().borders(Borders::ALL).title("spacedeck"))
        .highlight_style(Style::default().add_modifier(Modifier::BOLD));
    frame.render_widget(tabs, area);
}

fn draw_fleet(frame: &mut Frame, area: Rect, app: &App) {
    let palette = Palette::of(app);
    let visible = app.visible_hosts();
    if visible.is_empty() {
        let message = if app.hosts.is_empty() {
            "no hosts sampled yet"
        } else if app.gpus_only {
            "no host in this fleet has a GPU — g shows every host again"
        } else {
            "nothing matches this filter — esc clears it"
        };
        frame.render_widget(placeholder(message), area);
        return;
    }
    let rows: Vec<Row> = visible
        .iter()
        .enumerate()
        .map(|(index, sample)| {
            // Unreachable has to *look* different, not merely read differently:
            // a grid where a dead host and an idle one are the same shade of
            // grey is a grid that hides the thing it exists to show.
            let (state, style) = if sample.reachable {
                ("up", Style::default().fg(palette.good))
            } else {
                ("unreachable", Style::default().fg(palette.bad))
            };
            let mut cells = vec![
                sample.host.clone(),
                state.to_owned(),
                sample
                    .load
                    .map_or_else(|| "-".to_owned(), |l| format!("{:.2}", l[0])),
                memory(sample),
                gpus(sample),
                // The ring's last points as a row of bars, a space where the
                // host was down: a gap, not a zero it never reported. A host
                // whose cards the ring saw idle for the whole window is marked
                // beside it — one character's width to answer "is there
                // anything free here", on `gpus --idle`'s rule.
                {
                    let trend = app
                        .trends
                        .get(&sample.host)
                        .map(|series| spacedeck::ring::sparkline(series))
                        .unwrap_or_default();
                    match app.idle_gpus.get(&sample.host) {
                        Some(idle) => format!("{trend} idle:{idle}"),
                        None => trend,
                    }
                },
            ];
            if app.show_free {
                // Slots are a lease fact rather than a telemetry one, so this
                // column is its own read and is blank until it has answered.
                cells.push(
                    app.free_slots
                        .get(&sample.host)
                        .map_or_else(|| "-".to_owned(), u32::to_string),
                );
            }
            let row = Row::new(cells).style(style);
            if index == app.host_cursor {
                row.style(style.add_modifier(Modifier::REVERSED))
            } else {
                row
            }
        })
        .collect();

    let mut widths = vec![
        Constraint::Length(16),
        Constraint::Length(12),
        Constraint::Length(7),
        Constraint::Length(14),
        Constraint::Min(10),
        // The trend, plus room for the idle mark beside it.
        Constraint::Length(u16::try_from(spacedeck::ring::TREND_POINTS).unwrap_or(12) + 8),
    ];
    let mut header_cells = vec!["host", "state", "load", "memory", "gpu", "trend"];
    if app.show_free {
        widths.push(Constraint::Length(6));
        header_cells.push("free");
    }
    let table = Table::new(rows, widths)
        .header(Row::new(header_cells).style(header()))
        .block(Block::default().borders(Borders::ALL).title(title_for(
            "Fleet",
            app,
            "enter: detail  s: ssh  W: wake  i: idle  ?: keys",
        )));
    frame.render_widget(table, area);
}

/// A view's title, with the filter and any toggles that are on.
///
/// A filtered table that does not say it is filtered is a table showing fewer
/// rows than the fleet has, for a reason nobody can see.
fn title_for(name: &str, app: &App, hint: &str) -> String {
    let mut title = name.to_owned();
    if !app.filter.is_empty() {
        let _ = write!(title, " /{}", app.filter);
    }
    format!("{title} — {hint}")
}

fn memory(sample: &spacedeck::telemetry::HostSample) -> String {
    // Used, not available: an operator asks "how much is in use", and the probe
    // answers "how much is free", so the subtraction belongs here rather than in
    // the reader's head.
    match (sample.mem_total_kb, sample.mem_available_kb) {
        (Some(total), Some(available)) if total > 0 => format!(
            "{}/{} GiB",
            total.saturating_sub(available) / 1024 / 1024,
            total / 1024 / 1024
        ),
        _ => "-".to_owned(),
    }
}

fn gpus(sample: &spacedeck::telemetry::HostSample) -> String {
    if sample.gpus.is_empty() {
        // A GPU-less host is a first-class member of a fleet, not an error.
        return "-".to_owned();
    }
    sample
        .gpus
        .iter()
        .map(|gpu| format!("{}%", gpu.utilization_pct))
        .collect::<Vec<_>>()
        .join(" ")
}

fn draw_jobs(frame: &mut Frame, area: Rect, app: &App) {
    // The ledger, when `L` has asked for it: what the fleet's work has cost,
    // beside what it is doing. Split rather than modal, because the question
    // it answers — "who is using this fleet" — is one you read while watching
    // the table above it.
    let area = if app.ledger.is_empty() {
        area
    } else {
        let split = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Min(5), Constraint::Length(8)])
            .split(area);
        draw_ledger(frame, split[1], app);
        split[0]
    };
    let palette = Palette::of(app);
    let visible = app.visible_jobs();
    if visible.is_empty() {
        // A job that has finished has left the active index, so somebody who
        // just watched a drain succeed is told "no jobs" about the very thing
        // they ran. The empty answer has to say what it did not look at.
        let message = if !app.filter.is_empty() {
            "nothing matches this filter — esc clears it"
        } else if app.jobs_all {
            "no jobs"
        } else {
            "no active jobs — a includes the finished ones"
        };
        frame.render_widget(placeholder(message), area);
        return;
    }
    let mut rows: Vec<Row> = Vec::new();
    let mut last_manifest: Option<&str> = None;
    for (index, job) in visible.iter().enumerate() {
        if app.group_by_manifest {
            let manifest = job.manifest.as_deref().unwrap_or("(no manifest)");
            if last_manifest != Some(manifest) {
                rows.push(
                    Row::new(vec![format!("── {manifest}")])
                        .style(Style::default().add_modifier(Modifier::BOLD)),
                );
                last_manifest = Some(manifest);
            }
        }
        let style = match &job.status {
            s if s.is_success() => Style::default().fg(palette.good),
            s if s.is_terminal() => Style::default().fg(palette.bad),
            _ => Style::default(),
        };
        let row = Row::new(vec![
            job.id.clone(),
            job.host.clone(),
            job.status.to_string(),
            job_age(&job.id, app.now_ms),
            job.tag.clone().unwrap_or_else(|| "-".to_owned()),
            job.manifest.clone().unwrap_or_else(|| "-".to_owned()),
        ])
        .style(style);
        rows.push(if index == app.job_cursor {
            row.style(style.add_modifier(Modifier::REVERSED))
        } else {
            row
        });
    }

    let table = Table::new(
        rows,
        [
            Constraint::Length(31),
            Constraint::Length(14),
            Constraint::Length(12),
            Constraint::Length(5),
            Constraint::Length(16),
            Constraint::Min(10),
        ],
    )
    .header(Row::new(vec!["job", "host", "status", "age", "tag", "manifest"]).style(header()))
    .block(Block::default().borders(Borders::ALL).title(title_for(
        "Jobs",
        app,
        "enter: logs  d: detail  c: cancel  ?: keys",
    )));
    frame.render_widget(table, area);
}

/// The ledger's totals: slot-hours by manifest over the window.
fn draw_ledger(frame: &mut Frame, area: Rect, app: &App) {
    let rows: Vec<Row> = app
        .ledger
        .iter()
        .map(|row| {
            Row::new(vec![
                row.key.clone(),
                row.jobs.to_string(),
                format!("{:.1}", row.slot_hours),
            ])
        })
        .collect();
    let table = Table::new(
        rows,
        vec![
            Constraint::Min(20),
            Constraint::Length(8),
            Constraint::Length(12),
        ],
    )
    .header(Row::new(vec!["manifest", "jobs", "slot-hours"]).style(header()))
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title("Ledger — L closes it"),
    );
    frame.render_widget(table, area);
}

fn draw_sessions(frame: &mut Frame, area: Rect, app: &App) {
    let palette = Palette::of(app);
    let visible = app.visible_sessions();
    if visible.is_empty() {
        frame.render_widget(
            placeholder(if app.sessions.is_empty() {
                "no terminal sessions on this fleet"
            } else {
                "nothing matches this filter — esc clears it"
            }),
            area,
        );
        return;
    }
    let rows: Vec<Row> = visible
        .iter()
        .enumerate()
        .map(|(index, session)| {
            // An exited session is not somewhere to attach, and it has to look
            // different from one that is live or `a` produces a command that
            // fails for a reason the listing already knew.
            let style = if session.exited {
                Style::default().fg(palette.quiet)
            } else {
                Style::default().fg(palette.good)
            };
            let row = Row::new(vec![
                session.host.clone(),
                session.name.clone(),
                session.backend.clone(),
                if session.exited { "exited" } else { "live" }.to_owned(),
            ])
            .style(style);
            if index == app.session_cursor {
                row.style(style.add_modifier(Modifier::REVERSED))
            } else {
                row
            }
        })
        .collect();
    let table = Table::new(
        rows,
        [
            Constraint::Length(16),
            Constraint::Min(16),
            Constraint::Length(10),
            Constraint::Length(8),
        ],
    )
    .header(Row::new(vec!["host", "session", "backend", "state"]).style(header()))
    .block(Block::default().borders(Borders::ALL).title(title_for(
        "Sessions",
        app,
        "enter: peek  a: attach  ?: keys",
    )));
    frame.render_widget(table, area);
}

/// One pane of the Config view, as a table.
///
/// Split from the drawing so the four panes are readable side by side rather
/// What the inventory panes say when the inventory is somewhere else.
///
/// The same fact `write_host`'s refusal states, in the place a reader is
/// looking when they wonder where their hosts went.
const INVENTORY_IS_ELSEWHERE: &str =
    "the inventory belongs to the machine holding the keys, and this cockpit is reading over HTTP";

/// than as one long `match` with rendering interleaved.
fn config_pane(
    app: &App,
) -> (
    &'static str,
    Vec<Row<'static>>,
    Vec<Constraint>,
    Vec<&'static str>,
) {
    // Over HTTP the inventory is not this machine's to read, and the three
    // panes that show it would otherwise be empty tables — which say "there are
    // no hosts", not "this is not where the hosts live".
    if !app.inventory_is_readable && app.config_pane != 2 {
        let (title, columns) = match app.config_pane {
            1 => ("sets", "set"),
            3 => ("new host", "~/.ssh/config alias, not yet in the inventory"),
            _ => ("hosts", "host"),
        };
        return (
            title,
            vec![Row::new(vec![INVENTORY_IS_ELSEWHERE.to_owned()])],
            vec![Constraint::Min(10)],
            vec![columns],
        );
    }
    match app.config_pane {
        1 => (
            "sets",
            app.config_sets
                .iter()
                .map(|set| {
                    Row::new(vec![
                        set.name.clone(),
                        set.kind.clone(),
                        set.members.join(", "),
                    ])
                })
                .collect(),
            vec![
                Constraint::Length(20),
                Constraint::Length(8),
                Constraint::Min(10),
            ],
            vec!["set", "kind", "members"],
        ),
        2 => (
            "plans",
            app.config_plans
                .iter()
                .map(|plan| {
                    Row::new(vec![
                        plan.token.clone(),
                        plan.action.clone(),
                        format!("{}s", plan.expires_in),
                        plan.summary.clone(),
                    ])
                })
                .collect(),
            vec![
                Constraint::Length(22),
                Constraint::Length(10),
                Constraint::Length(7),
                Constraint::Min(10),
            ],
            vec!["token", "action", "expires", "summary"],
        ),
        3 => (
            "new host",
            app.candidates
                .iter()
                .map(|alias| Row::new(vec![alias.clone()]))
                .collect(),
            vec![Constraint::Min(10)],
            vec!["~/.ssh/config alias, not yet in the inventory"],
        ),
        _ => (
            "hosts",
            app.config_hosts
                .iter()
                .map(|host| {
                    Row::new(vec![
                        host.name.clone(),
                        host.addr.clone(),
                        host.tags.join(","),
                        host.gpus.to_string(),
                        host.slots.to_string(),
                        host.probe.clone().unwrap_or_else(|| "-".to_owned()),
                    ])
                })
                .collect(),
            vec![
                Constraint::Length(16),
                Constraint::Length(20),
                Constraint::Length(18),
                Constraint::Length(5),
                Constraint::Length(6),
                Constraint::Min(10),
            ],
            vec!["host", "addr", "tags", "gpus", "slots", "probe"],
        ),
    }
}

fn draw_config(frame: &mut Frame, area: Rect, app: &App) {
    // `doctor`'s report under the tables: the Config view answers "what did I
    // say about this fleet", and "does this machine actually work" is the
    // question that follows it.
    let area = if app.checks.is_empty() {
        area
    } else {
        let split = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Min(5), Constraint::Length(9)])
            .split(area);
        draw_checks(frame, split[1], app);
        split[0]
    };
    let (title, rows, widths, header_cells) = config_pane(app);

    if rows.is_empty() {
        let message = match app.config_pane {
            2 => "no plan tokens are waiting",
            3 => "every ~/.ssh/config alias is already in the inventory",
            _ => "nothing configured",
        };
        frame.render_widget(placeholder(message), area);
        return;
    }
    let rows: Vec<Row> = rows
        .into_iter()
        .enumerate()
        .map(|(index, row)| {
            if index == app.config_cursor {
                row.style(Style::default().add_modifier(Modifier::REVERSED))
            } else {
                row
            }
        })
        .collect();
    let table = Table::new(rows, widths)
        .header(Row::new(header_cells).style(header()))
        .block(Block::default().borders(Borders::ALL).title(format!(
            "Config/{title} — h: hosts  s: sets  p: plans  n: new host  d: doctor  e: edit"
        )));
    frame.render_widget(table, area);
}

/// `doctor`'s verdicts, under the Config view's tables.
fn draw_checks(frame: &mut Frame, area: Rect, app: &App) {
    let palette = Palette::of(app);
    let rows: Vec<Row> = app
        .checks
        .iter()
        .map(|check| {
            // A verdict has to look different as well as read differently: a
            // report where a failure is the same shade as a pass is a report
            // nobody reads twice.
            let style = match check.verdict.as_str() {
                "fail" => Style::default().fg(palette.bad),
                "warn" => Style::default().fg(palette.warn),
                _ => Style::default().fg(palette.good),
            };
            Row::new(vec![
                check.name.clone(),
                check.verdict.clone(),
                check.detail.clone(),
            ])
            .style(style)
        })
        .collect();
    let table = Table::new(
        rows,
        vec![
            Constraint::Length(14),
            Constraint::Length(6),
            Constraint::Min(20),
        ],
    )
    .header(Row::new(vec!["check", "verdict", "detail"]).style(header()))
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title("Doctor — this machine, not the fleet"),
    );
    frame.render_widget(table, area);
}

fn draw_logs(frame: &mut Frame, area: Rect, app: &App) {
    let stream = if app.log_stderr { "stderr" } else { "stdout" };
    let title = match &app.log_job {
        Some(job) => {
            let mut title = format!(
                "Logs — {job} [{stream}] ({})",
                if app.follow { "following" } else { "paused" }
            );
            if !app.log_search.is_empty() {
                let _ = write!(title, " /{}", app.log_search);
            }
            title.push_str(" — f: follow  e: stream  E: editor");
            title
        }
        None => "Logs".to_owned(),
    };
    // The tail, not the head: a follower wants the newest lines, and a
    // multi-megabyte log rendered from byte zero shows the start of a run
    // nobody is watching any more.
    let height = usize::from(area.height.saturating_sub(2)).max(1);
    let all: Vec<&str> = app.log_text.lines().collect();
    let shown: Vec<&str> = if app.log_search.is_empty() {
        let start = all.len().saturating_sub(height);
        all[start..].to_vec()
    } else {
        // A search narrows to the matching lines rather than scrolling to the
        // first one: on a log that is mostly noise, "show me the twelve lines
        // that mention this" is the question being asked.
        let hits: Vec<&str> = all
            .into_iter()
            .filter(|line| line.to_lowercase().contains(&app.log_search.to_lowercase()))
            .collect();
        let start = hits.len().saturating_sub(height);
        hits[start..].to_vec()
    };
    let body = if shown.is_empty() && !app.log_search.is_empty() {
        format!("no line matches {:?}", app.log_search)
    } else {
        shown.join("\n")
    };
    let paragraph = Paragraph::new(body)
        .block(Block::default().borders(Borders::ALL).title(title))
        .wrap(Wrap { trim: false });
    frame.render_widget(paragraph, area);
}

/// The Run view's four input fields.
///
/// Its own function because the focus rendering is the subtle part: being
/// *in* a field has to look different from having selected one, since that is
/// the difference between `q` quitting and `q` being typed.
fn draw_run_fields(frame: &mut Frame, areas: &[Rect], app: &App) {
    let palette = Palette::of(app);
    let editing = |field: RunField| {
        matches!(
            app.input.as_ref().map(|i| &i.kind),
            Some(InputKind::Run(f)) if *f == field
        )
    };
    let focus = |field: RunField| {
        if editing(field) {
            // Being *in* a field has to look different from having selected
            // one, because that is the difference between `q` quitting and `q`
            // being typed.
            Style::default()
                .fg(palette.warn)
                .add_modifier(Modifier::BOLD)
        } else if app.run_field == field {
            Style::default().add_modifier(Modifier::BOLD)
        } else {
            Style::default().fg(palette.quiet)
        }
    };
    let text = |field: RunField, stored: &str| {
        if editing(field) {
            app.input
                .as_ref()
                .map_or_else(String::new, |i| i.buffer.clone())
        } else {
            stored.to_owned()
        }
    };

    frame.render_widget(
        Paragraph::new(text(RunField::Hosts, &app.run_hosts)).block(
            Block::default()
                .borders(Borders::ALL)
                .title("hosts")
                .border_style(focus(RunField::Hosts)),
        ),
        areas[0],
    );
    frame.render_widget(
        Paragraph::new(text(RunField::Command, &app.run_command)).block(
            Block::default()
                .borders(Borders::ALL)
                .title("command — i: type  ^t/tab: next field  enter: run")
                .border_style(focus(RunField::Command)),
        ),
        areas[1],
    );
    let extras = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(60), Constraint::Percentage(40)])
        .split(areas[2]);
    frame.render_widget(
        Paragraph::new(text(RunField::Cwd, &app.run_cwd)).block(
            Block::default()
                .borders(Borders::ALL)
                .title("cwd")
                .border_style(focus(RunField::Cwd)),
        ),
        extras[0],
    );
    frame.render_widget(
        Paragraph::new(text(RunField::Env, &app.run_env)).block(
            Block::default()
                .borders(Borders::ALL)
                .title("env names")
                .border_style(focus(RunField::Env)),
        ),
        extras[1],
    );
}

fn draw_run(frame: &mut Frame, area: Rect, app: &App) {
    let palette = Palette::of(app);
    let areas = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Length(3),
            Constraint::Length(3),
            Constraint::Min(1),
        ])
        .split(area);
    draw_run_fields(frame, &areas, app);

    // A marked row becomes a comparison, which is the question fleet exec
    // exists to answer: why is this host different from the rest. One mark
    // diffs against the majority answer; two diff against each other.
    if !app.diff_marks.is_empty() && !app.run_results.is_empty() {
        draw_diff(frame, areas[3], app);
        return;
    }
    if app.run_results.is_empty() {
        frame.render_widget(placeholder("no results yet"), areas[3]);
        return;
    }
    let rows: Vec<Row> = app
        .run_results
        .iter()
        .enumerate()
        .map(|(index, result)| {
            let style = if result.exit == Some(0) {
                Style::default().fg(palette.good)
            } else {
                Style::default().fg(palette.bad)
            };
            let mark = if app.diff_marks.contains(&index) {
                "*"
            } else {
                " "
            };
            let row = Row::new(vec![
                format!("{mark}{}", result.hosts),
                result
                    .exit
                    .map_or_else(|| "-".to_owned(), |e| e.to_string()),
                result.output.trim_end().replace('\n', " ⏎ "),
            ])
            .style(style);
            if index == app.result_cursor {
                row.style(style.add_modifier(Modifier::REVERSED))
            } else {
                row
            }
        })
        .collect();
    let table = Table::new(
        rows,
        [
            Constraint::Length(24),
            Constraint::Length(6),
            Constraint::Min(10),
        ],
    )
    // Folded: ten identical Queue answers are one row and a rangeset, which is
    // what keeps the view readable as the fleet grows.
    .header(Row::new(vec!["hosts", "exit", "output"]).style(header()))
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title("Results — D: mark for diff"),
    );
    frame.render_widget(table, areas[3]);
}

/// A marked answer as a unified diff: against the majority answer with one
/// mark, against the other mark with two.
///
/// The same rule `run --diff` applies: the reference is the largest fold,
/// ties going to the one that exited 0. The rows are already folded, so the
/// largest is the one naming the most hosts.
fn draw_diff(frame: &mut Frame, area: Rect, app: &App) {
    let palette = Palette::of(app);
    let Some(&marked) = app.diff_marks.last() else {
        return;
    };
    let Some(to) = app.run_results.get(marked) else {
        return;
    };
    let from = if app.diff_marks.len() >= 2 {
        app.diff_marks
            .first()
            .and_then(|index| app.run_results.get(*index))
    } else {
        app.run_results
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != marked)
            .max_by(|(ia, a), (ib, b)| {
                host_count(&a.hosts)
                    .cmp(&host_count(&b.hosts))
                    .then_with(|| (a.exit == Some(0)).cmp(&(b.exit == Some(0))))
                    .then_with(|| ib.cmp(ia))
            })
            .map(|(_, row)| row)
    };
    let Some(from) = from else {
        frame.render_widget(
            placeholder("one answer; nothing to diff against — D unmarks"),
            area,
        );
        return;
    };
    let (text, hunks) = spacedeck::diff::unified(&from.output, &to.output, &from.hosts, &to.hosts);
    let lines: Vec<Line> = text
        .lines()
        .map(|line| {
            let style = match line.as_bytes().first() {
                Some(b'+') => Style::default().fg(palette.good),
                Some(b'-') => Style::default().fg(palette.bad),
                Some(b'@') => Style::default().fg(palette.accent),
                _ => Style::default(),
            };
            Line::from(Span::styled(line.to_owned(), style))
        })
        .collect();
    let title = if hunks == 0 {
        format!("{} vs {} — same output; D unmarks", from.hosts, to.hosts)
    } else {
        format!(
            "{} vs {} — {hunks} hunk(s); D unmarks",
            from.hosts, to.hosts
        )
    };
    frame.render_widget(
        Paragraph::new(lines)
            .wrap(Wrap { trim: false })
            .block(Block::default().borders(Borders::ALL).title(title)),
        area,
    );
}

/// How many hosts a folded label names.
fn host_count(label: &str) -> usize {
    spacedeck::hostset::expand_rangeset(label).map_or(1, |hosts| hosts.len())
}

fn draw_sync(frame: &mut Frame, area: Rect, app: &App) {
    if app.profiles.is_empty() {
        frame.render_widget(
            placeholder("no sync profiles configured; add [sync.<name>] blocks"),
            area,
        );
        return;
    }
    let rows: Vec<Row> = app
        .profiles
        .iter()
        .enumerate()
        .map(|(index, profile)| {
            let watching = app.watching.contains(&profile.name);
            let row = Row::new(vec![
                profile.name.clone(),
                profile.direction.clone(),
                profile.host_set.clone(),
                // The watcher lives in this process and ends with it, so the
                // row says so rather than implying a daemon that is not there.
                if watching {
                    "watching (this cockpit only)"
                } else {
                    "-"
                }
                .to_owned(),
            ]);
            if index == app.profile_cursor {
                row.style(Style::default().add_modifier(Modifier::REVERSED))
            } else {
                row
            }
        })
        .collect();
    let table = Table::new(
        rows,
        [
            Constraint::Length(20),
            Constraint::Length(8),
            Constraint::Length(20),
            Constraint::Min(10),
        ],
    )
    .header(Row::new(vec!["profile", "direction", "hosts", "state"]).style(header()))
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title("Sync — enter: plan, then y to run  o: narrow  w: watch"),
    );
    frame.render_widget(table, area);
}

fn draw_status(frame: &mut Frame, area: Rect, app: &App) {
    let palette = Palette::of(app);
    let marker = if app.busy { "… " } else { "" };
    // What the next keystroke will do, which is the one thing a status line
    // owes an operator who has just pressed something.
    let mode = match app.input.as_ref().map(|i| &i.kind) {
        Some(InputKind::Filter) => "/",
        Some(InputKind::Command) => ":",
        Some(InputKind::LogSearch) => "search:",
        Some(InputKind::Run(_)) => "field:",
        Some(InputKind::SyncOn) => "--on:",
        Some(InputKind::SubmitToken) => "token:",
        None => "",
    };
    let tone = if app.alarm {
        palette.warn
    } else {
        palette.accent
    };
    let mut spans = vec![Span::styled(
        format!("{marker}{}", app.status),
        Style::default().fg(tone),
    )];
    if let Some(input) = &app.input {
        spans.push(Span::styled(
            format!("  {mode}{}▏", input.buffer),
            Style::default().fg(palette.warn),
        ));
        spans.push(Span::styled(
            "  |  esc: leave the field",
            Style::default().fg(palette.quiet),
        ));
    } else {
        spans.push(Span::styled(
            "  |  ?: keys  /: filter  :: command  tab: view  q: quit",
            Style::default().fg(palette.quiet),
        ));
    }
    frame.render_widget(Paragraph::new(Line::from(spans)), area);
}

fn header() -> Style {
    Style::default().add_modifier(Modifier::BOLD)
}

/// The sentence a view shows instead of an empty table.
///
/// Not styled by the palette: an empty view says the same thing in every
/// theme, and the one place where a dim grey is right whatever the background
/// How long ago a job was submitted, from its id alone.
///
/// The id is a ULID and its leading bits are the moment it was minted, so this
/// column costs no round trip and reads the same in a browser as in a terminal
/// — which is the parity the frontend spec asks of every face. A dash when the clock is
/// unknown or the id does not decode, never a number that would be wrong.
fn job_age(id: &str, now_ms: Option<u64>) -> String {
    let Some(now) = now_ms else {
        return "-".to_owned();
    };
    spacedeck::job::JobId::parse(id)
        .ok()
        .and_then(|id| id.age_seconds(now))
        .map_or_else(|| "-".to_owned(), spacedeck::job::short_span)
}

/// is is the text nobody is reading.
fn placeholder(text: &str) -> Paragraph<'_> {
    Paragraph::new(text).block(Block::default().borders(Borders::ALL))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;
    use spacedeck::telemetry::HostSample;

    use super::*;
    use crate::app::App;
    use crate::ops::{JobRow, RunRow, SyncRow};

    /// Renders the cockpit and returns what is on the screen, as text.
    fn screen(app: &App) -> String {
        screen_sized(app, 100, 20)
    }

    /// The same, at a chosen size.
    fn screen_sized(app: &App, width: u16, height: u16) -> String {
        let backend = TestBackend::new(width, height);
        let mut terminal = Terminal::new(backend).unwrap();
        terminal.draw(|frame| draw(frame, app)).unwrap();
        let buffer = terminal.backend().buffer().clone();
        (0..buffer.area.height)
            .map(|y| {
                (0..buffer.area.width)
                    .map(|x| buffer[(x, y)].symbol())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// The colour of the first cell of the row containing `needle`.
    fn row_colour(app: &App, needle: &str) -> Option<Color> {
        let backend = TestBackend::new(100, 20);
        let mut terminal = Terminal::new(backend).unwrap();
        terminal.draw(|frame| draw(frame, app)).unwrap();
        let buffer = terminal.backend().buffer().clone();
        for y in 0..buffer.area.height {
            let line: String = (0..buffer.area.width)
                .map(|x| buffer[(x, y)].symbol())
                .collect();
            if line.contains(needle) {
                return Some(buffer[(2, y)].style().fg.unwrap_or(Color::Reset));
            }
        }
        None
    }

    fn sample(host: &str, reachable: bool) -> HostSample {
        let inventory_host = spacedeck::Host {
            name: host.to_owned(),
            addr: host.to_owned(),
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
        };
        let mut sample = HostSample::unreachable(&inventory_host, "down".to_owned());
        sample.reachable = reachable;
        if reachable {
            sample.load = Some([1.25, 1.0, 0.9]);
            sample.mem_total_kb = Some(64 * 1024 * 1024);
            sample.mem_available_kb = Some(56 * 1024 * 1024);
        }
        sample
    }

    fn job(id: &str, status: spacedeck::job::JobStatus) -> JobRow {
        JobRow {
            id: id.to_owned(),
            host: "edge".to_owned(),
            tag: Some("ppo-s0".to_owned()),
            manifest: Some("sweep".to_owned()),
            status,
        }
    }

    #[test]
    fn every_view_survives_a_terminal_too_small_to_draw_in() {
        // The other tests all render at 100x20. A cockpit is opened in whatever
        // pane the operator has, and ratatui layout arithmetic is where a
        // width-1 terminal turns into a subtraction overflow — a panic that
        // takes the terminal's raw mode down with it.
        let mut app = App::new(vec![SyncRow {
            name: "push-code".to_owned(),
            direction: "push".to_owned(),
            host_set: "edge".to_owned(),
        }]);
        app.absorb_fleet(vec![sample("edge", true), sample("queue1", false)]);
        app.absorb_jobs(vec![
            job("sd-ok", spacedeck::job::JobStatus::Exited(0)),
            job("sd-bad", spacedeck::job::JobStatus::Exited(1)),
        ]);
        app.log_job = Some("sd-ok".to_owned());
        app.log_text = (0..500).fold(String::new(), |mut acc, n| {
            use std::fmt::Write as _;
            let _ = writeln!(acc, "line {n}");
            acc
        });
        app.run_results = vec![RunRow {
            hosts: "edge".to_owned(),
            exit: Some(0),
            output: "hi".to_owned(),
        }];
        app.status = "a status line long enough to need wrapping somewhere".to_owned();

        for view in View::ALL {
            app.view = view;
            for (width, height) in [
                (1, 1),
                (2, 2),
                (3, 1),
                (1, 3),
                (10, 4),
                (80, 1),
                (20, 2),
                (255, 255),
            ] {
                let backend = TestBackend::new(width, height);
                let mut terminal = Terminal::new(backend).unwrap();
                terminal
                    .draw(|frame| draw(frame, &app))
                    .unwrap_or_else(|e| panic!("{view:?} at {width}x{height}: {e}"));
            }
        }
    }

    #[test]
    fn output_a_payload_chose_does_not_break_the_frame() {
        // A cockpit renders whatever a remote command printed, and that is not
        // ASCII by agreement: a progress bar's carriage returns, a box-drawing
        // character, a CJK glyph two cells wide, an emoji. Each of those is a
        // way for a naive `chars().take(width)` to slice a cell in half and for
        // ratatui to be handed a line wider than the area it was given.
        let mut app = App::new(Vec::new());
        app.view = View::Logs;
        app.log_job = Some("sd-x".to_owned());
        app.log_text = "épée ✓ 日本語のログ行 🚀🚀🚀\r\nprogress\t50%\u{1b}[31m red \u{1b}[0m\n\
                        ────────────────────────────\n"
            .to_owned();
        for (width, height) in [(1, 2), (3, 3), (7, 4), (40, 6)] {
            let backend = TestBackend::new(width, height);
            let mut terminal = Terminal::new(backend).unwrap();
            terminal
                .draw(|frame| draw(frame, &app))
                .unwrap_or_else(|e| panic!("logs at {width}x{height}: {e}"));
        }
    }

    #[test]
    fn the_fleet_view_shows_a_host_per_row_with_its_state() {
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![sample("edge", true), sample("queue1", false)]);
        let screen = screen(&app);
        assert!(screen.contains("edge"), "{screen}");
        assert!(screen.contains("queue1"), "{screen}");
        assert!(screen.contains("unreachable"), "{screen}");
        assert!(screen.contains("1.25"), "{screen}");
    }

    #[test]
    fn an_unreachable_host_looks_different_and_not_merely_reads_differently() {
        // A grid where a dead host and an idle one are the same shade is a grid
        // that hides the one thing it exists to show.
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![sample("edge", true), sample("queue1", false)]);
        assert_eq!(row_colour(&app, "edge"), Some(Color::Green));
        assert_eq!(row_colour(&app, "queue1"), Some(Color::Red));
    }

    #[test]
    fn a_gpu_less_host_renders_as_a_dash_rather_than_an_error() {
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![sample("nas", true)]);
        let screen = screen(&app);
        assert!(screen.contains("nas"), "{screen}");
        assert!(!screen.to_lowercase().contains("error"), "{screen}");
    }

    #[test]
    fn a_failed_job_is_red_and_a_successful_one_is_green() {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.absorb_jobs(vec![
            job("sd-ok", spacedeck::job::JobStatus::Exited(0)),
            job("sd-bad", spacedeck::job::JobStatus::Exited(1)),
        ]);
        assert_eq!(row_colour(&app, "sd-ok"), Some(Color::Green));
        assert_eq!(row_colour(&app, "sd-bad"), Some(Color::Red));
    }

    #[test]
    fn a_job_is_dated_from_its_own_id() {
        // The age column costs no round trip: a ULID's leading bits are the
        // moment it was minted, so the table dates itself from what it is
        // already showing. This is the parity the frontend spec asks for — the CLI's `jobs`
        // prints the same span from the same two numbers.
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.absorb_jobs(vec![job(
            "sd-01M1HCZPRJTK0RXK0JM3BKNJQ0",
            spacedeck::job::JobStatus::Exited(0),
        )]);

        // Two hours after that id was minted.
        app.now_ms = Some(1_788_364_184_338 + 2 * 60 * 60 * 1000);
        let screen = screen_sized(&app, 120, 12);
        assert!(screen.contains("age"), "the column is labelled: {screen}");
        assert!(screen.contains("2h"), "{screen}");
    }

    #[test]
    fn a_job_is_undated_rather_than_misdated_when_no_face_has_read_a_clock() {
        // `now_ms` is `None` until a face supplies one, and this crate builds
        // for a target where reading the clock panics. A dash is the honest
        // answer; a span measured from the epoch would say "20454d".
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.absorb_jobs(vec![job(
            "sd-01M1HCZPRJTK0RXK0JM3BKNJQ0",
            spacedeck::job::JobStatus::Exited(0),
        )]);
        assert_eq!(app.now_ms, None, "no face has spoken yet");
        let screen = screen_sized(&app, 120, 12);
        assert!(!screen.contains("20454d"), "{screen}");
        assert_eq!(super::job_age("sd-01M1HCZPRJTK0RXK0JM3BKNJQ0", None), "-");

        // And an id that is not one of ours is undated too, rather than
        // rendering a number decoded from something that is not a ULID.
        assert_eq!(super::job_age("not-an-id", Some(1_788_364_184_338)), "-");
    }

    #[test]
    fn the_log_view_shows_the_tail_and_not_the_head() {
        // A follower wants the newest lines. Rendering a multi-megabyte log
        // from byte zero shows the start of a run nobody is watching.
        let mut app = App::new(Vec::new());
        app.view = View::Logs;
        app.log_job = Some("sd-x".to_owned());
        app.log_text = (0..500).fold(String::new(), |mut acc, n| {
            use std::fmt::Write as _;
            let _ = writeln!(acc, "line {n}");
            acc
        });
        let screen = screen(&app);
        assert!(screen.contains("line 499"), "{screen}");
        assert!(!screen.contains("line 0\n"), "{screen}");
    }

    /// The help overlay lists exactly what the current view accepts.
    ///
    /// Rendered rather than read off `bindings()`, because the thing that goes
    /// wrong is a binding that exists in the state machine and never reaches
    /// the screen. `?` is the contract — a key that is not in the overlay does
    /// nothing — and a contract nobody can see is not one.
    #[test]
    fn the_help_overlay_shows_every_binding_for_the_view_it_was_opened_on() {
        for view in View::ALL {
            let mut app = App::new(Vec::new());
            app.view = view;
            app.on_key(crate::app::Key::Char('?'));
            // A terminal with room for the whole list, because the assertion is
            // about completeness rather than about how a short one truncates.
            let screen = screen_sized(&app, 110, 34);
            for (keys, what) in app.bindings() {
                // The first word of each, because a 100-column buffer truncates
                // the long descriptions and the assertion should be about
                // presence rather than about the terminal's width.
                let first = what.split_whitespace().next().unwrap_or(what);
                assert!(
                    screen.contains(keys),
                    "{view:?}: {keys:?} is accepted and not shown:\n{screen}"
                );
                assert!(
                    screen.contains(first),
                    "{view:?}: {keys:?} is shown with no description:\n{screen}"
                );
            }
        }
    }

    /// A confirmation names what it is about to do and how to refuse.
    #[test]
    fn the_confirmation_modal_states_the_plan_and_the_one_key_that_approves() {
        let mut app = App::new(Vec::new());
        app.jobs = vec![JobRow {
            id: "sd-1".to_owned(),
            host: "worker01".to_owned(),
            tag: None,
            manifest: None,
            status: spacedeck::job::JobStatus::Running,
        }];
        app.view = View::Jobs;
        app.on_key(crate::app::Key::Char('c'));
        let screen = screen(&app);
        assert!(screen.contains("sd-1"), "{screen}");
        assert!(screen.contains("worker01"), "{screen}");
        assert!(screen.contains("y to go ahead"), "{screen}");
    }

    /// A filtered table says it is filtered.
    ///
    /// Otherwise it is a table showing fewer rows than the fleet has, for a
    /// reason nobody can see.
    #[test]
    fn a_filter_is_visible_in_the_title_and_the_status_line() {
        let mut app = App::new(Vec::new());
        app.view = View::Fleet;
        app.absorb_fleet(vec![
            HostSample {
                host: "edge".to_owned(),
                reachable: true,
                ..HostSample::default()
            },
            HostSample {
                host: "nova".to_owned(),
                reachable: false,
                ..HostSample::default()
            },
        ]);
        app.on_key(crate::app::Key::Char('/'));
        for c in "her".chars() {
            app.on_key(crate::app::Key::Char(c));
        }
        let screen = screen(&app);
        assert!(screen.contains("/her"), "the filter is stated: {screen}");
        assert!(screen.contains("nova"), "{screen}");
        assert!(!screen.contains("edge"), "{screen}");
        assert!(screen.contains("esc: leave"), "{screen}");
    }

    /// A free-slots column appears only when it was asked for, and is blank
    /// until the read that fills it has answered.
    #[test]
    fn the_free_slots_column_is_opt_in_and_honest_before_it_has_data() {
        let mut app = App::new(Vec::new());
        app.view = View::Fleet;
        app.absorb_fleet(vec![HostSample {
            host: "edge".to_owned(),
            reachable: true,
            ..HostSample::default()
        }]);
        assert!(!screen(&app).contains("free"));
        app.on_key(crate::app::Key::Char('f'));
        assert!(screen(&app).contains("free"));
        app.free_slots.insert("edge".to_owned(), 3);
        assert!(screen(&app).contains('3'));
    }

    /// A generation change draws a divider rather than resetting in silence.
    #[test]
    fn a_relaunched_log_says_so_on_screen() {
        let mut app = App::new(Vec::new());
        app.view = View::Logs;
        app.log_job = Some("sd-1".to_owned());
        app.absorb_logs(&crate::ops::LogChunk {
            text: "before\n".to_owned(),
            next_offset: 7,
            generation: 0,
        });
        app.absorb_logs(&crate::ops::LogChunk {
            text: "after\n".to_owned(),
            next_offset: 6,
            generation: 1,
        });
        let screen = screen(&app);
        assert!(screen.contains("trimmed or the job relaunched"), "{screen}");
        assert!(screen.contains("after"), "{screen}");
    }

    /// The idle mark, beside the trend it qualifies.
    #[test]
    fn a_host_whose_cards_stayed_idle_is_marked_beside_its_trend() {
        let mut app = App::new(Vec::new());
        app.hosts = vec![sample("edge", true), sample("queue1", true)];
        app.idle_gpus.insert("queue1".to_owned(), 2);
        let screen = screen_sized(&app, 120, 20);
        // The mark is on the row it belongs to and on no other: a fleet where
        // every row says "idle" says nothing.
        let queue = screen
            .lines()
            .find(|line| line.contains("queue1"))
            .unwrap_or_default()
            .to_owned();
        assert!(queue.contains("idle:2"), "{screen}");
        let edge = screen
            .lines()
            .find(|line| line.contains("edge"))
            .unwrap_or_default()
            .to_owned();
        assert!(!edge.contains("idle:"), "{screen}");
    }

    /// The ledger, under the job table rather than over it.
    #[test]
    fn the_config_panes_say_where_the_inventory_is_when_it_is_not_here() {
        // Over HTTP these three panes were empty tables. An empty table says
        // there are no hosts; what is true is that the hosts are somewhere
        // else, which is the same sentence `write_host` already refuses with.
        let mut app = App::new(Vec::new());
        app.view = View::Config;
        app.inventory_is_readable = false;
        for pane in [0, 1, 3] {
            app.config_pane = pane;
            let screen = screen(&app);
            assert!(
                screen.contains("belongs to the machine holding the keys"),
                "pane {pane}: {screen}"
            );
        }

        // The plans pane is not an inventory read, and still shows what it has.
        app.config_pane = 2;
        assert!(!screen(&app).contains("belongs to the machine holding the keys"));

        // And where the inventory *is* readable, nothing changed.
        app.inventory_is_readable = true;
        app.config_pane = 0;
        app.config_hosts = vec![crate::ops::ConfigHostRow {
            name: "nova".to_owned(),
            addr: "nova.example".to_owned(),
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            probe: None,
            no_exec: false,
        }];
        assert!(screen(&app).contains("nova"));
    }

    #[test]
    fn the_ledger_opens_under_the_jobs_it_totals() {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.jobs = vec![crate::ops::JobRow {
            id: "01JQZ0000000000000000000".to_owned(),
            host: "edge".to_owned(),
            status: spacedeck::job::JobStatus::Running,
            tag: None,
            manifest: Some("sweep".to_owned()),
        }];
        app.ledger = vec![crate::ops::LedgerRow {
            key: "sweep".to_owned(),
            jobs: 12,
            slot_hours: 34.5,
        }];
        let screen = screen(&app);
        // Both, at once: the point of a panel rather than a modal is that the
        // table it explains is still on the screen.
        assert!(screen.contains("Ledger"), "{screen}");
        assert!(screen.contains("34.5"), "{screen}");
        assert!(screen.contains("01JQZ"), "{screen}");
    }

    /// `doctor`'s verdicts under the Config view's tables.
    #[test]
    fn the_config_view_shows_what_this_machine_says_about_itself() {
        let mut app = App::new(Vec::new());
        app.view = View::Config;
        app.config_hosts = vec![crate::ops::ConfigHostRow {
            name: "edge".to_owned(),
            addr: "edge.example".to_owned(),
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            no_exec: false,
            probe: None,
        }];
        app.checks = vec![
            crate::ops::CheckRow {
                name: "state".to_owned(),
                verdict: "ok".to_owned(),
                detail: "/home/x/.local/state/spacedeck".to_owned(),
            },
            crate::ops::CheckRow {
                name: "ssh-agent".to_owned(),
                verdict: "warn".to_owned(),
                detail: "SSH_AUTH_SOCK is not set".to_owned(),
            },
        ];
        let screen = screen(&app);
        assert!(screen.contains("Doctor"), "{screen}");
        assert!(screen.contains("ssh-agent"), "{screen}");
        assert!(screen.contains("warn"), "{screen}");
        // And the table it sits under is still there.
        assert!(screen.contains("edge"), "{screen}");
    }

    /// The sessions view distinguishes a live session from one that has ended.
    #[test]
    fn an_exited_session_looks_different_from_a_live_one() {
        let mut app = App::new(Vec::new());
        app.view = View::Sessions;
        app.absorb_sessions(vec![
            crate::ops::SessionRow {
                host: "edge".to_owned(),
                name: "main".to_owned(),
                backend: "zellij".to_owned(),
                exited: false,
            },
            crate::ops::SessionRow {
                host: "edge".to_owned(),
                name: "old".to_owned(),
                backend: "zellij".to_owned(),
                exited: true,
            },
        ]);
        let screen = screen(&app);
        assert!(screen.contains("live"), "{screen}");
        assert!(screen.contains("exited"), "{screen}");
    }

    /// The Config view says what it has and what to press for the rest.
    #[test]
    fn the_config_view_names_its_panes_and_lists_the_inventory() {
        let mut app = App::new(Vec::new());
        app.view = View::Config;
        app.config_hosts = vec![crate::ops::ConfigHostRow {
            name: "queue1".to_owned(),
            addr: "queue1.tail".to_owned(),
            tags: vec!["gpu".to_owned()],
            gpus: 1,
            slots: 1,
            no_exec: false,
            probe: None,
        }];
        let screen = screen(&app);
        assert!(screen.contains("queue1"), "{screen}");
        assert!(screen.contains("n: new host"), "{screen}");
    }

    /// `mono` loses colour and no information.
    ///
    /// The rule this pins: colour is never the only carrier of state. A theme
    /// that drops every hue must still say "unreachable" and "exited" in
    /// words, or the e-ink and ssh-through-a-phone cases are unusable rather
    /// than merely plain.
    #[test]
    fn the_mono_theme_loses_colour_and_no_information() {
        let mut app = App::new(Vec::new());
        app.view = View::Fleet;
        app.absorb_fleet(vec![
            HostSample {
                host: "edge".to_owned(),
                reachable: true,
                ..HostSample::default()
            },
            HostSample {
                host: "nova".to_owned(),
                reachable: false,
                ..HostSample::default()
            },
        ]);
        let coloured = screen(&app);
        assert_eq!(row_colour(&app, "nova"), Some(Color::Red));

        app.theme = spacedeck::inventory::Theme::Mono;
        assert_eq!(
            row_colour(&app, "nova"),
            Some(Color::Reset),
            "mono means the terminal's own foreground, not a chosen grey"
        );
        assert_eq!(
            screen(&app),
            coloured,
            "the words on screen are the same; only the colour went"
        );
        assert!(screen(&app).contains("unreachable"));
    }

    #[test]
    fn every_view_renders_without_data() {
        // The first frame is always empty, and a cockpit that panics on it is a
        // cockpit nobody ever sees.
        for view in View::ALL {
            let mut app = App::new(Vec::new());
            app.view = view;
            let screen = screen(&app);
            assert!(screen.contains(view.title()), "{view:?}: {screen}");
        }
    }

    #[test]
    fn the_run_view_folds_identical_answers_into_one_row() {
        let mut app = App::new(Vec::new());
        app.view = View::Run;
        app.run_results = vec![RunRow {
            hosts: "queue[1-10]".to_owned(),
            exit: Some(0),
            output: "Linux aarch64\n".to_owned(),
        }];
        let screen = screen(&app);
        assert!(screen.contains("queue[1-10]"), "{screen}");
        assert!(screen.contains("Linux aarch64"), "{screen}");
    }

    #[test]
    fn the_fleet_trend_shows_a_gap_where_the_host_was_down() {
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![sample("queue1", true)]);
        app.trends
            .insert("queue1".to_owned(), vec![Some(1), None, Some(3)]);
        let screen = screen(&app);
        assert!(screen.contains("trend"), "{screen}");
        assert!(screen.contains("▃ █"), "{screen}");
    }

    #[test]
    fn one_marked_row_is_diffed_against_the_majority_answer() {
        let mut app = App::new(Vec::new());
        app.view = View::Run;
        app.run_results = vec![
            RunRow {
                hosts: "queue[1-5]".to_owned(),
                exit: Some(0),
                output: "NAME=Ubuntu\nVERSION_ID=24.04\n".to_owned(),
            },
            RunRow {
                hosts: "queue6".to_owned(),
                exit: Some(0),
                output: "NAME=Ubuntu\nVERSION_ID=22.04\n".to_owned(),
            },
        ];
        app.diff_marks = vec![1];
        let screen = screen_sized(&app, 100, 24);
        assert!(screen.contains("queue[1-5] vs queue6"), "{screen}");
        assert!(screen.contains("1 hunk(s)"), "{screen}");
        assert!(screen.contains("-VERSION_ID=24.04"), "{screen}");
        assert!(screen.contains("+VERSION_ID=22.04"), "{screen}");
    }

    #[test]
    fn the_sync_view_says_what_to_do_when_nothing_is_configured() {
        let mut app = App::new(Vec::new());
        app.view = View::Sync;
        let screen = screen(&app);
        assert!(screen.contains("[sync."), "{screen}");
    }

    #[test]
    fn the_sync_view_lists_profiles_with_their_direction() {
        let mut app = App::new(vec![SyncRow {
            name: "push-code".to_owned(),
            direction: "push".to_owned(),
            host_set: "@queues".to_owned(),
        }]);
        app.view = View::Sync;
        let screen = screen(&app);
        assert!(screen.contains("push-code"), "{screen}");
        assert!(screen.contains("@queues"), "{screen}");
    }

    #[test]
    fn the_status_line_always_says_how_to_leave() {
        let app = App::new(Vec::new());
        assert!(screen(&app).contains("q: quit"));
    }

    #[test]
    fn a_narrow_terminal_still_renders() {
        // Not a hypothetical: a phone over Termux is one of the stated targets.
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![sample("edge", true)]);
        let backend = TestBackend::new(40, 10);
        let mut terminal = Terminal::new(backend).unwrap();
        terminal.draw(|frame| draw(frame, &app)).unwrap();
    }
}
