//! Rendering: [`App`] in, widgets out.
//!
//! Every function here is a pure read of the state, so a test can render into a
//! `TestBackend` buffer and assert on what an operator would actually see. That
//! matters more for a cockpit than for most code: the whole product is what is
//! on the screen, and "it compiles" says nothing about whether a host that is
//! down looks any different from one that is idle.

use std::fmt::Write as _;

use ratatui::Frame;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Cell, Paragraph, Row, Table, Tabs, Wrap};

use crate::app::{
    App, Face, InputKind, Overlay, RunField, View, capacity_policy_summary,
    display_run_environment, format_gpu_memory, recovery_state_label,
};
use spacedeck::capability::JobSupport;
use spacedeck::inventory::Theme;
use spacedeck::recovery::CapacityPolicy;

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
    let width = usize::from(frame.area().width.max(1));
    let status = status_line(app, width);
    // As many rows as the status needs, up to a quarter of the screen. A
    // refusal cut to the terminal's width is a refusal whose reason nobody
    // reads, and the status line is the cockpit's only channel for one.
    let needed = status.width().div_ceil(width).max(1);
    let cap = usize::from(frame.area().height / 4).max(1);
    let status_rows = u16::try_from(needed.min(cap)).unwrap_or(1);
    let areas = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Min(1),
            Constraint::Length(status_rows),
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
    frame.render_widget(Paragraph::new(status).wrap(Wrap { trim: false }), areas[2]);
    // Overlays last, so they are over everything and nothing draws over them.
    match &app.overlay {
        Overlay::None => {}
        Overlay::Help => draw_help(frame, areas[1], app),
        Overlay::Confirm { plan, .. } => draw_confirm(frame, areas[1], app, plan),
        Overlay::Detail { title, body } => draw_detail(frame, areas[1], app, title, body),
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
    // Sized to its content rather than to a fraction of the screen, and
    // scrolled when it does not fit: a help overlay that silently drops the
    // last four bindings is worse than no help overlay, because it looks
    // complete. The title says how much is above and below.
    let rows_needed = u16::try_from(bindings.len())
        .unwrap_or(u16::MAX)
        .saturating_add(2);
    let area = modal_sized(area, 66, rows_needed);
    let visible = usize::from(area.height.saturating_sub(2)).max(1);
    let top = app.help_scroll.min(bindings.len().saturating_sub(visible));
    let below = bindings.len().saturating_sub(top + visible);
    let rows: Vec<Row> = bindings
        .iter()
        .skip(top)
        .take(visible)
        .map(|(key, what)| {
            let row = Row::new(vec![(*key).to_owned(), (*what).to_owned()]);
            if key.is_empty() {
                row.style(header())
            } else {
                row
            }
        })
        .collect();
    let mut title = app.view.title().to_owned();
    if top > 0 {
        let _ = write!(title, " — {top} more ↑");
    }
    if below > 0 {
        let _ = write!(title, " — {below} more ↓ j/k scroll");
    }
    title.push_str(" — other keys close");
    let table = Table::new(rows, [Constraint::Length(14), Constraint::Min(10)])
        .column_spacing(1)
        .block(Block::default().borders(Borders::ALL).title(title));
    frame.render_widget(ratatui::widgets::Clear, area);
    frame.render_widget(table, area);
}

/// A plan, and the one key that approves it.
fn draw_confirm(frame: &mut Frame, area: Rect, app: &App, plan: &str) {
    let palette = Palette::of(app);
    // Give the preview all available vertical space. Long summaries still
    // need scrolling, but a short terminal should not reduce a review to four
    // wrapped lines just because the modal used a fixed percentage.
    let area = modal_sized(area, area.width.saturating_sub(4), area.height);
    // The approve and cancel keys go first in the title *and* last in the
    // body: a title is cut at the terminal's width, and at 60 columns the
    // one key that approves used to be the part that was cut.
    let content = Paragraph::new(format!(
        "{plan}\n\ny to go ahead — j/k/u/d scroll — any other key cancels"
    ))
    .wrap(Wrap { trim: false });
    let expiry = app
        .confirmation
        .as_ref()
        .and_then(|meta| meta.expires_at)
        .and_then(|expires| {
            app.now_ms.map(|now| {
                let remaining = expires.saturating_sub(now / 1000);
                if remaining == 0 {
                    " — expired, request a fresh plan".to_owned()
                } else {
                    format!(" — expires in {remaining}s")
                }
            })
        })
        .unwrap_or_default();
    let offset = if app.confirmation_scroll == 0 {
        String::new()
    } else {
        format!(" — offset {}", app.confirmation_scroll)
    };
    let title =
        format!("confirm: y to go ahead, other keys cancel{expiry}{offset} — j/k scroll, u/d page");
    let paragraph = content
        .scroll((
            u16::try_from(app.confirmation_scroll).unwrap_or(u16::MAX),
            0,
        ))
        .block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(palette.warn))
                .title(title),
        );
    frame.render_widget(ratatui::widgets::Clear, area);
    frame.render_widget(paragraph, area);
}

fn draw_detail(frame: &mut Frame, area: Rect, app: &App, title: &str, body: &[String]) {
    // Sized to the content, as the help overlay is, and scrolled past the
    // screen: a fixed 60% box cut `:help`'s verb list after five verbs.
    let text = body.join("\n");
    let longest = text
        .lines()
        .map(|line| Line::from(line).width())
        .max()
        .unwrap_or(0)
        .max(title.chars().count() + 24);
    let widest = area.width.saturating_sub(2).max(1);
    let width = u16::try_from(longest.saturating_add(2))
        .unwrap_or(u16::MAX)
        .clamp(widest.min(40), widest);
    let inner_width = usize::from(width.saturating_sub(2)).max(1);
    let wrapped: usize = text
        .lines()
        .map(|line| wrapped_rows(line, inner_width))
        .sum();
    let height = u16::try_from(wrapped.saturating_add(2)).unwrap_or(u16::MAX);
    let area = modal_sized(area, width, height);
    let visible = usize::from(area.height.saturating_sub(2)).max(1);
    let top = app.help_scroll.min(wrapped.saturating_sub(visible));
    let below = wrapped.saturating_sub(top + visible);
    let mut heading = title.to_owned();
    if top > 0 {
        let _ = write!(heading, " — {top} more ↑");
    }
    if below > 0 {
        let _ = write!(heading, " — {below} more ↓ j/k scroll");
    }
    heading.push_str(" — other keys close");
    let paragraph = Paragraph::new(text)
        .wrap(Wrap { trim: false })
        .scroll((u16::try_from(top).unwrap_or(u16::MAX), 0))
        .block(Block::default().borders(Borders::ALL).title(heading));
    frame.render_widget(ratatui::widgets::Clear, area);
    frame.render_widget(paragraph, area);
}

/// How many rows a line takes when word-wrapped to `width`.
///
/// Greedy by word, as the paragraph wraps: counting by width alone
/// under-counts a line that breaks early at a word, which would hide its last
/// row without a "more" marker.
fn wrapped_rows(line: &str, width: usize) -> usize {
    let width = width.max(1);
    let mut rows = 1;
    let mut column = 0;
    for word in line.split_inclusive(' ') {
        let fits = Line::from(word.trim_end_matches(' ')).width();
        let whole = Line::from(word).width();
        if column > 0 && column + fits > width {
            rows += 1;
            column = 0;
        }
        if fits > width {
            rows += (fits - 1) / width;
            column = fits % width;
        } else {
            column += whole;
        }
    }
    rows
}

// Three panes of one modal whose titles carry its legend; split up, the two
// modes' legends would drift apart.
#[allow(clippy::too_many_lines)]
fn draw_submit(frame: &mut Frame, area: Rect, app: &App) {
    let area = modal(area, 82, 75);
    frame.render_widget(ratatui::widgets::Clear, area);
    let mut constraints = vec![Constraint::Min(3), Constraint::Length(3)];
    if !app.submit_plan_lines.is_empty() {
        constraints.push(Constraint::Min(4));
    }
    let inner = Layout::default()
        .direction(Direction::Vertical)
        .constraints(constraints)
        .split(area);

    if app.submit_text_mode {
        frame.render_widget(
            Paragraph::new(
                if matches!(
                    app.input.as_ref().map(|input| &input.kind),
                    Some(InputKind::SubmitText)
                ) {
                    app.input
                        .as_ref()
                        .map_or_else(String::new, |input| input.buffer.clone())
                } else {
                    app.submit_text.clone()
                },
            )
            .wrap(Wrap { trim: false })
            // The keys that submit lead the title, and the sequence is the
            // bottom legend: at 80 columns the old single title was cut before
            // `p: plan  enter: queue`.
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .title("inline TOML — enter: submit  p: plan  i: edit  ?: keys  esc: close")
                    .title_bottom(format!(
                        "i, type, esc, enter, y, y — m: file  t: token  drain {} (d)",
                        if app.submit_drain { "on" } else { "off" }
                    )),
            ),
            inner[0],
        );
    } else if app.manifests.is_empty() {
        frame.render_widget(
            placeholder_titled(
                "submit — m: inline TOML  t: token  esc: close",
                "no manifest files found in [tui] manifest_dirs (by default \
                 ~/.config/spacedeck/manifests). m types one inline; \
                 `:submit <file>` plans any file",
            ),
            inner[0],
        );
    } else {
        let rows: Vec<Row> = app
            .manifests
            .iter()
            .enumerate()
            .map(|(index, path)| {
                let recent = app.history.iter().any(|record| {
                    record.action == "submit" && record.argv.iter().any(|argument| argument == path)
                });
                let label = if recent {
                    format!("recent  {path}")
                } else {
                    path.clone()
                };
                let row = Row::new(vec![label]);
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
                    .title("submit — enter: submit  p: plan  e: edit  ?: keys  esc: close")
                    .title_bottom(format!(
                        "j/k, enter, y, y — m: inline  t: token  drain {} (d)",
                        if app.submit_drain { "on" } else { "off" }
                    )),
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
    if let Some(plan_area) = inner.get(2).copied() {
        let token = app
            .submit_plan_token
            .as_deref()
            .map_or("token: -".to_owned(), |token| format!("token: {token}"));
        let expiry = app.submit_plan_expires_at.map_or_else(
            || "expiry: -".to_owned(),
            |expires| format!("expires: {expires}"),
        );
        let mut body = vec![format!("{token}  {expiry}")];
        body.extend(app.submit_plan_lines.iter().cloned());
        frame.render_widget(
            Paragraph::new(body.join("\n"))
                .wrap(Wrap { trim: false })
                .block(Block::default().borders(Borders::ALL).title("plan preview")),
            plan_area,
        );
    }
}

fn draw_tabs(frame: &mut Frame, area: Rect, app: &App) {
    let palette = Palette::of(app);
    let selected = View::ALL.iter().position(|v| *v == app.view).unwrap_or(0);
    // Every tab stays on screen at any width: the other tabs shorten before
    // any of them is dropped, and the active one keeps its whole name. At 60
    // columns `7 Config` used to fall off the end with nothing saying so.
    let full: usize = View::ALL
        .iter()
        .map(|view| view.title().len() + 5)
        .sum::<usize>()
        + 2;
    let inner = usize::from(area.width);
    let keep = if inner >= full {
        usize::MAX
    } else if inner >= 7 * 7 + 14 {
        3
    } else {
        0
    };
    let titles: Vec<Line> = View::ALL
        .iter()
        .enumerate()
        .map(|(index, view)| {
            let name: String = if index == selected {
                view.title().to_owned()
            } else {
                view.title().chars().take(keep).collect()
            };
            let number = if name.is_empty() {
                format!("{}", index + 1)
            } else {
                format!("{} ", index + 1)
            };
            Line::from(vec![
                Span::styled(number, Style::default().fg(palette.quiet)),
                Span::raw(name),
            ])
        })
        .collect();
    let tabs = Tabs::new(titles)
        .select(selected)
        .block(Block::default().borders(Borders::ALL).title("spacedeck"))
        // Reversed as well as bold: bold alone is invisible on several
        // terminals and in the mono theme, where it was the only mark of the
        // active tab.
        .highlight_style(
            Style::default()
                .add_modifier(Modifier::BOLD)
                .add_modifier(Modifier::REVERSED),
        );
    frame.render_widget(tabs, area);
}

// The columns, the fold and the title are one decision about what fits; split
// apart they would each re-derive the width tier.
#[allow(clippy::too_many_lines)]
fn draw_fleet(frame: &mut Frame, area: Rect, app: &App) {
    let palette = Palette::of(app);
    let hint = "enter: detail  s: ssh  u: fold  W: wake  i: idle  ?: keys";
    let visible = app.visible_hosts();
    if visible.is_empty() {
        let message = if let Some(error) = app.load_errors.get(&View::Fleet) {
            format!("could not read the fleet: {error}")
        } else if app.hosts.is_empty()
            && !app.fleet_loaded
            && app.expected_hosts.iter().any(|host| {
                app.filter.is_empty() || host.to_lowercase().contains(&app.filter.to_lowercase())
            })
        {
            // The inventory is known before any host has answered, so the
            // first frame lists it instead of an empty grid that stays empty
            // for the slowest host's whole connect timeout.
            draw_probing(frame, area, app, hint);
            return;
        } else if app.hosts.is_empty() {
            no_answer_yet(app, "no hosts sampled yet")
        } else if app.gpus_only {
            "no host in this fleet has a GPU — g shows every host again".to_owned()
        } else {
            "nothing matches this filter — esc clears it".to_owned()
        };
        frame.render_widget(
            placeholder_titled(&title_for("Fleet", app, hint), &message),
            area,
        );
        return;
    }
    let selected_host = visible
        .get(app.host_cursor)
        .map(|sample| sample.host.as_str());
    let groups = fleet_groups(app, &visible);
    // Columns fall away from the right as the terminal narrows, and the host
    // name is the last thing to shrink: a phone showing `no` for every host
    // name while the GPU column kept nineteen blank cells was unreadable.
    let inner = area.width.saturating_sub(2);
    let show_trend = inner >= 88;
    let show_gpu = inner >= 64;
    let show_usage = inner >= 52;
    // Job support needs eleven cells for the full word `unsupported`. Keep
    // it beside reachability on a wide table; the selected-host footer below
    // carries the same fact on a phone where the host name has priority.
    let show_job_support = inner >= 96;
    // The other columns' share, so the host column gets what is left and cuts
    // its label visibly instead of the table squeezing it without a mark.
    let others = 11
        + 5
        + 2
        + if show_usage { 26 } else { 0 }
        + if show_gpu { 11 } else { 0 }
        + if show_trend {
            spacedeck::ring::TREND_POINTS + 9
        } else {
            0
        }
        + if show_job_support { 12 } else { 0 }
        + if app.show_free { 17 } else { 0 };
    let room = usize::from(inner).saturating_sub(others).max(8);
    let label_width = groups
        .iter()
        .map(|group| {
            let names: Vec<String> = group.iter().map(|sample| sample.host.clone()).collect();
            spacedeck::contract::fold_hosts(&names).chars().count()
        })
        .max()
        .unwrap_or(4)
        .clamp(4, 32)
        .min(room);
    let rows: Vec<Row> = groups
        .iter()
        .map(|group| {
            let sample = group[0];
            // Unreachable has to *look* different, not merely read differently:
            // a grid where a dead host and an idle one are the same shade of
            // grey is a grid that hides the thing it exists to show.
            let (state, style) = if sample.reachable {
                ("up", Style::default().fg(palette.good))
            } else {
                ("unreachable", Style::default().fg(palette.bad))
            };
            let hosts = group
                .iter()
                .map(|sample| sample.host.clone())
                .collect::<Vec<_>>();
            let mut cells = vec![
                ellipsis(&spacedeck::contract::fold_hosts(&hosts), label_width),
                state.to_owned(),
            ];
            if show_job_support {
                cells.push(job_support_label(sample.job_support).to_owned());
            }
            cells.extend([sample
                .load
                .map_or_else(|| "-".to_owned(), |l| format!("{:.2}", l[0]))]);
            if show_usage {
                cells.push(memory(sample));
                cells.push(disk(sample));
            }
            if show_gpu {
                cells.push(gpus(sample));
            }
            if show_trend {
                // The ring's last points as a row of bars, a space where the
                // host was down: a gap, not a zero it never reported. A host
                // whose cards the ring saw idle for the whole window is marked
                // beside it — one character's width to answer "is there
                // anything free here", on `gpus --idle`'s rule.
                let trend = app
                    .trends
                    .get(&sample.host)
                    .map(|series| spacedeck::ring::sparkline(series))
                    .unwrap_or_default();
                cells.push(match app.idle_gpus.get(&sample.host) {
                    Some(idle) => format!("{trend} idle:{idle}"),
                    None => trend,
                });
            }
            if app.show_free {
                // Slots are a lease fact rather than a telemetry one, so this
                // column is its own read and is blank until it has answered.
                cells.push(free_capacity_cell(app, sample));
            }
            let row = Row::new(cells).style(style);
            if selected_host.is_some_and(|host| hosts.iter().any(|name| name.as_str() == host)) {
                row.style(style.add_modifier(Modifier::REVERSED))
            } else {
                row
            }
        })
        .collect();

    let mut widths = vec![
        Constraint::Length(u16::try_from(label_width).unwrap_or(16)),
        Constraint::Length(11),
    ];
    let mut header_cells = vec!["host", "state"];
    if show_job_support {
        widths.push(Constraint::Length(11));
        header_cells.push("jobs");
    }
    widths.push(Constraint::Length(5));
    header_cells.push("load");
    if show_usage {
        widths.push(Constraint::Length(12));
        widths.push(Constraint::Length(12));
        header_cells.extend(["memory", "disk"]);
    }
    if show_gpu {
        widths.push(Constraint::Min(10));
        header_cells.push("gpu");
    }
    if show_trend {
        // The trend, plus room for the idle mark beside it.
        widths.push(Constraint::Length(
            u16::try_from(spacedeck::ring::TREND_POINTS).unwrap_or(12) + 8,
        ));
        header_cells.push("trend");
    }
    if app.show_free {
        widths.push(Constraint::Length(16));
        header_cells.push("free");
    }
    // Under a folded row the cursor still names one concrete host, and every
    // action goes to that host. The title says which, so `j` visibly moves and
    // `s` or `W` never act on a host nobody saw named.
    let mut title = title_for("Fleet", app, hint);
    if let Some(host) = selected_host
        && let Some(group) = groups
            .iter()
            .find(|group| group.len() > 1 && group.iter().any(|sample| sample.host == host))
    {
        let position = group
            .iter()
            .position(|sample| sample.host == host)
            .unwrap_or(0);
        let name = if app.filter.is_empty() {
            "Fleet".to_owned()
        } else {
            format!("Fleet /{}", app.filter)
        };
        title = format!(
            "{name}: {host} ({} of {} in this folded row; u unfolds) — ?: keys",
            position + 1,
            group.len()
        );
    }
    let table = Table::new(rows, widths)
        .header(Row::new(header_cells).style(header()))
        .block(Block::default().borders(Borders::ALL).title(title));
    frame.render_widget(table, area);
}

/// The fleet before its first answer: every inventory host, marked probing.
fn draw_probing(frame: &mut Frame, area: Rect, app: &App, hint: &str) {
    let palette = Palette::of(app);
    let rows: Vec<Row> = app
        .expected_hosts
        .iter()
        .filter(|host| {
            app.filter.is_empty() || host.to_lowercase().contains(&app.filter.to_lowercase())
        })
        .map(|host| {
            Row::new(vec![host.clone(), "probing…".to_owned()])
                .style(Style::default().fg(palette.quiet))
        })
        .collect();
    let width = app
        .expected_hosts
        .iter()
        .map(|host| host.chars().count())
        .max()
        .unwrap_or(4)
        .clamp(4, 32);
    let table = Table::new(
        rows,
        [
            Constraint::Length(u16::try_from(width).unwrap_or(16)),
            Constraint::Min(8),
        ],
    )
    .header(Row::new(vec!["host", "state"]).style(header()))
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(title_for("Fleet", app, hint)),
    );
    frame.render_widget(table, area);
}

/// Cuts a cell to `width` terminal columns, marking the cut.
///
/// A host name cut to `node[` or a header cut to `directio` reads as a
/// different word; `node[1-…` reads as a cut one. Counted in display columns,
/// not characters: a wide character takes two, a combining mark none,
/// so a label of either kind neither overflows its cell nor loses its marks.
fn ellipsis(text: &str, width: usize) -> String {
    use unicode_width::{UnicodeWidthChar as _, UnicodeWidthStr as _};
    if text.width() <= width {
        return text.to_owned();
    }
    let Some(room) = width.checked_sub(1) else {
        return String::new();
    };
    let mut used = 0;
    let fits = text
        .char_indices()
        .find(|(_, c)| {
            used += c.width().unwrap_or(0);
            used > room
        })
        .map_or(text.len(), |(at, _)| at);
    let mut out = text[..grapheme_floor(text, fits)].to_owned();
    out.push('…');
    out
}

/// `at`, or the start of the grapheme cluster it falls inside, so that a cut
/// keeps a flag, an emoji sequence or a base and its marks whole.
fn grapheme_floor(text: &str, at: usize) -> usize {
    let mut cursor = unicode_segmentation::GraphemeCursor::new(at, text.len(), true);
    match cursor.is_boundary(text, 0) {
        Ok(false) => cursor.prev_boundary(text, 0).ok().flatten().unwrap_or(0),
        Ok(true) | Err(_) => at,
    }
}

/// An unread view's sentence.
///
/// Only that view's own load error may explain it, and the callers show that
/// first. The last global failure used to stand in here, so a Sessions pane
/// said "nothing has been read yet: still waiting on the last action" about
/// a refusal that belonged to another key.
fn no_answer_yet(app: &App, empty: &str) -> String {
    if app.requests_busy() {
        format!("{empty} — reading…")
    } else {
        format!("{empty} — r reads it")
    }
}

/// Groups hosts whose visible cells are identical. Host names stay in each
/// group's concrete member list, so folding never changes cursor identity or
/// the host an action receives.
fn fleet_groups<'a>(
    app: &App,
    visible: &[&'a spacedeck::telemetry::HostSample],
) -> Vec<Vec<&'a spacedeck::telemetry::HostSample>> {
    if app.fleet_unfolded {
        return visible.iter().map(|sample| vec![*sample]).collect();
    }

    let job_counts = host_job_counts(app);
    // Indexed by key, in first-seen order: a linear search per host made a
    // fleet of distinct rows quadratic on every draw.
    let mut groups: Vec<Vec<&'a spacedeck::telemetry::HostSample>> = Vec::new();
    let mut by_key: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    for sample in visible {
        let key = fleet_key_with_job_counts(app, sample, &job_counts);
        match by_key.entry(key) {
            std::collections::hash_map::Entry::Occupied(slot) => groups[*slot.get()].push(*sample),
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(groups.len());
                groups.push(vec![*sample]);
            }
        }
    }
    groups
}

/// The rendered cells that must match before two host rows can fold together.
#[cfg(test)]
fn fleet_key(app: &App, sample: &spacedeck::telemetry::HostSample) -> String {
    let job_counts = host_job_counts(app);
    fleet_key_with_job_counts(app, sample, &job_counts)
}

fn fleet_key_with_job_counts(
    app: &App,
    sample: &spacedeck::telemetry::HostSample,
    job_counts: &std::collections::BTreeMap<&str, usize>,
) -> String {
    let trend = app
        .trends
        .get(&sample.host)
        .map(|series| spacedeck::ring::sparkline(series))
        .unwrap_or_default();
    let trend = match app.idle_gpus.get(&sample.host) {
        Some(idle) => format!("{trend} idle:{idle}"),
        None => trend,
    };
    let free = if app.show_free {
        free_capacity_cell(app, sample)
    } else {
        String::new()
    };
    // Slots are configured capacity, not a telemetry reading. Keep them in
    // the fold key so two hosts with the same measured state do not hide a
    // different placement capability.
    let capability = sample.slots.to_string();
    // A partial or unread job listing cannot prove zero jobs on any host. The
    // unknown marker is deliberately distinct from a completed zero count.
    let jobs = fleet_job_count_with_counts(app, &sample.host, job_counts);
    format!(
        "{}\u{0}{}\u{0}{}\u{0}{}\u{0}{}\u{0}{}\u{0}{}\u{0}{}\u{0}{}\u{0}{}\u{0}{}",
        sample.reachable,
        sample
            .load
            .map_or_else(|| "-".to_owned(), |load| format!("{:.2}", load[0])),
        memory(sample),
        disk(sample),
        gpus(sample),
        trend,
        free,
        fleet_policy(app, sample).map_or_else(String::new, capacity_policy_key),
        job_support_label(sample.job_support),
        capability,
        jobs,
    )
}

/// Stable fold identity for the policy facts carried by a Fleet row.
fn capacity_policy_key(policy: &CapacityPolicy) -> String {
    let cards = policy
        .recovery
        .cards
        .iter()
        .map(|card| {
            format!(
                "{}:{}:{}",
                card.id,
                recovery_state_label(card.state),
                card.reasons.join("\u{1f}")
            )
        })
        .collect::<Vec<_>>()
        .join("\u{1e}");
    format!(
        "{}\u{0}{}\u{0}{}\u{0}{}\u{0}{}\u{0}{cards}",
        policy.configured,
        policy.effective,
        recovery_state_label(policy.recovery.state),
        policy.warning.as_deref().unwrap_or_default(),
        policy.recovery.error.as_deref().unwrap_or_default(),
    )
}

/// The four measured outcomes shown in the table and footer. `None` is an
/// explicit unknown outcome, so it must never fold with measured unsupported.
fn job_support_label(support: Option<JobSupport>) -> &'static str {
    match support {
        Some(JobSupport::Supported) => "supported",
        Some(JobSupport::Degraded) => "degraded",
        Some(JobSupport::Unsupported) => "unsupported",
        None => "unknown",
    }
}

/// Selects the policy with the freshest provenance available to the Fleet
/// view. A completed free-capacity read outranks the older Fleet sample.
fn fleet_policy<'a>(
    app: &'a App,
    sample: &'a spacedeck::telemetry::HostSample,
) -> Option<&'a CapacityPolicy> {
    app.free_slots
        .get(&sample.host)
        .and_then(|row| row.capacity_policy.as_ref())
        .or(sample.capacity_policy.as_deref())
}

/// Compact Fleet cell retaining effective capacity and recovery state.
fn free_capacity_cell(app: &App, sample: &spacedeck::telemetry::HostSample) -> String {
    let Some(row) = app.free_slots.get(&sample.host) else {
        return fleet_policy(app, sample).map_or_else(
            || "-".to_owned(),
            |policy| {
                format!(
                    "-/{} {}",
                    policy.effective,
                    recovery_state_label(policy.recovery.state)
                )
            },
        );
    };
    let Some(policy) = fleet_policy(app, sample) else {
        return row.free.to_string();
    };
    let warning = policy
        .warning
        .as_ref()
        .is_some_and(|warning| !warning.trim().is_empty());
    format!(
        "{}/{} {}{}",
        row.free,
        policy.effective,
        recovery_state_label(policy.recovery.state),
        if warning { " !" } else { "" }
    )
}

/// Precomputes job counts per host across all listed jobs for one draw pass.
fn host_job_counts(app: &App) -> std::collections::BTreeMap<&str, usize> {
    let mut counts = std::collections::BTreeMap::new();
    if app.jobs_loaded {
        for job in &app.jobs {
            *counts.entry(job.host.as_str()).or_default() += 1;
        }
    }
    counts
}

/// Formats the job count for one host using precomputed job counts.
fn fleet_job_count_with_counts(
    app: &App,
    host: &str,
    counts: &std::collections::BTreeMap<&str, usize>,
) -> String {
    if !app.jobs_loaded {
        return "unknown".to_owned();
    }
    let count = counts.get(host).copied().unwrap_or(0);
    if count == 0 && app.jobs_unreachable > 0 {
        "unknown".to_owned()
    } else {
        count.to_string()
    }
}

/// Counts the jobs known for one host without turning a partial listing into
/// a false zero. A host with returned rows has a known positive count; a host
/// with no rows is unknown while any host was unreachable.
#[cfg(test)]
fn fleet_job_count(app: &App, host: &str) -> String {
    let counts = host_job_counts(app);
    fleet_job_count_with_counts(app, host, &counts)
}

/// A selected host's measured jobs fact. The table carries this on wide
/// screens; the footer keeps it reachable when the phone layout drops columns.
fn fleet_selection_fact(app: &App) -> Option<String> {
    let visible = app.visible_hosts();
    let sample = visible.get(app.host_cursor)?;
    let mut fact = format!(
        "selected host {}: jobs {}",
        sample.host,
        job_support_label(sample.job_support)
    );
    if let Some(error) = sample
        .job_support_error
        .as_deref()
        .filter(|error| !error.trim().is_empty())
    {
        let _ = write!(fact, " — {error}");
    }
    if let Some(policy) = fleet_policy(app, sample) {
        let _ = write!(fact, " — {}", capacity_policy_summary(policy));
    }
    Some(fact)
}

/// A selected job's liveness diagnostic. It lives in the status/footer line
/// so a narrow Jobs table cannot hide it when optional columns fall away.
fn job_selection_fact(app: &App) -> Option<String> {
    let job = app.selected_job()?;
    let error = job
        .liveness_error
        .as_deref()
        .filter(|error| !error.trim().is_empty())?;
    Some(format!("selected job {}: liveness error {error}", job.id))
}

fn append_selection_fact(spans: &mut Vec<Span<'static>>, fact: Option<String>, color: Color) {
    if let Some(fact) = fact {
        spans.push(Span::styled(
            format!("  |  {fact}"),
            Style::default().fg(color),
        ));
    }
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

fn disk(sample: &spacedeck::telemetry::HostSample) -> String {
    match (sample.disk_total_kb, sample.disk_available_kb) {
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
        // A GPU-less host is a first-class member of a fleet, not an error;
        // a host whose GPU query failed established neither.
        return if sample.gpu_processes_error.is_some() {
            "?".to_owned()
        } else {
            "-".to_owned()
        };
    }
    let cards = sample
        .gpus
        .iter()
        .map(|gpu| {
            let memory = format_gpu_memory(gpu);
            let utilization = if gpu.utilization_unknown {
                "?".to_owned()
            } else {
                gpu.utilization_pct.to_string()
            };
            let temperature = if gpu.temperature_unknown {
                "?".to_owned()
            } else {
                gpu.temperature_c.to_string()
            };
            format!("{utilization}% {memory} {temperature}C")
        })
        .collect::<Vec<_>>()
        .join(" ");
    if sample.gpu_processes_error.is_some() {
        format!("{cards} proc:?")
    } else if sample.gpu_processes == 0 {
        cards
    } else {
        format!("{cards} proc:{}", sample.gpu_processes)
    }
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
    let area = draw_jobs_retention_warning(frame, area, app);
    let palette = Palette::of(app);
    let visible = app.visible_jobs();
    let hint = "enter: logs  d: detail  c: cancel  n: submit  ?: keys";
    if visible.is_empty() {
        // A job that has finished has left the active index, so somebody who
        // just watched a drain succeed is told "no jobs" about the very thing
        // they ran. The empty answer has to say what it did not look at —
        // including the hosts it could not ask.
        let message = if let Some(error) = app.load_errors.get(&View::Jobs) {
            format!("could not list jobs: {error}")
        } else if !app.jobs_loaded {
            no_answer_yet(app, "no job listing yet")
        } else if !app.filter.is_empty() {
            "nothing matches this filter — esc clears it".to_owned()
        } else {
            listing_gap(
                if app.jobs_all {
                    "no jobs — n submits a manifest"
                } else {
                    "no active jobs — a includes the finished ones, n submits a manifest"
                },
                "job",
                app.jobs_unreachable,
            )
        };
        frame.render_widget(
            placeholder_titled(&title_for("Jobs", app, hint), &message),
            area,
        );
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
            job.gang.clone().unwrap_or_else(|| "-".to_owned()),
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
            Constraint::Length(16),
        ],
    )
    .header(
        Row::new(vec![
            "job", "host", "status", "age", "tag", "manifest", "gang",
        ])
        .style(header()),
    )
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(title_for("Jobs", app, hint)),
    );
    frame.render_widget(table, area);
}

/// Gives best-effort retention failures their own bounded strip above the
/// listing. A failed refresh leaves the last successful warning in `App`, so
/// name that evidence explicitly instead of making it look current.
fn draw_jobs_retention_warning(frame: &mut Frame, area: Rect, app: &App) -> Rect {
    const HOST_LIMIT: usize = 2;
    const HOST_CHARS: usize = 24;
    const WARNING_ROWS: u16 = 4;

    if app.jobs_retention_warnings.is_empty() || area.height == 0 {
        return area;
    }

    // Keep both the rendered text and the reserved height bounded even when
    // the backend reports an untrusted hostname or an enormous warning list.
    let mut hosts = app
        .jobs_retention_warnings
        .iter()
        .take(HOST_LIMIT)
        .map(|host| bounded_warning_host(host, HOST_CHARS))
        .collect::<Vec<_>>();
    if app.jobs_retention_warnings.len() > HOST_LIMIT {
        hosts.push(format!(
            "+{} more",
            app.jobs_retention_warnings.len() - HOST_LIMIT
        ));
    }

    let stale = app.load_errors.contains_key(&View::Jobs);
    let label = if stale {
        "retention warning (stale; last successful listing)"
    } else {
        "retention warning"
    };
    let text = format!("{label}: prune did not finish on {}", hosts.join(", "));
    let width = usize::from(area.width.max(1));
    let needed = u16::try_from(wrapped_warning_lines(&text, width)).unwrap_or(WARNING_ROWS);
    let rows = needed.clamp(1, WARNING_ROWS).min(area.height);
    frame.render_widget(
        Paragraph::new(text)
            .style(Style::default().fg(Palette::of(app).warn))
            .wrap(Wrap { trim: true }),
        Rect {
            height: rows,
            ..area
        },
    );

    let remaining = area.height.saturating_sub(rows);
    Rect {
        y: area.y.saturating_add(rows),
        height: remaining,
        ..area
    }
}

fn wrapped_warning_lines(text: &str, width: usize) -> usize {
    let mut lines = 1;
    let mut column = 0;
    for word in text.split_whitespace() {
        let word_width = word.len();
        if column > 0 && column + 1 + word_width > width {
            lines += 1;
            column = 0;
        }
        if word_width > width {
            lines += word_width.div_ceil(width).saturating_sub(1);
            column = word_width % width;
        } else {
            if column > 0 {
                column += 1;
            }
            column += word_width;
        }
    }
    lines
}

/// Host labels are backend input; keep them printable, ASCII and short before
/// using them in the terminal layout.
fn bounded_warning_host(host: &str, limit: usize) -> String {
    let chars = host.chars();
    let mut label = chars
        .clone()
        .take(limit)
        .map(|character| {
            if character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.' | ':' | '@')
            {
                character
            } else {
                '?'
            }
        })
        .collect::<String>();
    if chars.count() > limit {
        label.push_str("...");
    }
    if label.is_empty() {
        "?".to_owned()
    } else {
        label
    }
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
    let hint = "enter: peek  d: detail  a: attach  ?: keys";
    if visible.is_empty() {
        let message = if let Some(error) = app.load_errors.get(&View::Sessions) {
            format!("could not list sessions: {error}")
        } else if !app.sessions_loaded {
            no_answer_yet(app, "no session listing yet")
        } else if !app.filter.is_empty() {
            // Said with the filter, because `S` on a host sets one and a
            // placeholder without a title used to hide that it had.
            listing_gap(
                &format!(
                    "no terminal session matches /{} — esc clears it",
                    app.filter
                ),
                "session",
                app.sessions_unreachable,
            )
        } else {
            listing_gap(
                "no terminal sessions on this fleet",
                "session",
                app.sessions_unreachable,
            )
        };
        frame.render_widget(
            placeholder_titled(&title_for("Sessions", app, hint), &message),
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
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(title_for("Sessions", app, hint)),
    );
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
            Constraint::Length(7),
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
            title.push_str(" — f: follow  n: next  g/G: start/end  E: editor");
            title
        }
        None => "Logs".to_owned(),
    };
    // The tail, not the head: a follower wants the newest lines, and a
    // multi-megabyte log rendered from byte zero shows the start of a run
    // nobody is watching any more.
    //
    // Only the shown lines are read. The buffer keeps a line index and caches
    // search hits, so a redraw with nothing new does no work proportional to
    // the log, however long the job has been writing it.
    let height = usize::from(area.height.saturating_sub(2)).max(1);
    let log = &app.log_text;
    let shown: Vec<&str> = if app.log_search.is_empty() {
        let total = log.line_count();
        let start = if app.follow {
            total.saturating_sub(height)
        } else {
            app.log_cursor
                .min(total.saturating_sub(1))
                .saturating_sub(height.saturating_sub(1))
        };
        (start..start.saturating_add(height).min(total))
            .filter_map(|index| log.line(index))
            .collect()
    } else {
        // Search navigation stores source-line positions, so a match remains
        // stable when the same text occurs in several lines.
        log.with_matches(&app.log_search, |hits| {
            let start = if app.follow {
                hits.len().saturating_sub(height)
            } else {
                // Hits ascend, so the cursor's hit is a binary search; a
                // cursor on no hit shows the first ones.
                let selected = hits.binary_search(&app.log_cursor).unwrap_or(0);
                selected.saturating_sub(height.saturating_sub(1))
            };
            hits.get(start..start.saturating_add(height).min(hits.len()))
                .unwrap_or_default()
                .iter()
                .filter_map(|index| log.line(*index))
                .collect()
        })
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
    if areas[2].height == 0 {
        return;
    }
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
        Paragraph::new(display_run_environment(
            app.face,
            &text(RunField::Env, &app.run_env),
        ))
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(if app.face == Face::Browser {
                    "env NAME=value"
                } else {
                    "env names"
                })
                .border_style(focus(RunField::Env)),
        ),
        extras[1],
    );
}

/// The Run view's field rows and results area, in that order.
fn run_areas(area: Rect, app: &App) -> Vec<Rect> {
    // On a short screen the empty cwd and env row goes, and hosts and command
    // share one row, so the results still get rows. At 40x15 the form used to
    // take the whole view and the answer to the run had no row to land in.
    let compact = area.height < 14
        && app.run_cwd.is_empty()
        && app.run_env.is_empty()
        && !matches!(app.run_field, RunField::Cwd | RunField::Env);
    if compact {
        let rows = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Length(3), Constraint::Min(1)])
            .split(area);
        let fields = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(35), Constraint::Percentage(65)])
            .split(rows[0]);
        vec![
            fields[0],
            fields[1],
            Rect {
                height: 0,
                ..rows[0]
            },
            rows[1],
        ]
    } else {
        Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Length(3),
                Constraint::Length(3),
                Constraint::Length(3),
                Constraint::Min(1),
            ])
            .split(area)
            .to_vec()
    }
}

fn draw_run(frame: &mut Frame, area: Rect, app: &App) {
    let palette = Palette::of(app);
    let areas = run_areas(area, app);
    draw_run_fields(frame, &areas, app);

    // A marked row becomes a comparison, which is the question fleet exec
    // exists to answer: why is this host different from the rest. One mark
    // diffs against the majority answer; two diff against each other.
    if !app.diff_marks.is_empty() && !app.run_results.is_empty() {
        draw_diff(frame, areas[3], app);
        return;
    }
    if app.run_results.is_empty() {
        frame.render_widget(
            placeholder("no results yet — i types a command, enter runs it, : run also works"),
            areas[3],
        );
        return;
    }
    // Table's block and header consume three rows; only the remaining rows can
    // reach the backend, and no output cell is wider than the pane. Bound row
    // construction and output formatting by that window instead of
    // walking every retained answer on every frame.
    let visible_rows = usize::from(areas[3].height.saturating_sub(3));
    let output_cols = usize::from(areas[3].width);
    let window: Vec<_> =
        visible_run_rows(&app.run_results, visible_rows, app.result_cursor).collect();
    let rows: Vec<Row> = window
        .iter()
        .copied()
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
            // A host that never ran has no exit code and no output, which a
            // `-` and an empty cell drew as "finished, printed nothing". Its
            // outcome class goes where the exit code would be, and its reason
            // where the output would be.
            let outcome = app.row_outcome(result);
            let exit = match (result.exit, outcome) {
                (Some(code), _) => code.to_string(),
                (None, Some(outcome)) => crate::app::status_word(outcome.status).to_owned(),
                (None, None) => "-".to_owned(),
            };
            let spans = run_output_spans(&result.output, output_cols);
            let output = match outcome.and_then(|outcome| outcome.error.as_deref()) {
                Some(error) if spans.is_empty() => Cell::from(Line::from(error)),
                _ => Cell::from(Line::from(spans)),
            };
            let row = Row::new(vec![
                Cell::from(format!("{mark}{}", result.hosts)),
                Cell::from(exit),
                output,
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
            Constraint::Length(
                u16::try_from(
                    window
                        .iter()
                        .map(|(_, row)| {
                            unicode_width::UnicodeWidthStr::width(row.hosts.as_str()) + 1
                        })
                        .max()
                        .unwrap_or(6)
                        .clamp(6, 24),
                )
                .unwrap_or(24),
            ),
            Constraint::Length(11),
            Constraint::Min(10),
        ],
    )
    // Folded: ten identical Queue answers are one row and a rangeset, which is
    // what keeps the view readable as the fleet grows.
    .header(Row::new(vec!["hosts", "exit", "output"]).style(header()))
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title("Results — d: detail  o: open output  D: mark for diff  !: rerun"),
    );
    frame.render_widget(table, areas[3]);
}

/// The rows a results pane of `visible_rows` rows shows, with their indices:
/// from the top until the cursor would fall below the pane, then scrolled so
/// that the cursor row is the last one shown.
fn visible_run_rows(
    rows: &[crate::ops::RunRow],
    visible_rows: usize,
    cursor: usize,
) -> impl Iterator<Item = (usize, &crate::ops::RunRow)> {
    let offset = cursor.saturating_sub(visible_rows.saturating_sub(1));
    rows.iter().enumerate().skip(offset).take(visible_rows)
}

/// At most `max_cols` terminal columns of run output on one line, newlines
/// shown as the table's marker.
///
/// Counted in display columns, as [`ellipsis`] counts them: a wide character
/// takes two, and the cut falls on a grapheme boundary, so a combining mark
/// stays with its character and a flag stays whole.
/// Whitespace is held back until something visible follows it, so trailing
/// blank lines draw nothing without being scanned; whitespace that alone
/// fills the rest of the pane is drawn and clipped, since nothing after it
/// could show. The spans borrow the retained answer, and the walk stops at the
/// pane's width, so a large answer costs no more than a small one.
fn run_output_spans(output: &str, max_cols: usize) -> Vec<Span<'_>> {
    use unicode_width::UnicodeWidthChar as _;
    const MARKER: &str = " ⏎ ";
    const MARKER_COLS: usize = 3;
    let mut left = max_cols;
    // Zero-width characters take no columns, so the walk is bounded in
    // characters as well.
    let mut visits = max_cols.saturating_mul(8).saturating_add(8);
    // Where the held whitespace starts, and the columns it would take.
    let mut held: Option<(usize, usize)> = None;
    let mut end = output.len();
    for (at, c) in output.char_indices() {
        if visits == 0 {
            end = at;
            break;
        }
        visits -= 1;
        let cols = if c == '\n' {
            MARKER_COLS
        } else {
            c.width().unwrap_or(0)
        };
        if c.is_whitespace() {
            let (_, held_cols) = held.get_or_insert((at, 0));
            *held_cols += cols;
            if *held_cols > left {
                held = None;
                end = at + c.len_utf8();
                break;
            }
        } else {
            if let Some((_, held_cols)) = held.take() {
                left -= held_cols;
            }
            if cols > left {
                end = at;
                break;
            }
            left -= cols;
        }
    }
    if let Some((from, _)) = held {
        end = from;
    }
    let end = grapheme_floor(output, end);
    let mut spans = Vec::new();
    for (index, part) in output[..end].split('\n').enumerate() {
        if index > 0 {
            spans.push(Span::raw(MARKER));
        }
        if !part.is_empty() {
            spans.push(Span::raw(part));
        }
    }
    spans
}

fn visible_diff_lines(text: &str, visible_lines: usize) -> impl Iterator<Item = &str> {
    text.lines().take(visible_lines)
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
    app.with_diff(from, to, |text, hunks| {
        let visible_lines = usize::from(area.height.saturating_sub(2));
        let lines: Vec<Line> = visible_diff_lines(text, visible_lines)
            .map(|line| {
                let style = match line.as_bytes().first() {
                    Some(b'+') => Style::default().fg(palette.good),
                    Some(b'-') => Style::default().fg(palette.bad),
                    Some(b'@') => Style::default().fg(palette.accent),
                    _ => Style::default(),
                };
                Line::from(Span::styled(line, style))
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
    });
}

/// How many hosts a folded label names.
fn host_count(label: &str) -> usize {
    spacedeck::hostset::expand_rangeset(label).map_or(1, |hosts| hosts.len())
}

fn draw_sync(frame: &mut Frame, area: Rect, app: &App) {
    if app.profiles.is_empty() {
        // A profiles read that failed is not an empty configuration: say it
        // could not be read, as the other empty panes do.
        let message = app.load_errors.get(&View::Sync).map_or_else(
            || "no sync profiles configured; add [sync.<name>] blocks".to_owned(),
            |error| format!("could not read sync profiles: {error}"),
        );
        frame.render_widget(placeholder(&message), area);
        return;
    }
    let rows: Vec<Row> = app
        .profiles
        .iter()
        .enumerate()
        .map(|(index, profile)| {
            let mut state = app
                .sync_state
                .get(&profile.name)
                .cloned()
                .unwrap_or_else(|| "idle".to_owned());
            if app
                .selected_profile()
                .is_some_and(|selected| selected.name == profile.name)
            {
                if let Some(event) = app.watch_events.last() {
                    state = format!("{state}: {}", event.text);
                }
                if app.watch_dropped_events > 0 {
                    let _ = write!(
                        state,
                        " ({} older event(s) dropped)",
                        app.watch_dropped_events
                    );
                }
            }
            let row = Row::new(vec![
                profile.name.clone(),
                profile.direction.clone(),
                profile.host_set.clone(),
                state,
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
            Constraint::Length(9),
            Constraint::Length(20),
            Constraint::Min(10),
        ],
    )
    .header(Row::new(vec!["profile", "direction", "hosts", "state"]).style(header()))
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title("Sync — enter: plan, then y to run  d: last run  o: narrow  w: watch"),
    );
    frame.render_widget(table, area);
}

/// The status line's text as it would be drawn at `width`, for tests and for
/// a face that wants the words without a frame.
#[must_use]
pub fn status_line_text(app: &App, width: usize) -> String {
    status_line(app, width)
        .spans
        .iter()
        .map(|span| span.content.as_ref())
        .collect()
}

/// Drops empty spans and the separators they leave behind.
fn tidy_separators(spans: &mut Vec<Span<'static>>) {
    // An empty status (just after a view switch, or while typing) leaves no
    // doubled or dangling separator.
    spans.retain(|span| !span.content.is_empty());
    for index in 0..spans.len() {
        let next_leads = spans
            .get(index + 1)
            .is_none_or(|next| next.content.starts_with("  |  "));
        if next_leads && let Some(rest) = spans[index].content.strip_suffix("  |  ") {
            spans[index].content = rest.to_owned().into();
        }
    }
    // A busy marker with no status beside it reads "…", not "…   |".
    let lead = usize::from(spans.first().is_some_and(|span| span.content.trim() == "…"));
    if let Some(first) = spans.get_mut(lead)
        && let Some(rest) = first.content.strip_prefix("  |  ")
    {
        first.content = if lead == 1 {
            format!("  {rest}")
        } else {
            rest.to_owned()
        }
        .into();
    }
}

/// The status line, as one line of spans the frame wraps to its width.
///
/// Order is what the next keystroke needs first: while a field has focus the
/// prompt and what has been typed lead, because a long status message used to
/// push the typed `:` text off an 80-column screen; otherwise a kept failure
/// leads, then whatever the last answer said.
fn status_line(app: &App, width: usize) -> Line<'static> {
    let palette = Palette::of(app);
    let marker = if app.requests_busy() { "… " } else { "" };
    let mode = match app.input.as_ref().map(|i| &i.kind) {
        Some(InputKind::Filter) => "/",
        Some(InputKind::Command) => ":",
        Some(InputKind::LogSearch) => "search:",
        Some(InputKind::Run(_)) => "field:",
        Some(InputKind::SyncOn) => "--on:",
        Some(InputKind::SubmitToken) => "token:",
        Some(InputKind::SubmitText) => "manifest:",
        None => "",
    };
    let mut spans = Vec::new();
    if let Some(input) = &app.input {
        let buffer = match &input.kind {
            InputKind::Run(RunField::Env) => display_run_environment(app.face, &input.buffer),
            _ => input.buffer.clone(),
        };
        // A newline typed into inline TOML is shown, not swallowed.
        spans.push(Span::styled(
            format!("{mode}{}▏", buffer.replace('\n', "⏎")),
            Style::default().fg(palette.warn),
        ));
        spans.push(Span::styled(
            if input.kind == InputKind::SubmitText {
                "  enter: new line  esc: done  |  "
            } else {
                "  esc: leave the field  |  "
            },
            Style::default().fg(palette.quiet),
        ));
    }
    if let Some(failure) = app.failure.as_deref() {
        spans.push(Span::styled(
            format!("{marker}{failure}"),
            Style::default().fg(palette.warn),
        ));
        if !app.status.is_empty() && app.status != failure {
            spans.push(Span::styled(
                format!("  |  now: {}", app.status),
                Style::default().fg(palette.accent),
            ));
        }
    } else {
        let tone = if app.alarm {
            palette.warn
        } else {
            palette.accent
        };
        spans.push(Span::styled(
            format!("{marker}{}", app.status),
            Style::default().fg(tone),
        ));
    }
    // Refreshes pause while a field has focus or an overlay is up (a
    // watched peek excepted), so no countdown is shown then: one frozen at
    // `0s` read as a refresh that never came.
    let paused = app.input.is_some()
        || !(matches!(app.overlay, Overlay::None)
            || (app.view == View::Sessions
                && app.repeek
                && matches!(app.overlay, Overlay::Detail { .. })));
    if app.view_refreshes() && !paused {
        match app.refresh_countdown_secs() {
            // A countdown frozen at zero while the sweep is still out is the
            // countdown lying; say what is actually happening.
            Some(0) if app.requests_busy() => spans.push(Span::styled(
                "  |  refreshing…",
                Style::default().fg(palette.quiet),
            )),
            Some(seconds) => spans.push(Span::styled(
                format!("  |  refresh in {seconds}s"),
                Style::default().fg(palette.quiet),
            )),
            None => {}
        }
    }
    if app.input.is_none() {
        if app.view == View::Fleet {
            append_selection_fact(&mut spans, fleet_selection_fact(app), palette.accent);
        }
        if app.view == View::Jobs {
            append_selection_fact(&mut spans, job_selection_fact(app), palette.warn);
        }
        // The full reminder when it fits on the line; otherwise the two keys
        // that lead to everything else, so an ordinary status does not take
        // a second row just to repeat the help.
        let used: usize = spans.iter().map(Span::width).sum();
        // A browser tab has nothing to quit, so its footer never offers `q`.
        let browser = app.face == crate::app::Face::Browser;
        let full = match (
            matches!(app.view, View::Run | View::Sync | View::Config),
            browser,
        ) {
            (true, false) => "  |  ?: keys  :: command  tab: view  q: quit",
            (false, false) => "  |  ?: keys  /: filter  :: command  tab: view  q: quit",
            (true, true) => "  |  ?: keys  :: command  tab: view",
            (false, true) => "  |  ?: keys  /: filter  :: command  tab: view",
        };
        let hint = if used + full.chars().count() <= width {
            full
        } else if browser {
            "  |  ?: keys"
        } else {
            "  |  ?: keys  q: quit"
        };
        spans.push(Span::styled(hint, Style::default().fg(palette.quiet)));
    }
    tidy_separators(&mut spans);
    Line::from(spans)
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
    Paragraph::new(text)
        .wrap(Wrap { trim: false })
        .block(Block::default().borders(Borders::ALL))
}

/// A placeholder that keeps its view's title, so the filter and the keys stay
/// on screen when the table is empty.
fn placeholder_titled(title: &str, text: &str) -> Paragraph<'static> {
    Paragraph::new(text.to_owned())
        .wrap(Wrap { trim: false })
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(title.to_owned()),
        )
}

/// An empty listing's sentence, qualified by the hosts that were not asked.
///
/// "No active jobs" over a fleet where every host is down is a claim about
/// hosts that said nothing; what is true is that nobody answered.
fn listing_gap(empty: &str, noun: &str, unreachable: usize) -> String {
    if unreachable == 0 {
        empty.to_owned()
    } else {
        format!(
            "no {noun} listed, but {unreachable} host(s) did not answer, so any {noun}s \
             there are not shown"
        )
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use spacedeck::telemetry::{GpuSample, HostSample};

    use super::*;
    use crate::app::App;
    use crate::ops::{JobDetail, JobListing, JobRow, Listing, RunRow, SyncRow};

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

    /// Counts rendered fleet rows by their state cell.
    fn fleet_rows(screen: &str) -> usize {
        screen
            .lines()
            .filter(|line| {
                line.split_whitespace()
                    .any(|cell| matches!(cell, "up" | "unreachable"))
            })
            .count()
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
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
            reserve: None,
            identity: None,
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

    fn job_support(
        mut sample: HostSample,
        support: Option<spacedeck::capability::JobSupport>,
        error: Option<&str>,
    ) -> HostSample {
        sample.job_support = support;
        sample.job_support_error = error.map(str::to_owned);
        sample
    }

    fn job(id: &str, status: spacedeck::job::JobStatus) -> JobRow {
        JobRow {
            id: id.to_owned(),
            run_id: None,
            host: "edge".to_owned(),
            tag: Some("ppo-s0".to_owned()),
            manifest: Some("sweep".to_owned()),
            gang: None,
            status,
            liveness_error: None,
        }
    }

    #[test]
    fn selected_job_liveness_error_is_visible_at_wide_and_narrow_widths() {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.absorb_jobs(vec![JobRow {
            id: "sd-liveness".to_owned(),
            run_id: None,
            host: "edge".to_owned(),
            tag: None,
            manifest: Some("uncertain".to_owned()),
            gang: None,
            status: spacedeck::job::JobStatus::Running,
            liveness_error: Some("process_group_liveness_unknown".to_owned()),
        }]);
        for width in [110, 40] {
            let rendered = screen_sized(&app, width, 20);
            let flat = rendered.split_whitespace().collect::<Vec<_>>().join(" ");
            assert!(
                flat.contains(
                    "selected job sd-liveness: liveness error process_group_liveness_unknown"
                ),
                "diagnostic disappeared at {width} columns: {rendered}"
            );
            assert_eq!(
                app.selected_job()
                    .map(|job| job.status.to_string())
                    .as_deref(),
                Some("running"),
                "status changed at {width}: {rendered}"
            );
        }
    }

    #[test]
    fn jobs_retention_warning_shows_with_rows_and_stays_distinct_from_other_diagnostics() {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.absorb_jobs_with_diagnostics(JobListing {
            listing: Listing {
                rows: vec![JobRow {
                    id: "sd-readable".to_owned(),
                    run_id: None,
                    host: "worker-1".to_owned(),
                    tag: None,
                    manifest: Some("sweep".to_owned()),
                    gang: None,
                    status: spacedeck::job::JobStatus::Running,
                    liveness_error: Some("process_group_liveness_unknown".to_owned()),
                }],
                unreachable: 2,
            },
            retention_warnings: vec!["retention-host".to_owned()],
        });
        app.status = "1 job(s), 1 active — 2 host(s) unreachable, not counted".to_owned();

        for width in [110, 40] {
            let rendered = screen_sized(&app, width, 20);
            if std::env::var_os("SPACEDECK_PRINT_FRAMES").is_some() {
                println!("jobs retention warning {width}x20\n{rendered}\n");
            }
            let flat = rendered.split_whitespace().collect::<Vec<_>>().join(" ");
            assert!(
                flat.contains("retention warning: prune did not finish on retention-host"),
                "{rendered}"
            );
            assert!(
                rendered.contains("sd-readable"),
                "readable row disappeared at {width}: {rendered}"
            );
            assert!(
                flat.contains("2 host(s) unreachable"),
                "unreachable count disappeared at {width}: {rendered}"
            );
            assert!(
                rendered.contains("process_group_liveness_unknown"),
                "job diagnostic disappeared at {width}: {rendered}"
            );
        }
    }

    #[test]
    fn jobs_retention_warning_survives_empty_and_filter_empty_states() {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.absorb_jobs_with_diagnostics(JobListing {
            listing: Listing {
                rows: vec![job("sd-other", spacedeck::job::JobStatus::Running)],
                unreachable: 1,
            },
            retention_warnings: vec!["retention-host".to_owned()],
        });
        app.filter = "no-match".to_owned();

        let filtered = screen_sized(&app, 110, 20);
        if std::env::var_os("SPACEDECK_PRINT_FRAMES").is_some() {
            println!("jobs retention filter-empty 110x20\n{filtered}\n");
        }
        assert!(filtered.contains("retention warning"), "{filtered}");
        assert!(filtered.contains("retention-host"), "{filtered}");
        assert!(
            filtered.contains("nothing matches this filter"),
            "{filtered}"
        );

        app.filter.clear();
        app.absorb_jobs_with_diagnostics(JobListing {
            listing: Listing {
                rows: Vec::new(),
                unreachable: 1,
            },
            retention_warnings: vec!["retention-host".to_owned()],
        });
        let empty = screen_sized(&app, 110, 20);
        if std::env::var_os("SPACEDECK_PRINT_FRAMES").is_some() {
            println!("jobs retention empty 110x20\n{empty}\n");
        }
        assert!(empty.contains("retention warning"), "{empty}");
        assert!(empty.contains("retention-host"), "{empty}");
        assert!(empty.contains("1 host(s) did not answer"), "{empty}");
    }

    #[test]
    fn stale_jobs_retention_warning_is_labeled_and_hostname_output_is_bounded() {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.absorb_jobs_with_diagnostics(JobListing {
            listing: Listing::complete(Vec::new()),
            retention_warnings: vec![
                format!("{}\nforged terminal line", "a".repeat(4096)),
                "second-host".to_owned(),
                "third-host".to_owned(),
            ],
        });
        app.load_errors
            .insert(View::Jobs, "connection refused".to_owned());

        for (width, height) in [(110, 20), (40, 20)] {
            let rendered = screen_sized(&app, width, height);
            if std::env::var_os("SPACEDECK_PRINT_FRAMES").is_some() {
                println!("jobs retention stale {width}x{height}\n{rendered}\n");
            }
            let flat = rendered.split_whitespace().collect::<Vec<_>>().join(" ");
            assert!(
                flat.contains("last successful listing"),
                "stale label disappeared at {width}x{height}: {rendered}"
            );
            assert!(
                rendered.contains(&format!("{}...", "a".repeat(24))),
                "bounded host prefix disappeared at {width}x{height}: {rendered}"
            );
            assert!(
                !rendered.contains("forged terminal line"),
                "hostname injected a new line at {width}x{height}: {rendered}"
            );
            assert!(
                !rendered.contains(&"a".repeat(25)),
                "hostname was not truncated at {width}x{height}: {rendered}"
            );
            assert!(
                flat.contains("+1 more"),
                "omitted host count disappeared at {width}x{height}: {rendered}"
            );
        }
        assert_eq!(screen_sized(&app, 8, 6).lines().count(), 6);
    }

    #[test]
    fn selected_job_detail_liveness_error_is_visible_at_wide_and_narrow_widths() {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        let run_id = "9".repeat(64);
        app.show_job_detail(&JobDetail {
            id: "sd-liveness".to_owned(),
            run_id: Some(run_id.clone()),
            host: "edge".to_owned(),
            status: "running".to_owned(),
            liveness_error: Some("missing_process_group_id".to_owned()),
            ..JobDetail::default()
        });
        for width in [110, 40] {
            let rendered = screen_sized(&app, width, 20);
            assert!(
                rendered.contains("liveness error")
                    && rendered.contains("missing_process_group_id"),
                "detail diagnostic disappeared at {width} columns: {rendered}"
            );
            assert!(
                rendered.contains(&run_id[..24]),
                "run identity disappeared at {width} columns: {rendered}"
            );
            let Overlay::Detail { body, .. } = &app.overlay else {
                panic!("detail overlay disappeared at {width}: {rendered}");
            };
            assert!(
                body.iter().any(|line| line == "status      running"),
                "status changed at {width}: {rendered}"
            );
        }
    }

    #[test]
    fn ambiguous_resume_refusal_keeps_action_and_candidate_ids_visible_when_wrapped() {
        let run_ids =
            ['a', 'b', 'c', 'd', 'e', 'f', '0', '1'].map(|digit| digit.to_string().repeat(64));
        let refusal = format!(
            "ambiguous run; use resume sweep --run-id ID\ncandidate IDs:\n{}",
            run_ids.join("\n")
        );
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.fail(refusal.clone());
        app.show_detail(
            "resume refused".to_owned(),
            refusal.lines().map(ToOwned::to_owned).collect(),
        );

        for width in [110, 40] {
            app.help_scroll = 0;
            let mut visible = String::new();
            for _ in 0..3 {
                let rendered = screen_sized(&app, width, 20);
                visible.push_str(&rendered);
                app.on_key(crate::app::Key::Char('d'));
            }
            if width >= 110 {
                assert!(visible.contains("resume sweep --run-id ID"), "{visible}");
            } else {
                // The instruction wraps at the word boundary on a 40-column
                // terminal. Check both visible parts instead of requiring an
                // unwrapped phrase in the captured rows.
                assert!(visible.contains("resume sweep"), "{visible}");
                assert!(visible.contains("--run-id ID"), "{visible}");
            }
            for id in &run_ids {
                if width >= 110 {
                    assert!(
                        visible.contains(id),
                        "candidate {id} disappeared: {visible}"
                    );
                } else {
                    assert!(
                        visible.contains(&id[..36]) && visible.contains(&id[36..]),
                        "candidate {id} disappeared across scroll pages: {visible}"
                    );
                }
            }
        }
    }

    #[test]
    fn run_render_uses_only_visible_rows_and_borrows_retained_output() {
        let mut app = App::new(Vec::new());
        app.view = View::Run;
        app.run_results = (0..10_000)
            .map(|index| RunRow {
                hosts: format!("host{index}"),
                exit: Some(0),
                output: if index == 0 {
                    "first\nsecond\n".to_owned()
                } else {
                    format!("retained output {index}: {}", "x".repeat(1024))
                },
            })
            .collect();

        let window = visible_run_rows(&app.run_results, 3, 0).collect::<Vec<_>>();
        assert_eq!(
            window.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
            [0, 1, 2]
        );
        // The window follows the cursor once it passes the last visible row.
        let window = visible_run_rows(&app.run_results, 3, 9_999).collect::<Vec<_>>();
        assert_eq!(
            window.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
            [9_997, 9_998, 9_999]
        );
        let source = &app.run_results[0].output;
        let first = source.split('\n').next().unwrap();
        let borrowed = run_output_spans(source, 100);
        assert!(borrowed.iter().any(|span| {
            span.content.as_ref().as_ptr() == first.as_ptr()
                && span.content.as_ref().len() == first.len()
        }));
        // Output is cut at the pane width, on a character boundary.
        let long = format!("é{}", "x".repeat(1 << 20));
        let cut = run_output_spans(&long, 5);
        assert_eq!(
            cut.iter()
                .map(|span| span.content.as_ref())
                .collect::<String>(),
            "éxxxx"
        );
        let lines = "a\nb\nc".repeat(1 << 16);
        assert!(run_output_spans(&lines, 8).len() <= 8);
        // Cut by display columns: a wide character takes two, and a
        // combining mark stays with its character.
        let text = |spans: Vec<Span<'_>>| {
            spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        };
        assert_eq!(text(run_output_spans("甲乙丙", 5)), "甲乙");
        assert_eq!(text(run_output_spans("e\u{301}xyz", 1)), "e\u{301}");
        // A cut inside a grapheme cluster backs off to its start.
        assert_eq!(text(run_output_spans("x\u{1F1F1}\u{1F1FA}y", 2)), "x");
        // Trailing whitespace draws nothing; inner whitespace stays.
        assert_eq!(text(run_output_spans("a\n \n\n", 80)), "a");
        assert_eq!(text(run_output_spans("a\n b", 80)), "a ⏎  b");
        assert!(run_output_spans(" \n\t\n", 80).is_empty());
        // Neither a whitespace tail nor a run of zero-width marks is walked
        // past the pane.
        let tail = format!("a{}", "\n".repeat(1 << 20));
        assert!(run_output_spans(&tail, 8).len() <= 8);
        let marks = format!("a{}", "\u{301}".repeat(1 << 20));
        assert!(text(run_output_spans(&marks, 8)).chars().count() <= 8 * 8 + 8);
        let diff_text = (0..10_000).map(|_| "line\n").collect::<String>();
        assert_eq!(visible_diff_lines(&diff_text, 3).count(), 3);

        let rendered = screen_sized(&app, 100, 12);
        assert!(rendered.contains("first ⏎ second"), "{rendered}");
        assert!(rendered.contains("host1"), "{rendered}");
        assert!(!rendered.contains("host2"), "{rendered}");
        app.result_cursor = 9_999;
        let rendered = screen_sized(&app, 100, 12);
        assert!(rendered.contains("host9999"), "{rendered}");
        assert!(!rendered.contains("host1 "), "{rendered}");

        let mut diff_app = App::new(Vec::new());
        diff_app.view = View::Run;
        diff_app.run_results = vec![
            RunRow {
                hosts: "before".to_owned(),
                exit: Some(0),
                output: "before line\nshared\n".to_owned(),
            },
            RunRow {
                hosts: "after".to_owned(),
                exit: Some(0),
                output: "after line\nshared\n".to_owned(),
            },
        ];
        diff_app.diff_marks = vec![0, 1];
        let diff_rendered = screen_sized(&diff_app, 100, 16);
        assert!(diff_rendered.contains("-before line"), "{diff_rendered}");
        assert!(diff_rendered.contains("+after line"), "{diff_rendered}");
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
        app.log_text = (0..500)
            .fold(String::new(), |mut acc, n| {
                use std::fmt::Write as _;
                let _ = writeln!(acc, "line {n}");
                acc
            })
            .into();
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
    fn every_view_has_a_deterministic_110x20_frame() {
        let mut app = App::new(vec![SyncRow {
            name: "push-code".to_owned(),
            direction: "push".to_owned(),
            host_set: "edge".to_owned(),
        }]);
        app.absorb_fleet(vec![sample("edge", true), sample("queue1", false)]);
        let mut gang = job("sd-gang", spacedeck::job::JobStatus::Running);
        gang.gang = Some("study-42".to_owned());
        app.absorb_jobs(vec![gang]);
        app.absorb_sessions(vec![crate::ops::SessionRow {
            host: "edge".to_owned(),
            name: "main".to_owned(),
            backend: "zellij".to_owned(),
            exited: false,
        }]);
        app.log_job = Some("sd-gang".to_owned());
        app.log_text = "rank 0 attached\nrank 1 attached\n".into();
        app.run_results = vec![RunRow {
            hosts: "edge".to_owned(),
            exit: Some(0),
            output: "ok".to_owned(),
        }];
        app.status = "watch unsupervised; ranks remain running".to_owned();

        for view in View::ALL {
            app.view = view;
            let first = screen_sized(&app, 110, 20);
            let second = screen_sized(&app, 110, 20);
            assert_eq!(first, second, "{view:?} changed between identical draws");
            let lines: Vec<_> = first.lines().collect();
            assert_eq!(lines.len(), 20, "{view:?} frame height");
            assert!(
                lines.iter().all(|line| line.chars().count() == 110),
                "{view:?} frame width was not 110:\n{first}"
            );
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
            .into();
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
    fn identical_fleet_rows_fold_to_a_rangeset_and_unfold_on_request() {
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![
            sample("queue1", true),
            sample("queue2", true),
            sample("other", false),
        ]);
        let folded = screen_sized(&app, 110, 20);
        assert!(folded.contains("queue[1-2]"), "{folded}");
        assert!(!folded.contains("queue1"), "{folded}");
        assert!(!folded.contains("queue2"), "{folded}");

        app.fleet_unfolded = true;
        let unfolded = screen_sized(&app, 110, 20);
        assert!(unfolded.contains("queue1"), "{unfolded}");
        assert!(unfolded.contains("queue2"), "{unfolded}");
    }

    #[test]
    fn a_host_whose_gpu_query_failed_is_not_shown_gpu_less() {
        let mut failed = sample("node1", true);
        failed.gpu_processes_error = Some("the GPU inventory query did not answer".to_owned());
        assert_eq!(gpus(&failed), "?");
        assert_eq!(gpus(&sample("node2", true)), "-");
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![failed, sample("node2", true)]);
        assert_eq!(fleet_groups(&app, &app.visible_hosts()).len(), 2);
    }

    #[test]
    fn an_unreported_gpu_temperature_is_drawn_as_a_question_mark() {
        let mut blind = sample("node1", true);
        blind.gpus = vec![spacedeck::telemetry::GpuSample {
            index: 0,
            name: "NVIDIA A100".to_owned(),
            memory_total_mb: Some(81920),
            memory_used_mb: Some(1024),
            memory: None,
            utilization_pct: 0,
            utilization_unknown: true,
            temperature_c: 0,
            temperature_unknown: true,
            uuid: None,
        }];
        let cell = gpus(&blind);
        assert!(cell.starts_with("?% ") && cell.ends_with(" ?C"), "{cell}");
    }

    #[test]
    fn fleet_rows_with_identical_telemetry_but_different_capacity_stay_distinct() {
        let mut second = sample("node2", true);
        second.slots = 2;
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![sample("node1", true), second]);

        let rendered = screen_sized(&app, 110, 20);
        assert_eq!(fleet_rows(&rendered), 2, "{rendered}");
        assert_eq!(fleet_groups(&app, &app.visible_hosts()).len(), 2);
    }

    #[test]
    fn fleet_rows_with_identical_telemetry_but_different_job_counts_stay_distinct() {
        let mut first_job = job("sd-node1", spacedeck::job::JobStatus::Running);
        first_job.host = "node1".to_owned();
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![sample("node1", true), sample("node2", true)]);
        app.absorb_jobs(vec![first_job]);

        let rendered = screen_sized(&app, 110, 20);
        assert_eq!(fleet_rows(&rendered), 2, "{rendered}");
        assert_eq!(fleet_groups(&app, &app.visible_hosts()).len(), 2);
    }

    #[test]
    fn fleet_rows_fold_when_capacity_and_known_job_counts_match() {
        let mut first_job = job("sd-node1", spacedeck::job::JobStatus::Running);
        first_job.host = "node1".to_owned();
        let mut second_job = job("sd-node2", spacedeck::job::JobStatus::Running);
        second_job.host = "node2".to_owned();
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![sample("node1", true), sample("node2", true)]);
        app.absorb_jobs(vec![first_job, second_job]);

        let rendered = screen_sized(&app, 110, 20);
        assert_eq!(fleet_rows(&rendered), 1, "{rendered}");
        assert_eq!(fleet_groups(&app, &app.visible_hosts()).len(), 1);
    }

    /// Fleet grouping counts jobs per host using a single precomputed pass over
    /// all listed jobs, keeping visible folding identical to individual counts.
    #[test]
    fn precomputed_host_job_counts_match_individual_job_counts_across_the_fleet() {
        let mut j1 = job("sd-node1-1", spacedeck::job::JobStatus::Running);
        j1.host = "node1".to_owned();
        let mut j2 = job("sd-node1-2", spacedeck::job::JobStatus::Running);
        j2.host = "node1".to_owned();
        let mut j3 = job("sd-node2-1", spacedeck::job::JobStatus::Running);
        j3.host = "node2".to_owned();

        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![
            sample("node1", true),
            sample("node2", true),
            sample("node3", true),
        ]);
        app.absorb_jobs(vec![j1, j2, j3]);

        let counts = host_job_counts(&app);
        assert_eq!(counts.get("node1").copied(), Some(2));
        assert_eq!(counts.get("node2").copied(), Some(1));
        assert_eq!(counts.get("node3").copied(), None);

        assert_eq!(fleet_job_count(&app, "node1"), "2");
        assert_eq!(fleet_job_count(&app, "node2"), "1");
        assert_eq!(fleet_job_count(&app, "node3"), "0");
        assert_eq!(
            fleet_job_count_with_counts(&app, "node1", &counts),
            fleet_job_count(&app, "node1")
        );
        assert_eq!(
            fleet_job_count_with_counts(&app, "node3", &counts),
            fleet_job_count(&app, "node3")
        );
    }

    #[test]
    fn measured_job_support_is_full_word_and_reachability_stays_separate() {
        use spacedeck::capability::JobSupport;

        let unreachable = sample("node4", false);
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![
            job_support(sample("node1", true), Some(JobSupport::Supported), None),
            job_support(sample("node2", true), Some(JobSupport::Degraded), None),
            job_support(sample("node3", true), Some(JobSupport::Unsupported), None),
            job_support(unreachable, None, Some("capability probe timed out")),
        ]);

        let rendered = screen_sized(&app, 110, 20);
        for status in ["supported", "degraded", "unsupported", "unknown"] {
            assert!(rendered.contains(status), "{status}: {rendered}");
        }
        assert!(rendered.contains("unreachable"), "{rendered}");
        assert_eq!(fleet_groups(&app, &app.visible_hosts()).len(), 4);
    }

    #[test]
    fn narrow_fleet_footer_keeps_each_support_state_accessible() {
        use spacedeck::capability::JobSupport;

        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![
            job_support(sample("node1", true), Some(JobSupport::Supported), None),
            job_support(sample("node2", true), Some(JobSupport::Degraded), None),
            job_support(sample("node3", true), Some(JobSupport::Unsupported), None),
            job_support(
                sample("node4", true),
                None,
                Some("capability probe timed out"),
            ),
        ]);

        for (index, status) in ["supported", "degraded", "unsupported", "unknown"]
            .into_iter()
            .enumerate()
        {
            app.host_cursor = index;
            let rendered = screen_sized(&app, 40, 20);
            let flat = rendered.split_whitespace().collect::<Vec<_>>().join(" ");
            assert!(
                flat.contains(&format!("selected host node{}: jobs {status}", index + 1)),
                "{status}: {rendered}"
            );
        }
    }

    #[test]
    fn narrow_fleet_keeps_long_host_identity_and_wraps_support_fact() {
        use spacedeck::capability::JobSupport;

        let host = "long-host-name-that-must-remain-identifiable";
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![job_support(
            sample(host, true),
            Some(JobSupport::Degraded),
            Some("capability probe timed out"),
        )]);

        let rendered = screen_sized(&app, 40, 20);
        let flat = rendered.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(rendered.contains("long-host-name-that…"), "{rendered}");
        assert!(flat.contains("selected host"), "{rendered}");
        assert!(
            flat.contains("long-host-name-that-must-remain-identifi"),
            "{rendered}"
        );
        assert!(flat.contains("jobs degraded"), "{rendered}");
        assert!(flat.contains("capability probe timed out"), "{rendered}");
    }

    #[test]
    fn unknown_support_does_not_fold_with_measured_unsupported() {
        use spacedeck::capability::JobSupport;

        let unknown = job_support(sample("node1", true), None, None);
        let unsupported = job_support(sample("node2", true), Some(JobSupport::Unsupported), None);
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![unknown, unsupported]);

        assert_eq!(fleet_groups(&app, &app.visible_hosts()).len(), 2);
        assert_ne!(
            fleet_key(&app, &app.hosts[0]),
            fleet_key(&app, &app.hosts[1])
        );
    }

    #[test]
    fn differing_support_diagnostics_fold_but_selected_original_is_visible_on_phone() {
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![
            job_support(
                sample("node1", true),
                None,
                Some("capability probe timed out"),
            ),
            job_support(
                sample("node2", true),
                None,
                Some("capability probe refused"),
            ),
        ]);

        assert_eq!(fleet_groups(&app, &app.visible_hosts()).len(), 1);
        let first = screen_sized(&app, 40, 20);
        let first_flat = first.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(
            first_flat.contains("selected host node1: jobs unknown"),
            "{first}"
        );
        assert!(first_flat.contains("capability probe timed out"), "{first}");

        app.host_cursor = 1;
        let second = screen_sized(&app, 40, 20);
        let second_flat = second.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(
            second_flat.contains("selected host node2: jobs unknown"),
            "{second}"
        );
        assert!(second_flat.contains("capability probe refused"), "{second}");
    }

    #[test]
    fn empty_fleet_keeps_the_read_state_visible() {
        let mut app = App::new(Vec::new());
        app.view = View::Fleet;
        let rendered = screen_sized(&app, 40, 20);
        assert!(rendered.contains("no hosts sampled yet"), "{rendered}");
    }

    #[test]
    fn unknown_and_known_job_counts_have_distinct_fold_facts() {
        let mut unknown = App::new(Vec::new());
        unknown.absorb_fleet(vec![sample("node1", true)]);
        let unknown_rendered = screen_sized(&unknown, 110, 20);

        let mut known = App::new(Vec::new());
        known.absorb_fleet(vec![sample("node1", true)]);
        known.absorb_jobs(Vec::new());
        let known_rendered = screen_sized(&known, 110, 20);

        assert_eq!(fleet_rows(&unknown_rendered), 1, "{unknown_rendered}");
        assert_eq!(fleet_rows(&known_rendered), 1, "{known_rendered}");
        assert_ne!(
            fleet_key(&unknown, &unknown.hosts[0]),
            fleet_key(&known, &known.hosts[0])
        );
    }

    #[test]
    fn fleet_rows_show_disk_gpu_memory_temperature_and_foreign_processes() {
        let mut host = sample("queue1", true);
        host.disk_total_kb = Some(2 * 1024 * 1024);
        host.disk_available_kb = Some(1024 * 1024);
        host.gpus = vec![GpuSample {
            index: 0,
            name: "A100".to_owned(),
            memory_total_mb: Some(8192),
            memory_used_mb: Some(4096),
            memory: None,
            utilization_pct: 40,
            utilization_unknown: false,
            temperature_c: 65,
            temperature_unknown: false,
            uuid: None,
        }];
        host.gpu_processes = 2;
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![host]);
        let screen = screen_sized(&app, 110, 20);
        assert!(screen.contains("1/2 GiB"), "{screen}");
        assert!(screen.contains("4/8GiB"), "{screen}");
        assert!(screen.contains("40%"), "{screen}");
        assert!(screen.contains("65C"), "{screen}");
        assert!(screen.contains("proc:2"), "{screen}");
    }

    #[test]
    fn gpu_memory_states_stay_distinct_and_host_detail_reaches_a_phone() {
        use spacedeck::telemetry::GpuMemoryStatus;

        let mut first = sample("dgx-queue-01", true);
        first.gpus = vec![
            GpuSample {
                index: 0,
                name: "NVIDIA A100".to_owned(),
                memory_total_mb: Some(8192),
                memory_used_mb: Some(4096),
                memory: None,
                utilization_pct: 40,
                utilization_unknown: false,
                temperature_c: 65,
                temperature_unknown: false,
                uuid: None,
            },
            GpuSample {
                index: 1,
                name: "NVIDIA GB10".to_owned(),
                memory_total_mb: None,
                memory_used_mb: None,
                memory: Some(GpuMemoryStatus::Unsupported),
                utilization_pct: 0,
                utilization_unknown: false,
                temperature_c: 28,
                temperature_unknown: false,
                uuid: None,
            },
            GpuSample {
                index: 2,
                name: "NVIDIA GB10".to_owned(),
                memory_total_mb: None,
                memory_used_mb: None,
                memory: Some(GpuMemoryStatus::Unknown),
                utilization_pct: 1,
                utilization_unknown: false,
                temperature_c: 29,
                temperature_unknown: false,
                uuid: None,
            },
            GpuSample {
                index: 3,
                name: "NVIDIA A100".to_owned(),
                memory_total_mb: Some(16_384),
                memory_used_mb: None,
                memory: Some(GpuMemoryStatus::Unknown),
                utilization_pct: 2,
                utilization_unknown: false,
                temperature_c: 30,
                temperature_unknown: false,
                uuid: None,
            },
        ];
        let mut second = first.clone();
        second.host = "llm-a100-02".to_owned();
        // Same telemetry except for one card's availability. These rows must
        // stay separate even when folding is enabled.
        second.gpus[1].memory = Some(GpuMemoryStatus::Unknown);

        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![first, second]);
        app.absorb_jobs(Vec::new());
        app.host_cursor = 0;

        for (width, expected_rows) in [(110, 2), (40, 2)] {
            let rendered = screen_sized(&app, width, 20);
            assert_eq!(fleet_rows(&rendered), expected_rows, "{rendered}");
            assert!(rendered.contains("dgx-queue-01"), "{rendered}");
            assert!(rendered.contains("llm-a100-02"), "{rendered}");
            if width >= 64 {
                assert!(rendered.contains("4/8GiB"), "{rendered}");
            }
        }

        app.show_host_detail("dgx-queue-01".to_owned(), Vec::new());
        let detail = screen_sized(&app, 40, 20);
        assert!(detail.contains("latest Fleet sample"), "{detail}");
        assert!(detail.contains("gpu0 memory  4/8GiB"), "{detail}");
        assert!(detail.contains("gpu1 memory  n/a"), "{detail}");
        assert!(detail.contains("gpu2 memory  unknown"), "{detail}");
        assert!(detail.contains("gpu3 memory  unknown"), "{detail}");
    }

    #[test]
    fn old_gpu_wire_without_memory_status_keeps_numeric_display() {
        let sample: HostSample = serde_json::from_value(serde_json::json!({
            "host": "legacy-gpu-01",
            "reachable": true,
            "slots": 1,
            "gpus": [{
                "index": 0,
                "name": "A100",
                "memory_total_mb": 8192,
                "memory_used_mb": 4096,
                "utilization_pct": 40,
                "temperature_c": 65
            }]
        }))
        .expect("old GPU response decodes");
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![sample]);
        assert!(screen_sized(&app, 110, 20).contains("4/8GiB"));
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
        app.log_text = (0..500)
            .fold(String::new(), |mut acc, n| {
                use std::fmt::Write as _;
                let _ = writeln!(acc, "line {n}");
                acc
            })
            .into();
        let screen = screen(&app);
        assert!(screen.contains("line 499"), "{screen}");
        assert!(!screen.contains("line 0\n"), "{screen}");
    }

    /// An idle redraw of the log view reads the lines it shows and no others.
    ///
    /// Drawing used to split the whole retained buffer into lines, and with a
    /// search filter lowercase every one of them, on every frame — so an idle
    /// cockpit following a long job did work proportional to the log's size
    /// sixty times a minute to draw twenty lines. Counted rather than timed:
    /// the buffer counts every line it hands out, by index or by a search
    /// scan, which is the work in question.
    #[test]
    fn an_idle_log_redraw_reads_only_the_lines_it_shows() {
        const LINES: usize = 20_000;
        // Within the 20-row test frame, the log pane can show at most this
        // many lines; a draw may read no more.
        const ROWS: usize = 20;
        for (follow, search, cursor, newest_shown) in [
            (true, "", 0, true),
            (false, "", 7_000, false),
            (true, "line 1", 0, true),
            (false, "7", 12_347, false),
        ] {
            let mut app = App::new(Vec::new());
            app.view = View::Logs;
            app.log_job = Some("sd-x".to_owned());
            app.log_text = (0..LINES)
                .fold(String::new(), |mut acc, n| {
                    use std::fmt::Write as _;
                    let _ = writeln!(acc, "line {n}");
                    acc
                })
                .into();
            app.follow = follow;
            app.log_search = search.to_owned();
            app.log_cursor = cursor;
            let case = format!("follow={follow} search={search:?}");

            // The first draw with a search may scan the whole log once: that
            // is the search's cost, paid when the term or text changes.
            let first = screen(&app);
            let before = app.log_text.touched();
            let again = screen(&app);
            let idle = app.log_text.touched() - before;
            assert_eq!(first, again, "{case}");
            assert!(idle <= ROWS, "{case}: an idle redraw read {idle} lines");
            if cursor != 0 {
                let anchor = format!("line {cursor}");
                assert!(again.contains(&anchor), "{case}: {again}");
            }

            // New output costs the lines it adds, not the lines before them.
            app.absorb_logs(&crate::ops::LogChunk {
                text: "line 17 newest\n".to_owned(),
                next_offset: 1,
                generation: 0,
            });
            let before = app.log_text.touched();
            let fresh = screen(&app);
            let grown = app.log_text.touched() - before;
            assert!(
                grown <= ROWS + 1,
                "{case}: a grown redraw read {grown} lines"
            );
            assert_eq!(fresh.contains("newest"), newest_shown, "{case}: {fresh}");
        }
    }

    /// The help overlay lists exactly what the current view accepts.
    ///
    /// Rendered rather than read off `bindings()`, because the thing that goes
    /// wrong is a binding that exists in the state machine and never reaches
    /// the screen. `?` is the contract — a key that is not in the overlay does
    /// nothing — and a contract nobody can see is not one. Scrolled with `j`
    /// through to its end, at the size a laptop pane and a phone actually
    /// have, because a list that fits only a tall terminal is how the view's
    /// own keys used to be the rows that were cut.
    #[test]
    fn the_help_overlay_shows_every_binding_for_the_view_it_was_opened_on() {
        for (width, height) in [(110, 34), (80, 24), (40, 15)] {
            for view in View::ALL {
                let mut app = App::new(Vec::new());
                app.view = view;
                app.on_key(crate::app::Key::Char('?'));
                let mut seen = String::new();
                for _ in 0..app.bindings().len() {
                    seen.push_str(&screen_sized(&app, width, height));
                    app.on_key(crate::app::Key::Char('j'));
                }
                assert_eq!(app.overlay, Overlay::Help, "j closed the overlay");
                for (keys, what) in app.bindings() {
                    let first = what.split_whitespace().next().unwrap_or(what);
                    assert!(
                        seen.contains(keys),
                        "{view:?} at {width}x{height}: {keys:?} is never shown:\n{seen}"
                    );
                    if width >= 80 {
                        assert!(
                            seen.contains(first),
                            "{view:?} at {width}x{height}: {keys:?} has no description"
                        );
                    }
                }
            }
        }

        // A list that does not fit says so.
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.on_key(crate::app::Key::Char('?'));
        assert!(screen_sized(&app, 80, 24).contains("more ↓"));
    }

    /// A confirmation names what it is about to do and how to refuse.
    #[test]
    fn the_confirmation_modal_states_the_plan_and_the_one_key_that_approves() {
        let mut app = App::new(Vec::new());
        app.jobs = vec![JobRow {
            id: "sd-1".to_owned(),
            run_id: None,
            host: "worker01".to_owned(),
            tag: None,
            manifest: None,
            gang: None,
            status: spacedeck::job::JobStatus::Running,
            liveness_error: None,
        }];
        app.view = View::Jobs;
        app.on_key(crate::app::Key::Char('c'));
        let rendered = screen(&app);
        assert!(rendered.contains("sd-1"), "{rendered}");
        assert!(rendered.contains("worker01"), "{rendered}");
        assert!(rendered.contains("y to go ahead"), "{rendered}");
    }

    #[test]
    fn a_small_confirmation_viewport_keeps_the_run_settings_visible() {
        let mut app = App::new(Vec::new());
        let hosts = (1..=48)
            .map(|index| format!("worker-{index:02}"))
            .collect::<Vec<_>>()
            .join(", ");
        let plan = format!(
            "run sh -lc echo\n on 48 host(s): {hosts}; directory: \"/srv/reviewed/workspace\"; environment names: [\"API_KEY\", \"CUDA_VISIBLE_DEVICES\", \"MODE\", \"WANDB_PROJECT\"]; timeout: 1.5s; concurrency: 2; retries: 4\n\nhost(s): {hosts}\n\npress y to run, anything else cancels"
        );
        app.show_confirmation(
            plan,
            crate::app::Effect::RefreshFleet,
            Some("plan-1".to_owned()),
            Some(99),
            Some("run".to_owned()),
        );

        let rendered = screen_sized(&app, 110, 20);
        assert!(rendered.contains("retries: 4"), "{rendered}");
        assert!(!rendered.contains("press y to run"), "{rendered}");

        assert_eq!(
            app.on_key(crate::app::Key::Char('d')),
            crate::app::Effect::None
        );
        let rendered = screen_sized(&app, 110, 20);
        assert!(rendered.contains("press y to run"), "{rendered}");
        assert!(rendered.contains("offset 8"), "{rendered}");
        assert_eq!(
            app.on_key(crate::app::Key::Char('y')),
            crate::app::Effect::RefreshFleet
        );
    }

    #[test]
    fn browser_run_form_masks_private_environment_values() {
        let mut app = App::new(Vec::new());
        app.face = crate::app::Face::Browser;
        app.view = View::Run;
        app.run_env = "TOKEN='secret value' MODE=fast".to_owned();
        let rendered = screen_sized(&app, 100, 20);
        if std::env::var_os("SPACEDECK_PRINT_FRAMES").is_some() {
            println!("browser run form 100x20\n{rendered}\n");
        }
        assert!(rendered.contains("TOKEN=[redacted]"), "{rendered}");
        assert!(rendered.contains("MODE=[redacted]"), "{rendered}");
        assert!(!rendered.contains("secret"), "{rendered}");
        assert!(!rendered.contains("fast"), "{rendered}");

        for input in [
            "TOKEN='editing secret' MODE=fast",
            "TOKEN='unfinished secret",
        ] {
            app.input = Some(crate::app::Input {
                kind: InputKind::Run(RunField::Env),
                buffer: input.to_owned(),
            });
            for width in [100, 50] {
                let rendered = screen_sized(&app, width, 20);
                assert!(rendered.contains("field:"), "{rendered}");
                assert!(!rendered.contains("secret"), "{rendered}");
                assert!(!rendered.contains("fast"), "{rendered}");
            }
        }

        app.face = Face::Terminal;
        app.input = Some(crate::app::Input {
            kind: InputKind::Run(RunField::Env),
            buffer: "TOKEN MODE".to_owned(),
        });
        assert!(screen_sized(&app, 100, 20).contains("field:TOKEN MODE"));
    }

    #[test]
    fn the_frame_shows_countdown_and_expiring_confirmation() {
        let mut app = App::new(Vec::new());
        app.schedule_refresh(1_000, std::time::Duration::from_secs(5));
        let rendered = screen(&app);
        assert!(rendered.contains("refresh in 5s"), "{rendered}");

        app.show_confirmation(
            "run on edge".to_owned(),
            crate::app::Effect::RefreshFleet,
            Some("plan-1".to_owned()),
            Some(9),
            Some("run".to_owned()),
        );
        app.now_ms = Some(8_000);
        let rendered = screen(&app);
        assert!(rendered.contains("expires in 1s"), "{rendered}");
        app.now_ms = Some(9_000);
        assert!(screen(&app).contains("expired"), "{}", screen(&app));
    }

    #[test]
    fn the_inline_submit_picker_renders_text_and_drain_state() {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.submit_text_mode = true;
        app.submit_text = "name = 'matrix'\nkind = 'gang'".to_owned();
        app.submit_drain = true;
        app.overlay = Overlay::Submit;
        let screen = screen_sized(&app, 110, 20);
        assert!(screen.contains("name = 'matrix'"), "{screen}");
        assert!(screen.contains("inline TOML"), "{screen}");
        assert!(screen.contains("drain on"), "{screen}");
        // At 80 columns the keys that submit, and the sequence, stay on screen;
        // the old single title was cut before them.
        let narrow = screen_sized(&app, 80, 24);
        for needle in ["enter: submit", "p: plan", "?: keys", "enter, y, y"] {
            assert!(narrow.contains(needle), "{needle}: {narrow}");
        }
    }

    #[test]
    fn session_detail_explains_peek_and_attach_without_inventing_a_browser_tty() {
        let mut app = App::new(Vec::new());
        app.view = View::Sessions;
        app.absorb_sessions(vec![crate::ops::SessionRow {
            host: "edge".to_owned(),
            name: "main".to_owned(),
            backend: "zellij".to_owned(),
            exited: false,
        }]);
        app.on_key(crate::app::Key::Char('d'));
        let screen = screen(&app);
        assert!(screen.contains("edge/main"), "{screen}");
        assert!(
            screen.contains("a opens the native terminal seam"),
            "{screen}"
        );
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
        app.free_slots.insert(
            "edge".to_owned(),
            crate::ops::CapacityRow {
                free: 3,
                capacity_policy: None,
            },
        );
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
            run_id: None,
            host: "edge".to_owned(),
            status: spacedeck::job::JobStatus::Running,
            tag: None,
            manifest: Some("sweep".to_owned()),
            gang: None,
            liveness_error: None,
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

    /// Diff computation is expensive, so unified diff text is cached across
    /// idle frames and recomputed only when the pair of rows changes.
    #[test]
    fn diff_is_computed_once_across_idle_redraws_and_recomputed_on_mark_change() {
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
            RunRow {
                hosts: "queue7".to_owned(),
                exit: Some(0),
                output: "NAME=Ubuntu\nVERSION_ID=20.04\n".to_owned(),
            },
        ];
        app.diff_marks = vec![1];
        let screen1 = screen_sized(&app, 100, 24);
        assert!(screen1.contains("queue[1-5] vs queue6"), "{screen1}");
        assert_eq!(app.diff_evaluations(), 1);

        // Drawing a second time with identical state uses the cached diff.
        let screen2 = screen_sized(&app, 100, 24);
        assert_eq!(screen1, screen2);
        assert_eq!(app.diff_evaluations(), 1);

        // Changing the marked row recomputes the diff.
        app.diff_marks = vec![2];
        let screen3 = screen_sized(&app, 100, 24);
        assert!(screen3.contains("queue[1-5] vs queue7"), "{screen3}");
        assert_eq!(app.diff_evaluations(), 2);

        // A row whose output changed under the same marks, as a live refold
        // does, recomputes too; the cache keys on content, not on who changed it.
        app.run_results[2].output = "NAME=Ubuntu\nVERSION_ID=18.04\n".to_owned();
        let screen4 = screen_sized(&app, 100, 24);
        assert!(screen4.contains("+VERSION_ID=18.04"), "{screen4}");
        assert_eq!(app.diff_evaluations(), 3);
    }

    #[test]
    fn the_sync_view_says_what_to_do_when_nothing_is_configured() {
        let mut app = App::new(Vec::new());
        app.view = View::Sync;
        let screen = screen(&app);
        assert!(screen.contains("[sync."), "{screen}");
    }

    /// A failed profiles read is not "no sync profiles configured":
    /// the pane says the read failed, and a good read clears it.
    #[test]
    fn a_failed_profiles_read_is_not_drawn_as_none_configured() {
        let mut app = App::new(Vec::new());
        app.view = View::Sync;
        app.load_failed(View::Sync, "the server refused the token");
        let screen = screen(&app);
        assert!(!screen.contains("no sync profiles configured"), "{screen}");
        assert!(screen.contains("could not read sync profiles"), "{screen}");
        assert!(screen.contains("the server refused the token"), "{screen}");

        app.load_errors.remove(&View::Sync);
        assert!(screen_sized(&app, 100, 20).contains("no sync profiles configured"));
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

    /// While `:` has focus the typed text leads the status line, so a long
    /// status cannot push it off a 60-column screen.
    #[test]
    fn typed_command_text_survives_a_long_status_on_a_narrow_screen() {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.status = "0 job(s), 0 active — 5 host(s) unreachable, not counted".to_owned();
        app.on_key(crate::app::Key::Char(':'));
        for c in "help".chars() {
            app.on_key(crate::app::Key::Char(c));
        }
        let screen = screen_sized(&app, 60, 20);
        assert!(screen.contains(":help"), "{screen}");
    }

    /// A long refusal wraps rather than being cut at the terminal's width.
    #[test]
    fn a_long_failure_wraps_onto_more_status_rows() {
        let mut app = App::new(Vec::new());
        app.fail(
            "this is the read-only token: it opens the GET routes and the read-only tools, \
             and this route changes something on the fleet",
        );
        app.status = "2 host(s), 2 unreachable".to_owned();
        let screen = screen_sized(&app, 40, 15);
        let flat: String = screen
            .lines()
            .map(str::trim_end)
            .collect::<Vec<_>>()
            .join(" ");
        assert!(flat.contains("changes"), "{screen}");
        assert!(flat.contains("something"), "{screen}");
    }

    /// Under a folded row the selected concrete host is named.
    #[test]
    fn a_folded_row_names_the_host_the_cursor_is_on() {
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![
            sample("node1", false),
            sample("node2", false),
            sample("node3", false),
        ]);
        app.on_key(crate::app::Key::Char('j'));
        let screen = screen_sized(&app, 100, 20);
        assert!(screen.contains("node[1-3]"), "{screen}");
        assert!(screen.contains("Fleet: node2 (2 of 3"), "{screen}");
    }

    /// Host names keep their width on a narrow screen; trend and GPU columns
    /// go first.
    #[test]
    fn a_narrow_fleet_keeps_the_host_name_and_drops_columns() {
        let mut app = App::new(Vec::new());
        app.absorb_fleet(vec![sample("blackhole", false), sample("localbad", true)]);
        app.fleet_unfolded = true;
        for (width, height) in [(36, 40), (40, 15), (60, 20)] {
            let screen = screen_sized(&app, width, height);
            assert!(screen.contains("blackhole"), "{width}: {screen}");
            assert!(screen.contains("localbad"), "{width}: {screen}");
            assert!(!screen.contains("trend"), "{width}: {screen}");
        }
        let wide = screen_sized(&app, 200, 20);
        assert!(wide.contains("trend") && wide.contains("gpu"), "{wide}");
    }

    /// The approving key survives a narrow confirmation.
    #[test]
    fn a_narrow_confirmation_still_says_which_key_approves() {
        let mut app = App::new(Vec::new());
        app.show_confirmation(
            "wake host localbad".to_owned(),
            crate::app::Effect::RefreshFleet,
            None,
            None,
            Some("wake".to_owned()),
        );
        for (width, height) in [(60, 20), (40, 15)] {
            let screen = screen_sized(&app, width, height);
            assert!(screen.contains("y to go ahead"), "{width}: {screen}");
            assert!(!screen.contains("token expiry unknown"), "{screen}");
        }
    }

    /// Every tab stays reachable on screen at 40 and 60 columns.
    #[test]
    fn every_tab_number_is_on_screen_at_narrow_widths() {
        let mut app = App::new(Vec::new());
        app.view = View::Sessions;
        for width in [40, 60, 80] {
            let screen = screen_sized(&app, width, 15);
            let tabs = screen.lines().nth(1).unwrap_or_default();
            for number in '1'..='7' {
                assert!(tabs.contains(number), "{width}: {tabs}");
            }
            assert!(tabs.contains("Sessions"), "{width}: {tabs}");
        }
    }

    /// A listing no host answered, or a read that failed before anything
    /// arrived, is not drawn as an empty table.
    #[test]
    fn an_unanswered_listing_is_not_drawn_as_an_empty_one() {
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.absorb_jobs_listing(crate::ops::Listing {
            rows: Vec::new(),
            unreachable: 5,
        });
        let screen = screen_sized(&app, 100, 20);
        assert!(!screen.contains("no active jobs"), "{screen}");
        assert!(screen.contains("5 host(s) did not answer"), "{screen}");

        // A transport failure recorded against the view, nothing ever
        // received.
        let mut app = App::new(Vec::new());
        app.view = View::Jobs;
        app.load_failed(
            View::Jobs,
            "cannot reach the spacedeck server: connection refused",
        );
        let screen = screen_sized(&app, 100, 20);
        assert!(!screen.contains("no active jobs"), "{screen}");
        assert!(screen.contains("connection refused"), "{screen}");

        // A failure that belongs to another key is not this pane's reason.
        let mut app = App::new(Vec::new());
        app.view = View::Sessions;
        app.fail("still waiting on the last action; ctrl-c abandons it");
        let screen = screen_sized(&app, 100, 20);
        let pane: String = screen.lines().skip(3).take(12).collect();
        assert!(!pane.contains("still waiting"), "{screen}");

        // A named load failure outlives the key press that clears the status.
        let mut app = App::new(Vec::new());
        app.view = View::Sessions;
        app.load_failed(View::Sessions, "no host answered");
        app.on_key(crate::app::Key::Char('j'));
        let screen = screen_sized(&app, 100, 20);
        assert!(screen.contains("could not list sessions"), "{screen}");
        assert!(screen.contains("Sessions —"), "the title stays: {screen}");

        let mut app = App::new(Vec::new());
        app.load_failed(View::Fleet, "server gone");
        assert!(screen_sized(&app, 100, 20).contains("could not read the fleet"));
    }

    /// The fleet lists the inventory as probing before any host answers.
    #[test]
    fn the_first_frame_lists_the_inventory_as_probing() {
        let mut app = App::new(Vec::new());
        app.expected_hosts = vec!["hang".to_owned(), "localbad".to_owned()];
        let screen = screen_sized(&app, 80, 20);
        assert!(screen.contains("hang"), "{screen}");
        assert!(screen.contains("localbad"), "{screen}");
        assert!(screen.contains("probing"), "{screen}");
    }

    /// A failed sync leaves its state column saying so, and `d` names the
    /// host.
    #[test]
    fn a_failed_sync_is_remembered_on_its_row() {
        let mut app = App::new(vec![SyncRow {
            name: "dots".to_owned(),
            direction: "push".to_owned(),
            host_set: "@lab".to_owned(),
        }]);
        app.view = View::Sync;
        app.absorb_sync_result(crate::ops::Synced {
            schema: "spacedeck/v1".to_owned(),
            ok: false,
            profile: "dots".to_owned(),
            direction: "push".to_owned(),
            hosts: vec!["node1".to_owned()],
            results: vec![crate::ops::SyncResult {
                host: "node1".to_owned(),
                ok: false,
                exit: 255,
                files: None,
                truncated: false,
            }],
            summary: crate::ops::SyncSummary {
                total: 1,
                ok: 0,
                failed: 1,
            },
        });
        assert!(app.alarm);
        let screen = screen_sized(&app, 100, 20);
        assert!(screen.contains("last run failed 1/1"), "{screen}");
        assert!(!screen.contains("idle"), "{screen}");
        app.on_key(crate::app::Key::Char('d'));
        let screen = screen_sized(&app, 100, 20);
        assert!(screen.contains("node1"), "{screen}");
        assert!(screen.contains("rsync exit 255"), "{screen}");
    }

    /// A host that never ran shows its status and reason in the Run table.
    #[test]
    fn an_unreachable_run_row_says_unreachable_and_why() {
        let mut app = App::new(Vec::new());
        app.view = View::Run;
        app.absorb_stream_event(&spacedeck::contract::StreamEvent::HostDone {
            schema: "spacedeck/v1".to_owned(),
            host: "hang".to_owned(),
            exit: None,
            status: spacedeck::contract::HostStatus::Unreachable,
            duration_ms: 30_000,
            error: Some("did not finish the SSH handshake".to_owned()),
        });
        let screen = screen_sized(&app, 100, 24);
        assert!(screen.contains("unreachable"), "{screen}");
        assert!(
            screen.contains("did not finish the SSH handshake"),
            "{screen}"
        );
    }

    /// Cut by display width, not by character count.
    #[test]
    fn ellipsis_counts_display_columns() {
        assert_eq!(ellipsis("甲乙丙", 4), "甲…");
        assert_eq!(ellipsis("甲乙丙", 6), "甲乙丙");
        assert_eq!(ellipsis("e\u{301}xyz", 3), "e\u{301}x…");
        assert_eq!(ellipsis("a\u{1F1F1}\u{1F1FA}bc", 3), "a…");
        assert_eq!(ellipsis("node[1-8]", 7), "node[1…");
        assert_eq!(ellipsis("abc", 0), "");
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
