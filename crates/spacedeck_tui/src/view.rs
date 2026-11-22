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

use crate::app;
use crate::app::{App, Face, InputKind, Overlay, RunField, View};
use crate::ops::{CancelUnreachable, JobRow, RunRow};
use ratatui::widgets::Clear;
use spacedeck::capability::JobSupport;
use spacedeck::inventory::Theme;
use spacedeck::job::JobId;
use spacedeck::recovery::CapacityPolicy;
use spacedeck::telemetry::HostSample;
use spacedeck::{contract, hostset, job, ring};
use std::collections::{BTreeMap, HashMap, hash_map};
use unicode_segmentation::GraphemeCursor;
use unicode_width::UnicodeWidthStr;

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
    frame.render_widget(Clear, area);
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
    frame.render_widget(Clear, area);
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
    frame.render_widget(Clear, area);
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
    frame.render_widget(Clear, area);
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
        draw_fleet_empty(frame, area, app, hint);
        return;
    }
    let selected_host = visible
        .get(app.host_cursor)
        .map(|sample| sample.host.as_str());
    let groups = fleet_groups(app, &visible);
    let columns = FleetColumns {
        inner: area.width.saturating_sub(2),
        free: app.show_free,
    };
    let room = usize::from(columns.inner)
        .saturating_sub(columns.others())
        .max(8);
    let label_width = fleet_label_width(&groups, room);
    let rows: Vec<Row> = groups
        .iter()
        .map(|group| fleet_row(app, &palette, group, columns, label_width, selected_host))
        .collect();
    let (widths, header_cells) = fleet_header(columns, label_width);
    let title = fleet_title(app, hint, &groups, selected_host);
    let table = Table::new(rows, widths)
        .header(Row::new(header_cells).style(header()))
        .block(Block::default().borders(Borders::ALL).title(title));
    frame.render_widget(table, area);
}

/// The Fleet view with no visible host: why, or the inventory being probed.
fn draw_fleet_empty(frame: &mut Frame, area: Rect, app: &App, hint: &str) {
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
}

/// Which optional Fleet columns are shown.
///
/// Columns fall away from the right as the terminal narrows, and the host
/// name is the last thing to shrink: a phone showing `no` for every host
/// name while the GPU column kept nineteen blank cells was unreadable.
#[derive(Clone, Copy)]
struct FleetColumns {
    /// The table's width inside its border.
    inner: u16,
    /// Whether the free-capacity column was asked for.
    free: bool,
}

impl FleetColumns {
    fn trend(self) -> bool {
        self.inner >= 88
    }

    fn gpu(self) -> bool {
        self.inner >= 64
    }

    fn usage(self) -> bool {
        self.inner >= 52
    }

    /// Job support needs eleven cells for the full word `unsupported`. Keep
    /// it beside reachability on a wide table; the selected-host footer below
    /// carries the same fact on a phone where the host name has priority.
    fn job_support(self) -> bool {
        self.inner >= 96
    }

    /// The other columns' share, so the host column gets what is left and cuts
    /// its label visibly instead of the table squeezing it without a mark.
    fn others(self) -> usize {
        11 + 5
            + 2
            + if self.usage() { 26 } else { 0 }
            + if self.gpu() { 11 } else { 0 }
            + if self.trend() {
                ring::TREND_POINTS + 9
            } else {
                0
            }
            + if self.job_support() { 12 } else { 0 }
            + if self.free { 17 } else { 0 }
    }
}

/// The host column's width: the widest folded label, within `room`.
fn fleet_label_width(groups: &[Vec<&HostSample>], room: usize) -> usize {
    groups
        .iter()
        .map(|group| {
            let names: Vec<String> = group.iter().map(|sample| sample.host.clone()).collect();
            contract::fold_hosts(&names).chars().count()
        })
        .max()
        .unwrap_or(4)
        .clamp(4, 32)
        .min(room)
}

/// One Fleet row: a group of hosts that fold into one label.
fn fleet_row(
    app: &App,
    palette: &Palette,
    group: &[&HostSample],
    columns: FleetColumns,
    label_width: usize,
    selected_host: Option<&str>,
) -> Row<'static> {
    let sample = group[0];
    // Unreachable has to *look* different, not merely read differently:
    // a grid where a dead host and an idle one are the same shade of
    // grey is a grid that hides the thing it exists to show.
    let (state, style) = if sample.reachable {
        ("up", Style::default().fg(palette.good))
    } else {
        ("unreachable", Style::default().fg(palette.bad))
    };
    let hosts: Vec<_> = group.iter().map(|sample| sample.host.clone()).collect();
    let mut cells = vec![
        ellipsis(&contract::fold_hosts(&hosts), label_width),
        state.to_owned(),
    ];
    if columns.job_support() {
        cells.push(job_support_label(sample.job_support).to_owned());
    }
    cells.extend([sample
        .load
        .map_or_else(|| "-".to_owned(), |l| format!("{:.2}", l[0]))]);
    if columns.usage() {
        cells.push(memory(sample));
        cells.push(disk(sample));
    }
    if columns.gpu() {
        cells.push(gpus(sample));
    }
    if columns.trend() {
        cells.push(trend_cell(app, sample));
    }
    if columns.free {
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
}

/// A host's trend cell.
///
/// The ring's last points as a row of bars, a space where the
/// host was down: a gap, not a zero it never reported. A host
/// whose cards the ring saw idle for the whole window is marked
/// beside it — one character's width to answer "is there
/// anything free here", on `gpus --idle`'s rule.
fn trend_cell(app: &App, sample: &HostSample) -> String {
    let trend = app
        .trends
        .get(&sample.host)
        .map(|series| ring::sparkline(series))
        .unwrap_or_default();
    match app.idle_gpus.get(&sample.host) {
        Some(idle) => format!("{trend} idle:{idle}"),
        None => trend,
    }
}

/// The Fleet table's column widths and header cells.
fn fleet_header(columns: FleetColumns, label_width: usize) -> (Vec<Constraint>, Vec<&'static str>) {
    let mut widths = vec![
        Constraint::Length(u16::try_from(label_width).unwrap_or(16)),
        Constraint::Length(11),
    ];
    let mut header_cells = vec!["host", "state"];
    if columns.job_support() {
        widths.push(Constraint::Length(11));
        header_cells.push("jobs");
    }
    widths.push(Constraint::Length(5));
    header_cells.push("load");
    if columns.usage() {
        widths.push(Constraint::Length(12));
        widths.push(Constraint::Length(12));
        header_cells.extend(["memory", "disk"]);
    }
    if columns.gpu() {
        widths.push(Constraint::Min(10));
        header_cells.push("gpu");
    }
    if columns.trend() {
        // The trend, plus room for the idle mark beside it.
        widths.push(Constraint::Length(
            u16::try_from(ring::TREND_POINTS).unwrap_or(12) + 8,
        ));
        header_cells.push("trend");
    }
    if columns.free {
        widths.push(Constraint::Length(16));
        header_cells.push("free");
    }
    (widths, header_cells)
}

/// The Fleet table's title.
///
/// Under a folded row the cursor still names one concrete host, and every
/// action goes to that host. The title says which, so `j` visibly moves and
/// `s` or `W` never act on a host nobody saw named.
fn fleet_title(
    app: &App,
    hint: &str,
    groups: &[Vec<&HostSample>],
    selected_host: Option<&str>,
) -> String {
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
    title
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
    let mut cursor = GraphemeCursor::new(at, text.len(), true);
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
fn fleet_groups<'a>(app: &App, visible: &[&'a HostSample]) -> Vec<Vec<&'a HostSample>> {
    if app.fleet_unfolded {
        return visible.iter().map(|sample| vec![*sample]).collect();
    }

    let job_counts = host_job_counts(app);
    // Indexed by key, in first-seen order: a linear search per host made a
    // fleet of distinct rows quadratic on every draw.
    let mut groups: Vec<Vec<&'a HostSample>> = Vec::new();
    let mut by_key: HashMap<String, usize> = HashMap::new();
    for sample in visible {
        let key = fleet_key_with_job_counts(app, sample, &job_counts);
        match by_key.entry(key) {
            hash_map::Entry::Occupied(slot) => groups[*slot.get()].push(*sample),
            hash_map::Entry::Vacant(slot) => {
                slot.insert(groups.len());
                groups.push(vec![*sample]);
            }
        }
    }
    groups
}

/// The rendered cells that must match before two host rows can fold together.
#[cfg(test)]
fn fleet_key(app: &App, sample: &HostSample) -> String {
    let job_counts = host_job_counts(app);
    fleet_key_with_job_counts(app, sample, &job_counts)
}

fn fleet_key_with_job_counts(
    app: &App,
    sample: &HostSample,
    job_counts: &BTreeMap<&str, usize>,
) -> String {
    let trend = app
        .trends
        .get(&sample.host)
        .map(|series| ring::sparkline(series))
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
                app::recovery_state_label(card.state),
                card.reasons.join("\u{1f}")
            )
        })
        .collect::<Vec<_>>()
        .join("\u{1e}");
    format!(
        "{}\u{0}{}\u{0}{}\u{0}{}\u{0}{}\u{0}{cards}",
        policy.configured,
        policy.effective,
        app::recovery_state_label(policy.recovery.state),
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
fn fleet_policy<'a>(app: &'a App, sample: &'a HostSample) -> Option<&'a CapacityPolicy> {
    app.free_slots
        .get(&sample.host)
        .and_then(|row| row.capacity_policy.as_ref())
        .or(sample.capacity_policy.as_deref())
}

/// Compact Fleet cell retaining effective capacity and recovery state.
fn free_capacity_cell(app: &App, sample: &HostSample) -> String {
    let Some(row) = app.free_slots.get(&sample.host) else {
        return fleet_policy(app, sample).map_or_else(
            || "-".to_owned(),
            |policy| {
                format!(
                    "-/{} {}",
                    policy.effective,
                    app::recovery_state_label(policy.recovery.state)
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
        app::recovery_state_label(policy.recovery.state),
        if warning { " !" } else { "" }
    )
}

/// Precomputes job counts per host across all listed jobs for one draw pass.
fn host_job_counts(app: &App) -> BTreeMap<&str, usize> {
    let mut counts = BTreeMap::new();
    if app.jobs_loaded {
        for job in &app.jobs {
            *counts.entry(job.host.as_str()).or_default() += 1;
        }
    }
    counts
}

/// Formats the job count for one host using precomputed job counts.
fn fleet_job_count_with_counts(app: &App, host: &str, counts: &BTreeMap<&str, usize>) -> String {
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
        let _ = write!(fact, " — {}", app::capacity_policy_summary(policy));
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

fn memory(sample: &HostSample) -> String {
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

fn disk(sample: &HostSample) -> String {
    match (sample.disk_total_kb, sample.disk_available_kb) {
        (Some(total), Some(available)) if total > 0 => format!(
            "{}/{} GiB",
            total.saturating_sub(available) / 1024 / 1024,
            total / 1024 / 1024
        ),
        _ => "-".to_owned(),
    }
}

fn gpus(sample: &HostSample) -> String {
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
            let memory = app::format_gpu_memory(gpu);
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
    let visible = app.visible_jobs();
    let area = draw_jobs_refresh_failure(frame, area, app, visible.is_empty());
    let area = draw_jobs_unreachable(frame, area, app);
    let area = draw_jobs_retention_warning(frame, area, app);
    let hint = "enter: logs  d: detail  c: cancel  n: submit  ?: keys";
    if visible.is_empty() {
        frame.render_widget(
            placeholder_titled(&title_for("Jobs", app, hint), &empty_jobs_message(app)),
            area,
        );
        return;
    }

    let table = Table::new(
        job_rows(app, &visible),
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

/// What the Jobs view says when it has no row to show.
///
/// A job that has finished has left the active index, so somebody who just
/// watched a drain succeed is told "no jobs" about the very thing they ran.
/// The empty answer has to say what it did not look at — including the hosts
/// it could not ask.
fn empty_jobs_message(app: &App) -> String {
    if let Some(error) = app.load_errors.get(&View::Jobs) {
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
    }
}

/// The Jobs table's rows: one per visible job, under a heading per manifest
/// when grouped, coloured by outcome and reversed under the cursor.
fn job_rows(app: &App, visible: &[&JobRow]) -> Vec<Row<'static>> {
    let palette = Palette::of(app);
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
    rows
}

/// How many hosts a jobs warning strip names before it counts the rest.
const STRIP_HOSTS: usize = 2;
/// How many characters of a host name a jobs warning strip shows.
const STRIP_HOST_CHARS: usize = 24;

/// Says, above rows a failed refresh left in place, that they are the last
/// successful listing's and why this one failed. The status line says it
/// too, unless an earlier failure still holds it. With no row to show, the
/// empty table carries the same sentence and this strip stays out.
fn draw_jobs_refresh_failure(frame: &mut Frame, area: Rect, app: &App, empty: bool) -> Rect {
    let Some(error) = app.load_errors.get(&View::Jobs).filter(|_| !empty) else {
        return area;
    };
    let text = format!(
        "jobs not refreshed; the rows are the last successful listing — {}",
        one_line(error)
    );
    draw_warning_strip(frame, area, app, text)
}

/// Names the hosts the last jobs listing could not poll, each with why, in
/// a bounded strip above the table and in the CLI's words. The count
/// on the status line said the table was incomplete and not where to look.
/// A server that sends only the count names nobody, and gets no strip.
fn draw_jobs_unreachable(frame: &mut Frame, area: Rect, app: &App) -> Rect {
    let stale = stale_label(app, View::Jobs);
    draw_unreachable_hosts(frame, area, app, &app.jobs_unreachable_hosts, "jobs", stale)
}

/// The same strip above the Sessions table, for the hosts its last listing
/// could not ask.
fn draw_sessions_unreachable(frame: &mut Frame, area: Rect, app: &App) -> Rect {
    let stale = stale_label(app, View::Sessions);
    let hosts = &app.sessions_unreachable_hosts;
    draw_unreachable_hosts(frame, area, app, hosts, "sessions", stale)
}

/// One strip naming `hosts`, whose `what` the listing below does not show.
fn draw_unreachable_hosts(
    frame: &mut Frame,
    area: Rect,
    app: &App,
    hosts: &[CancelUnreachable],
    what: &str,
    stale: &str,
) -> Rect {
    // Cut, so one long sentence cannot push the next host out of the strip.
    const ERROR_CHARS: usize = 64;

    if hosts.is_empty() {
        return area;
    }
    let named = first_and_more(
        hosts.iter().map(|host| {
            format!(
                "{}: {}",
                bounded_warning_host(&host.host, STRIP_HOST_CHARS),
                ellipsis(&one_line(&host.error), ERROR_CHARS)
            )
        }),
        hosts.len(),
    );
    let text = format!(
        "{} host(s) unreachable{stale}; their {what} are not listed — {}",
        hosts.len(),
        named.join("; ")
    );
    draw_warning_strip(frame, area, app, text)
}

/// Gives best-effort retention failures their own bounded strip above the
/// listing. A failed refresh leaves the last successful warning in `App`, so
/// name that evidence explicitly instead of making it look current.
fn draw_jobs_retention_warning(frame: &mut Frame, area: Rect, app: &App) -> Rect {
    let warnings = &app.jobs_retention_warnings;
    if warnings.is_empty() {
        return area;
    }
    // Keep both the rendered text and the reserved height bounded even when
    // the backend reports an untrusted hostname or an enormous warning list.
    let hosts = first_and_more(
        warnings
            .iter()
            .map(|host| bounded_warning_host(host, STRIP_HOST_CHARS)),
        warnings.len(),
    );
    let text = format!(
        "retention warning{}: prune did not finish on {}",
        stale_label(app, View::Jobs),
        hosts.join(", ")
    );
    draw_warning_strip(frame, area, app, text)
}

/// The first [`STRIP_HOSTS`] of `total` labels, then how many more there were.
fn first_and_more(labels: impl Iterator<Item = String>, total: usize) -> Vec<String> {
    let mut named: Vec<String> = labels.take(STRIP_HOSTS).collect();
    if total > STRIP_HOSTS {
        named.push(format!("+{} more", total - STRIP_HOSTS));
    }
    named
}

/// Marks a jobs strip whose listing a later refresh failed to replace.
fn stale_label(app: &App, view: View) -> &'static str {
    if app.load_errors.contains_key(&view) {
        " (stale; last successful listing)"
    } else {
        ""
    }
}

/// Draws `text` as a warning of at most four wrapped rows at the top of
/// `area`, and returns the part of `area` below it.
///
/// Strips stack, so each also leaves what a table needs to show one row:
/// its borders, its header and that row. A strip with no room left is not
/// drawn, since the rows are what the warnings are about.
fn draw_warning_strip(frame: &mut Frame, area: Rect, app: &App, text: String) -> Rect {
    const WARNING_ROWS: u16 = 4;
    const TABLE_ROWS: u16 = 4;

    let width = usize::from(area.width.max(1));
    let needed = u16::try_from(wrapped_warning_lines(&text, width)).unwrap_or(WARNING_ROWS);
    let rows = needed
        .clamp(1, WARNING_ROWS)
        .min(area.height.saturating_sub(TABLE_ROWS));
    if rows == 0 {
        return area;
    }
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

/// A poll error carries the host's stderr, which may span lines; drawn raw,
/// each line would take a row the strip did not reserve.
fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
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
    let area = draw_sessions_unreachable(frame, area, app);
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
        Paragraph::new(app::display_run_environment(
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

/// One Run result row: the folded hosts, their exit or outcome, their output.
fn run_row<'a>(
    app: &'a App,
    palette: &Palette,
    index: usize,
    result: &'a RunRow,
    output_cols: usize,
) -> Row<'a> {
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
        (None, Some(outcome)) => app::status_word(outcome.status).to_owned(),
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
        .map(|(index, result)| run_row(app, &palette, index, result, output_cols))
        .collect();
    let table = Table::new(
        rows,
        [
            Constraint::Length(
                u16::try_from(
                    window
                        .iter()
                        .map(|(_, row)| UnicodeWidthStr::width(row.hosts.as_str()) + 1)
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
    rows: &[RunRow],
    visible_rows: usize,
    cursor: usize,
) -> impl Iterator<Item = (usize, &RunRow)> {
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
    hostset::expand_rangeset(label).map_or(1, |hosts| hosts.len())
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
    let mut spans = Vec::new();
    push_input_spans(&mut spans, app, &palette);
    push_status_spans(&mut spans, app, &palette, marker);
    push_refresh_span(&mut spans, app, &palette);
    if app.input.is_none() {
        push_key_hint(&mut spans, app, &palette, width);
    }
    tidy_separators(&mut spans);
    Line::from(spans)
}

/// The prefix that names the field being typed into.
fn input_mode(kind: Option<&InputKind>) -> &'static str {
    match kind {
        Some(InputKind::Filter) => "/",
        Some(InputKind::Command) => ":",
        Some(InputKind::LogSearch) => "search:",
        Some(InputKind::Run(_)) => "field:",
        Some(InputKind::SyncOn) => "--on:",
        Some(InputKind::SubmitToken) => "token:",
        Some(InputKind::SubmitText) => "manifest:",
        None => "",
    }
}

/// The field being typed into, and how to leave it.
fn push_input_spans(spans: &mut Vec<Span<'static>>, app: &App, palette: &Palette) {
    let mode = input_mode(app.input.as_ref().map(|i| &i.kind));
    if let Some(input) = &app.input {
        let buffer = match &input.kind {
            InputKind::Run(RunField::Env) => app::display_run_environment(app.face, &input.buffer),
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
}

/// The kept failure with the current status beside it, or the status alone.
fn push_status_spans(spans: &mut Vec<Span<'static>>, app: &App, palette: &Palette, marker: &str) {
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
}

/// Whether the periodic refresh is paused.
///
/// Refreshes pause while a field has focus or an overlay is up (a
/// watched peek excepted), so no countdown is shown then: one frozen at
/// `0s` read as a refresh that never came.
fn refresh_paused(app: &App) -> bool {
    app.input.is_some()
        || !(matches!(app.overlay, Overlay::None)
            || (app.view == View::Sessions
                && app.repeek
                && matches!(app.overlay, Overlay::Detail { .. })))
}

/// The countdown to the next refresh, when the view has one that is running.
fn push_refresh_span(spans: &mut Vec<Span<'static>>, app: &App, palette: &Palette) {
    let paused = refresh_paused(app);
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
}

/// The selection fact and the key reminder shown while no field has focus.
fn push_key_hint(spans: &mut Vec<Span<'static>>, app: &App, palette: &Palette, width: usize) {
    if app.view == View::Fleet {
        append_selection_fact(spans, fleet_selection_fact(app), palette.accent);
    }
    if app.view == View::Jobs {
        append_selection_fact(spans, job_selection_fact(app), palette.warn);
    }
    // The full reminder when it fits on the line; otherwise the two keys
    // that lead to everything else, so an ordinary status does not take
    // a second row just to repeat the help.
    let used: usize = spans.iter().map(Span::width).sum();
    // A browser tab has nothing to quit, so its footer never offers `q`.
    let browser = app.face == app::Face::Browser;
    let full = full_key_hint(app.view, browser);
    let hint = if used + full.chars().count() <= width {
        full
    } else if browser {
        "  |  ?: keys"
    } else {
        "  |  ?: keys  q: quit"
    };
    spans.push(Span::styled(hint, Style::default().fg(palette.quiet)));
}

/// The full key reminder for a view, without `q` in a browser.
fn full_key_hint(view: View, browser: bool) -> &'static str {
    match (
        matches!(view, View::Run | View::Sync | View::Config),
        browser,
    ) {
        (true, false) => "  |  ?: keys  :: command  tab: view  q: quit",
        (false, false) => "  |  ?: keys  /: filter  :: command  tab: view  q: quit",
        (true, true) => "  |  ?: keys  :: command  tab: view",
        (false, true) => "  |  ?: keys  /: filter  :: command  tab: view",
    }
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
    JobId::parse(id)
        .ok()
        .and_then(|id| id.age_seconds(now))
        .map_or_else(|| "-".to_owned(), job::short_span)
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
#[path = "view/tests.rs"]
mod tests;
