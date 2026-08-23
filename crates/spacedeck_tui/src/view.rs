//! Rendering: [`App`] in, widgets out.
//!
//! Every function here is a pure read of the state, so a test can render into a
//! `TestBackend` buffer and assert on what an operator would actually see. That
//! matters more for a cockpit than for most code: the whole product is what is
//! on the screen, and "it compiles" says nothing about whether a host that is
//! down looks any different from one that is idle.

use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph, Row, Table, Tabs, Wrap};
use ratatui::Frame;

use crate::app::{App, RunField, View};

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
    }
    draw_status(frame, areas[2], app);
}

fn draw_tabs(frame: &mut Frame, area: Rect, app: &App) {
    let titles: Vec<Line> = View::ALL
        .iter()
        .enumerate()
        .map(|(index, view)| {
            Line::from(vec![
                Span::styled(
                    format!("{} ", index + 1),
                    Style::default().fg(Color::DarkGray),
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
    if app.hosts.is_empty() {
        frame.render_widget(placeholder("no hosts sampled yet"), area);
        return;
    }
    let rows: Vec<Row> = app
        .hosts
        .iter()
        .enumerate()
        .map(|(index, sample)| {
            // Unreachable has to *look* different, not merely read differently:
            // a grid where a dead host and an idle one are the same shade of
            // grey is a grid that hides the thing it exists to show.
            let (state, style) = if sample.reachable {
                ("up", Style::default().fg(Color::Green))
            } else {
                ("unreachable", Style::default().fg(Color::Red))
            };
            let cells = vec![
                sample.host.clone(),
                state.to_owned(),
                sample
                    .load
                    .map_or_else(|| "-".to_owned(), |l| format!("{:.2}", l[0])),
                memory(sample),
                gpus(sample),
            ];
            let row = Row::new(cells).style(style);
            if index == app.host_cursor {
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
            Constraint::Length(12),
            Constraint::Length(7),
            Constraint::Length(14),
            Constraint::Min(10),
        ],
    )
    .header(Row::new(vec!["host", "state", "load", "memory", "gpu"]).style(header()))
    .block(Block::default().borders(Borders::ALL).title("Fleet"));
    frame.render_widget(table, area);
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
    if app.jobs.is_empty() {
        frame.render_widget(placeholder("no jobs"), area);
        return;
    }
    let rows: Vec<Row> = app
        .jobs
        .iter()
        .enumerate()
        .map(|(index, job)| {
            let style = match &job.status {
                s if s.is_success() => Style::default().fg(Color::Green),
                s if s.is_terminal() => Style::default().fg(Color::Red),
                _ => Style::default(),
            };
            let row = Row::new(vec![
                job.id.clone(),
                job.host.clone(),
                job.status.to_string(),
                job.tag.clone().unwrap_or_else(|| "-".to_owned()),
                job.manifest.clone().unwrap_or_else(|| "-".to_owned()),
            ])
            .style(style);
            if index == app.job_cursor {
                row.style(style.add_modifier(Modifier::REVERSED))
            } else {
                row
            }
        })
        .collect();

    let table = Table::new(
        rows,
        [
            Constraint::Length(31),
            Constraint::Length(14),
            Constraint::Length(12),
            Constraint::Length(16),
            Constraint::Min(10),
        ],
    )
    .header(Row::new(vec!["job", "host", "status", "tag", "manifest"]).style(header()))
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title("Jobs — enter: logs, c: cancel"),
    );
    frame.render_widget(table, area);
}

fn draw_logs(frame: &mut Frame, area: Rect, app: &App) {
    let title = match &app.log_job {
        Some(job) => format!(
            "Logs — {job} ({}) — f: follow",
            if app.follow { "following" } else { "paused" }
        ),
        None => "Logs".to_owned(),
    };
    // The tail, not the head: a follower wants the newest lines, and a
    // multi-megabyte log rendered from byte zero shows the start of a run
    // nobody is watching any more.
    let height = usize::from(area.height.saturating_sub(2)).max(1);
    let body: String = {
        let lines: Vec<&str> = app.log_text.lines().collect();
        let start = lines.len().saturating_sub(height);
        lines[start..].join("\n")
    };
    let paragraph = Paragraph::new(body)
        .block(Block::default().borders(Borders::ALL).title(title))
        .wrap(Wrap { trim: false });
    frame.render_widget(paragraph, area);
}

fn draw_run(frame: &mut Frame, area: Rect, app: &App) {
    let areas = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Length(3),
            Constraint::Min(1),
        ])
        .split(area);

    let focus = |field: RunField| {
        if app.run_field == field {
            Style::default().add_modifier(Modifier::BOLD)
        } else {
            Style::default().fg(Color::DarkGray)
        }
    };
    frame.render_widget(
        Paragraph::new(app.run_hosts.clone()).block(
            Block::default()
                .borders(Borders::ALL)
                .title("hosts")
                .border_style(focus(RunField::Hosts)),
        ),
        areas[0],
    );
    frame.render_widget(
        Paragraph::new(app.run_command.clone()).block(
            Block::default()
                .borders(Borders::ALL)
                .title("command — tab-field: ^t, run: enter")
                .border_style(focus(RunField::Command)),
        ),
        areas[1],
    );

    if app.run_results.is_empty() {
        frame.render_widget(placeholder("no results yet"), areas[2]);
        return;
    }
    let rows: Vec<Row> = app
        .run_results
        .iter()
        .map(|result| {
            let style = if result.exit == Some(0) {
                Style::default().fg(Color::Green)
            } else {
                Style::default().fg(Color::Red)
            };
            Row::new(vec![
                result.hosts.clone(),
                result
                    .exit
                    .map_or_else(|| "-".to_owned(), |e| e.to_string()),
                result.output.trim_end().replace('\n', " ⏎ "),
            ])
            .style(style)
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
    .block(Block::default().borders(Borders::ALL).title("Results"));
    frame.render_widget(table, areas[2]);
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
        .map(|profile| {
            Row::new(vec![
                profile.name.clone(),
                profile.direction.clone(),
                profile.host_set.clone(),
            ])
        })
        .collect();
    let table = Table::new(
        rows,
        [
            Constraint::Length(20),
            Constraint::Length(8),
            Constraint::Min(10),
        ],
    )
    .header(Row::new(vec!["profile", "direction", "hosts"]).style(header()))
    .block(Block::default().borders(Borders::ALL).title("Sync"));
    frame.render_widget(table, area);
}

fn draw_status(frame: &mut Frame, area: Rect, app: &App) {
    let marker = if app.busy { "… " } else { "" };
    let line = Line::from(vec![
        Span::styled(
            format!("{marker}{}", app.status),
            Style::default().fg(Color::Cyan),
        ),
        Span::styled(
            "  |  tab: view  r: refresh  q: quit",
            Style::default().fg(Color::DarkGray),
        ),
    ]);
    frame.render_widget(Paragraph::new(line), area);
}

fn header() -> Style {
    Style::default().add_modifier(Modifier::BOLD)
}

fn placeholder(text: &str) -> Paragraph<'_> {
    Paragraph::new(text)
        .style(Style::default().fg(Color::DarkGray))
        .block(Block::default().borders(Borders::ALL))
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
        let backend = TestBackend::new(100, 20);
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
