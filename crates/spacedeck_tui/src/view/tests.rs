use super::draw;
use crate::app::{App, Effect, Face, Input, InputKind, Key, Overlay, RunField, View};
use crate::ops::{
    CancelUnreachable, CapacityRow, CheckRow, ConfigHostRow, JobDetail, JobListing, JobRow,
    LedgerRow, Listing, LogChunk, RunRow, SessionListing, SessionRow, SyncResult, SyncRow,
    SyncSummary, Synced,
};
use crate::{app, ops};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::style::{Color, Modifier};
use ratatui::text::Span;
use spacedeck::capability::JobSupport;
use spacedeck::contract::{HostStatus, StreamEvent};
use spacedeck::inventory::Theme;
use spacedeck::job::JobStatus;
use spacedeck::telemetry::{GpuSample, HostSample};
use std::env;
use std::time::Duration;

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
        strict_runner: false,
        path: None,
        state_root: None,
        mac: None,
        reserve: None,
        window: None,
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
    support: Option<JobSupport>,
    error: Option<&str>,
) -> HostSample {
    sample.job_support = support;
    sample.job_support_error = error.map(str::to_owned);
    sample
}

fn job(id: &str, status: JobStatus) -> JobRow {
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
        status: JobStatus::Running,
        liveness_error: Some("process_group_liveness_unknown".to_owned()),
    }]);
    for width in [110, 40] {
        let rendered = screen_sized(&app, width, 20);
        let flat = rendered.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(
            flat.contains("job sd-liveness: unsure if running (process_group_liveness_unknown)"),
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
                status: JobStatus::Running,
                liveness_error: Some("process_group_liveness_unknown".to_owned()),
            }],
            unreachable: 2,
        },
        unreachable_hosts: Vec::new(),
        retention_warnings: vec!["retention-host".to_owned()],
    });
    app.status = "1 job(s), 1 active — 2 host(s) unreachable, not counted".to_owned();

    for width in [110, 40] {
        let rendered = screen_sized(&app, width, 20);
        if env::var_os("SPACEDECK_PRINT_FRAMES").is_some() {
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
            rows: vec![job("sd-other", JobStatus::Running)],
            unreachable: 1,
        },
        unreachable_hosts: Vec::new(),
        retention_warnings: vec!["retention-host".to_owned()],
    });
    app.filter = "no-match".to_owned();

    let filtered = screen_sized(&app, 110, 20);
    if env::var_os("SPACEDECK_PRINT_FRAMES").is_some() {
        println!("jobs retention filter-empty 110x20\n{filtered}\n");
    }
    assert!(filtered.contains("retention warning"), "{filtered}");
    assert!(filtered.contains("retention-host"), "{filtered}");
    assert!(filtered.contains("No filter matches"), "{filtered}");

    app.filter.clear();
    app.absorb_jobs_with_diagnostics(JobListing {
        listing: Listing {
            rows: Vec::new(),
            unreachable: 1,
        },
        unreachable_hosts: Vec::new(),
        retention_warnings: vec!["retention-host".to_owned()],
    });
    let empty = screen_sized(&app, 110, 20);
    if env::var_os("SPACEDECK_PRINT_FRAMES").is_some() {
        println!("jobs retention empty 110x20\n{empty}\n");
    }
    assert!(empty.contains("retention warning"), "{empty}");
    assert!(empty.contains("retention-host"), "{empty}");
    assert!(empty.contains("Unanswered hosts: 1"), "{empty}");
}

#[test]
fn stale_jobs_retention_warning_is_labeled_and_hostname_output_is_bounded() {
    let mut app = App::new(Vec::new());
    app.view = View::Jobs;
    app.absorb_jobs_with_diagnostics(JobListing {
        listing: Listing::complete(Vec::new()),
        unreachable_hosts: Vec::new(),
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
        if env::var_os("SPACEDECK_PRINT_FRAMES").is_some() {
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

/// One host a listing could not poll, in the row every backend hands over.
fn unpolled(host: &str, error: &str, retryable: bool) -> CancelUnreachable {
    CancelUnreachable {
        host: host.to_owned(),
        error: error.to_owned(),
        retryable,
    }
}

/// The Jobs view after a listing that read `edge` and counted `unreachable`
/// hosts it could not poll, naming `unreachable_hosts` of them, with the
/// status line the cockpit loop writes for it.
fn jobs_app(unreachable: usize, unreachable_hosts: Vec<CancelUnreachable>) -> App {
    let mut app = App::new(Vec::new());
    app.view = View::Jobs;
    let listing = JobListing {
        listing: Listing {
            rows: vec![job("sd-readable", JobStatus::Running)],
            unreachable,
        },
        unreachable_hosts,
        retention_warnings: Vec::new(),
    };
    app.status = app::jobs_summary(&listing.listing);
    app.absorb_jobs_with_diagnostics(listing);
    app
}

fn flat(rendered: &str) -> String {
    rendered.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[test]
fn jobs_view_names_each_host_the_listing_could_not_poll() {
    // "1 host(s) unreachable, not counted" said the table was
    // incomplete and not where to look. The CLI names each host and why
    // under its count; so does the cockpit, above the rows it could read.
    let app = jobs_app(
        1,
        vec![unpolled(
            "nova",
            "could not reach nova: connection refused",
            true,
        )],
    );
    let frames = [(100, 20), (110, 20), (80, 24), (40, 20)]
        .map(|(width, height)| (width, height, screen_sized(&app, width, height)));
    if env::var_os("SPACEDECK_PRINT_FRAMES").is_some() {
        for (width, height, rendered) in &frames {
            println!("jobs unpolled hosts {width}x{height}\n{rendered}\n");
        }
    }
    for (width, height, rendered) in frames {
        assert!(
            flat(&rendered).contains(
                "1 host(s) unreachable; their jobs are not listed — \
                 nova: could not reach nova: connection refused"
            ),
            "unpolled host not named at {width}x{height}: {rendered}"
        );
        // The row it could read draws as it does without the strip; at 40
        // columns the table itself already cuts the id, so compare lines.
        let unnamed = screen_sized(&jobs_app(1, Vec::new()), width, height);
        let row = unnamed
            .lines()
            .find(|line| line.contains("sweep"))
            .expect("the readable row draws without the strip");
        assert!(
            rendered.lines().any(|line| line == row),
            "readable row disappeared at {width}x{height}: {rendered}"
        );
    }
}

#[test]
fn a_multi_line_poll_error_keeps_the_unpolled_strip_on_its_rows() {
    // A poll that fails carries the host's stderr, which may span lines.
    // Drawn raw, each line took a row of its own beyond the rows the strip
    // reserved, so the hosts after it and the count of the rest fell off.
    let app = jobs_app(
        3,
        vec![
            unpolled("nova", "line one\nline two\nline three\nline four", false),
            unpolled("zeus", "connection refused", true),
            unpolled("apollo", "connection refused", true),
        ],
    );
    for (width, height) in [(110, 20), (40, 20)] {
        let rendered = screen_sized(&app, width, height);
        if env::var_os("SPACEDECK_PRINT_FRAMES").is_some() {
            println!("jobs unpolled multi-line error {width}x{height}\n{rendered}\n");
        }
        let flat = flat(&rendered);
        assert!(
            flat.contains(
                "nova: line one line two line three line four; zeus: connection refused; +1 more"
            ),
            "a multi-line error pushed hosts out of the strip at {width}x{height}: {rendered}"
        );
    }
}

/// The Sessions view names the hosts its listing could not
/// ask, as the Jobs view does, and says so when a later refresh failed. A
/// source that only counted them gets no strip.
#[test]
fn sessions_view_names_each_host_the_listing_could_not_ask() {
    let listed = |unreachable_hosts: Vec<CancelUnreachable>| {
        let mut app = App::new(Vec::new());
        app.view = View::Sessions;
        app.absorb_sessions_with_diagnostics(SessionListing {
            listing: Listing {
                rows: vec![SessionRow {
                    host: "edge".to_owned(),
                    name: "train".to_owned(),
                    backend: "tmux".to_owned(),
                    exited: false,
                }],
                unreachable: 1,
            },
            unreachable_hosts,
        });
        app
    };
    let mut app = listed(vec![unpolled("nova", "connection refused", true)]);
    let named = flat(&screen_sized(&app, 110, 20));
    assert!(
        named.contains(
            "1 host(s) unreachable; their sessions are not listed — nova: connection refused"
        ),
        "{named}"
    );
    assert!(named.contains("train"), "the readable row stays: {named}");

    app.load_failed(View::Sessions, "sessions refresh failed");
    let stale = flat(&screen_sized(&app, 110, 20));
    assert!(
        stale.contains(
            "1 host(s) unreachable (stale; last successful listing); their sessions are not \
             listed"
        ),
        "{stale}"
    );

    let counted = flat(&screen_sized(&listed(Vec::new()), 110, 20));
    assert!(!counted.contains("are not listed"), "{counted}");
    assert!(counted.contains("train"), "{counted}");
}

#[test]
fn jobs_view_bounds_the_unpolled_hosts_it_names_and_labels_them_stale() {
    // Two hosts are both named, nothing counted past them, and an error is
    // cut so one long sentence cannot push the next host out of the strip.
    let long = format!("could not reach zeus: {}", "x".repeat(200));
    let app = jobs_app(
        2,
        vec![
            unpolled("nova", "connection refused", true),
            unpolled("zeus", &long, false),
        ],
    );
    let two = flat(&screen_sized(&app, 110, 20));
    assert!(
        two.contains(&format!(
            "2 host(s) unreachable; their jobs are not listed — nova: connection refused; \
             zeus: could not reach zeus: {}…",
            "x".repeat(41)
        )),
        "{two}"
    );
    assert!(!two.contains(&"x".repeat(42)), "{two}");
    assert!(!two.contains("more"), "{two}");

    // Five: the first two named, the other three counted.
    let mut app = jobs_app(
        5,
        (1..=5)
            .map(|n| unpolled(&format!("h{n}"), "connection refused", true))
            .collect(),
    );
    let five = flat(&screen_sized(&app, 110, 20));
    assert!(
        five.contains(
            "5 host(s) unreachable; their jobs are not listed — h1: connection refused; \
             h2: connection refused; +3 more"
        ),
        "{five}"
    );
    assert!(!five.contains("h3:"), "{five}");

    // A refresh that failed keeps the last successful listing's gaps, and
    // says whose they are, as the retention strip does.
    app.load_failed(View::Jobs, "jobs refresh failed");
    let stale = flat(&screen_sized(&app, 110, 20));
    assert!(
        stale.contains(
            "5 host(s) unreachable (stale; last successful listing); their jobs are not listed"
        ),
        "{stale}"
    );
}

#[test]
fn a_failed_jobs_refresh_says_so_above_the_rows_it_kept() {
    // The refresh that reached no host kept the earlier rows and
    // said why only on the status line, which an earlier failure may hold.
    let mut app = jobs_app(1, vec![unpolled("old", "connection refused", true)]);
    app.jobs[0].id = "sweep".to_owned();
    app.load_failed(
        View::Jobs,
        "no host answered the jobs listing: 2 of 2 host(s) could not be asked\n\
         — nova: connection refused; zeus: timed out",
    );
    for (width, height) in [(110, 20), (60, 24)] {
        let rendered = screen_sized(&app, width, height);
        if env::var_os("SPACEDECK_PRINT_FRAMES").is_some() {
            println!("jobs refresh failed {width}x{height}\n{rendered}\n");
        }
        let flat = flat(&rendered);
        assert!(
            flat.contains(
                "jobs not refreshed; the rows are the last successful listing — no host \
                 answered the jobs listing: 2 of 2 host(s) could not be asked — nova: \
                 connection refused; zeus: timed out"
            ),
            "the current failure is not named at {width}x{height}: {rendered}"
        );
        assert!(
            flat.contains("1 host(s) unreachable (stale; last successful listing)"),
            "the earlier listing's gap lost its label at {width}x{height}: {rendered}"
        );
        assert!(rendered.contains("sweep"), "{rendered}");
    }
    // Nothing to keep: the empty table already says it could not list.
    let mut empty = App::new(Vec::new());
    empty.view = View::Jobs;
    empty.load_failed(View::Jobs, "no host answered");
    let rendered = flat(&screen_sized(&empty, 110, 20));
    assert!(rendered.contains("Job listing failed"), "{rendered}");
    assert!(!rendered.contains("jobs not refreshed"), "{rendered}");
}

#[test]
fn the_jobs_strips_together_leave_the_table_its_rows_at_small_sizes() {
    // Each strip is bounded on its own; three of them above a short
    // table had no shared bound.
    let mut app = jobs_app(
        5,
        (1..=5)
            .map(|n| unpolled(&format!("h{n}"), &"connection refused ".repeat(8), true))
            .collect(),
    );
    app.jobs_retention_warnings = (1..=5).map(|n| format!("retention-host-{n}")).collect();
    app.load_failed(View::Jobs, "no host answered ".repeat(12));
    let plain = jobs_app(0, Vec::new());
    for (width, height) in [
        (110, 20),
        (80, 12),
        (60, 10),
        (40, 9),
        (40, 8),
        (24, 7),
        (8, 6),
    ] {
        let rendered = screen_sized(&app, width, height);
        if env::var_os("SPACEDECK_PRINT_FRAMES").is_some() {
            println!("jobs combined strips {width}x{height}\n{rendered}\n");
        }
        assert_eq!(rendered.lines().count(), usize::from(height));
        let row = |screen: &str| screen.lines().any(|line| line.contains("sd-re"));
        if row(&screen_sized(&plain, width, height)) {
            assert!(
                row(&rendered),
                "the strips took the readable row at {width}x{height}: {rendered}"
            );
        }
    }
    let wide = flat(&screen_sized(&app, 110, 30));
    for strip in [
        "jobs not refreshed",
        "5 host(s) unreachable (stale; last successful listing)",
        "retention warning (stale; last successful listing)",
    ] {
        assert!(wide.contains(strip), "{strip} missing: {wide}");
    }
}

#[test]
fn a_count_only_listing_from_an_older_server_draws_as_it_did() {
    // A server that predates the `unreachable` array sends only the count:
    // no strip to name nobody in, and the count stays on the status line.
    let app = jobs_app(1, Vec::new());
    let rendered = screen_sized(&app, 100, 20);
    assert!(
        !rendered.contains("their jobs are not listed"),
        "{rendered}"
    );
    assert!(
        flat(&rendered).contains("1 host(s) unreachable, not counted"),
        "{rendered}"
    );
    assert!(rendered.contains("sd-readable"), "{rendered}");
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
            rendered.contains("could not tell if it is running")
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
            app.on_key(Key::Char('d'));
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

    let window: Vec<_> = super::visible_run_rows(&app.run_results, 3, 0).collect();
    assert_eq!(
        window.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
        [0, 1, 2]
    );
    // The window follows the cursor once it passes the last visible row.
    let window: Vec<_> = super::visible_run_rows(&app.run_results, 3, 9_999).collect();
    assert_eq!(
        window.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
        [9_997, 9_998, 9_999]
    );
    let source = &app.run_results[0].output;
    let first = source.split('\n').next().unwrap();
    let borrowed = super::run_output_spans(source, 100);
    assert!(borrowed.iter().any(|span| {
        span.content.as_ref().as_ptr() == first.as_ptr()
            && span.content.as_ref().len() == first.len()
    }));
    // Output is cut at the pane width, on a character boundary.
    let long = format!("é{}", "x".repeat(1 << 20));
    let cut = super::run_output_spans(&long, 5);
    assert_eq!(
        cut.iter()
            .map(|span| span.content.as_ref())
            .collect::<String>(),
        "éxxxx"
    );
    let lines = "a\nb\nc".repeat(1 << 16);
    assert!(super::run_output_spans(&lines, 8).len() <= 8);
    // Cut by display columns: a wide character takes two, and a
    // combining mark stays with its character.
    let text = |spans: Vec<Span<'_>>| {
        spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect::<String>()
    };
    assert_eq!(text(super::run_output_spans("甲乙丙", 5)), "甲乙");
    assert_eq!(text(super::run_output_spans("e\u{301}xyz", 1)), "e\u{301}");
    // A cut inside a grapheme cluster backs off to its start.
    assert_eq!(
        text(super::run_output_spans("x\u{1F1F1}\u{1F1FA}y", 2)),
        "x"
    );
    // Trailing whitespace draws nothing; inner whitespace stays.
    assert_eq!(text(super::run_output_spans("a\n \n\n", 80)), "a");
    assert_eq!(text(super::run_output_spans("a\n b", 80)), "a ⏎  b");
    assert!(super::run_output_spans(" \n\t\n", 80).is_empty());
    // Neither a whitespace tail nor a run of zero-width marks is walked
    // past the pane.
    let tail = format!("a{}", "\n".repeat(1 << 20));
    assert!(super::run_output_spans(&tail, 8).len() <= 8);
    let marks = format!("a{}", "\u{301}".repeat(1 << 20));
    assert!(text(super::run_output_spans(&marks, 8)).chars().count() <= 8 * 8 + 8);
    let diff_text: String = (0..10_000).map(|_| "line\n").collect();
    assert_eq!(super::visible_diff_lines(&diff_text, 3).count(), 3);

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
        job("sd-ok", JobStatus::Exited(0)),
        job("sd-bad", JobStatus::Exited(1)),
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
    let mut gang = job("sd-gang", JobStatus::Running);
    gang.gang = Some("study-42".to_owned());
    app.absorb_jobs(vec![gang]);
    app.absorb_sessions(vec![SessionRow {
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
    assert_eq!(super::gpus(&failed), "?");
    assert_eq!(super::gpus(&sample("node2", true)), "-");
    let mut app = App::new(Vec::new());
    app.absorb_fleet(vec![failed, sample("node2", true)]);
    assert_eq!(super::fleet_groups(&app, &app.visible_hosts()).len(), 2);
}

#[test]
fn an_unreported_gpu_temperature_is_drawn_as_a_question_mark() {
    let mut blind = sample("node1", true);
    blind.gpus = vec![GpuSample {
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
    let cell = super::gpus(&blind);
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
    assert_eq!(super::fleet_groups(&app, &app.visible_hosts()).len(), 2);
}

#[test]
fn fleet_rows_with_identical_telemetry_but_different_job_counts_stay_distinct() {
    let mut first_job = job("sd-node1", JobStatus::Running);
    first_job.host = "node1".to_owned();
    let mut app = App::new(Vec::new());
    app.absorb_fleet(vec![sample("node1", true), sample("node2", true)]);
    app.absorb_jobs(vec![first_job]);

    let rendered = screen_sized(&app, 110, 20);
    assert_eq!(fleet_rows(&rendered), 2, "{rendered}");
    assert_eq!(super::fleet_groups(&app, &app.visible_hosts()).len(), 2);
}

#[test]
fn fleet_rows_fold_when_capacity_and_known_job_counts_match() {
    let mut first_job = job("sd-node1", JobStatus::Running);
    first_job.host = "node1".to_owned();
    let mut second_job = job("sd-node2", JobStatus::Running);
    second_job.host = "node2".to_owned();
    let mut app = App::new(Vec::new());
    app.absorb_fleet(vec![sample("node1", true), sample("node2", true)]);
    app.absorb_jobs(vec![first_job, second_job]);

    let rendered = screen_sized(&app, 110, 20);
    assert_eq!(fleet_rows(&rendered), 1, "{rendered}");
    assert_eq!(super::fleet_groups(&app, &app.visible_hosts()).len(), 1);
}

/// Fleet grouping counts jobs per host using a single precomputed pass over
/// all listed jobs, keeping visible folding identical to individual counts.
#[test]
fn precomputed_host_job_counts_match_individual_job_counts_across_the_fleet() {
    let mut j1 = job("sd-node1-1", JobStatus::Running);
    j1.host = "node1".to_owned();
    let mut j2 = job("sd-node1-2", JobStatus::Running);
    j2.host = "node1".to_owned();
    let mut j3 = job("sd-node2-1", JobStatus::Running);
    j3.host = "node2".to_owned();

    let mut app = App::new(Vec::new());
    app.absorb_fleet(vec![
        sample("node1", true),
        sample("node2", true),
        sample("node3", true),
    ]);
    app.absorb_jobs(vec![j1, j2, j3]);

    let counts = super::host_job_counts(&app);
    assert_eq!(counts.get("node1").copied(), Some(2));
    assert_eq!(counts.get("node2").copied(), Some(1));
    assert_eq!(counts.get("node3").copied(), None);

    assert_eq!(super::fleet_job_count(&app, "node1"), "2");
    assert_eq!(super::fleet_job_count(&app, "node2"), "1");
    assert_eq!(super::fleet_job_count(&app, "node3"), "0");
    assert_eq!(
        super::fleet_job_count_with_counts(&app, "node1", &counts),
        super::fleet_job_count(&app, "node1")
    );
    assert_eq!(
        super::fleet_job_count_with_counts(&app, "node3", &counts),
        super::fleet_job_count(&app, "node3")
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
    assert_eq!(super::fleet_groups(&app, &app.visible_hosts()).len(), 4);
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

    assert_eq!(super::fleet_groups(&app, &app.visible_hosts()).len(), 2);
    assert_ne!(
        super::fleet_key(&app, &app.hosts[0]),
        super::fleet_key(&app, &app.hosts[1])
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

    assert_eq!(super::fleet_groups(&app, &app.visible_hosts()).len(), 1);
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
    assert!(rendered.contains("No hosts sampled"), "{rendered}");
    assert!(rendered.contains("r reads it"), "{rendered}");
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
        super::fleet_key(&unknown, &unknown.hosts[0]),
        super::fleet_key(&known, &known.hosts[0])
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
        job("sd-ok", JobStatus::Exited(0)),
        job("sd-bad", JobStatus::Exited(1)),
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
        JobStatus::Exited(0),
    )]);

    // Two hours after that id was minted.
    app.now_ms = Some(1_788_364_184_338 + 2 * 60 * 60 * 1000);
    let screen = screen_sized(&app, 120, 12);
    assert!(screen.contains("age"), "the column is labelled: {screen}");
    assert!(screen.contains("2h"), "{screen}");
}

#[test]
fn a_job_is_undated_rather_than_misdated_when_no_clock_is_available() {
    // `now_ms` is `None` until the terminal or browser supplies one, and this crate builds
    // for a target where reading the clock panics. A dash is the honest
    // answer; a span measured from the epoch would say "20454d".
    let mut app = App::new(Vec::new());
    app.view = View::Jobs;
    app.absorb_jobs(vec![job(
        "sd-01M1HCZPRJTK0RXK0JM3BKNJQ0",
        JobStatus::Exited(0),
    )]);
    assert_eq!(app.now_ms, None, "no clock supplied yet");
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
        app.absorb_logs(&LogChunk {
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
    for face in [Face::Terminal, Face::Browser] {
        for (width, height) in [(110, 34), (80, 24), (40, 15)] {
            for view in View::ALL {
                let mut app = App::new(Vec::new());
                app.face = face;
                app.view = view;
                app.on_key(Key::Char('?'));
                let mut seen = String::new();
                for _ in 0..app.bindings().len() {
                    seen.push_str(&screen_sized(&app, width, height));
                    app.on_key(Key::Char('j'));
                }
                assert_eq!(app.overlay, Overlay::Help, "j closed the overlay");
                for (keys, what) in app.bindings() {
                    let first = what.split_whitespace().next().unwrap_or(what);
                    assert!(
                        seen.contains(keys),
                        "{face:?} {view:?} at {width}x{height}: {keys:?} is never shown:\n{seen}"
                    );
                    if width >= 80 {
                        assert!(
                            seen.contains(first),
                            "{face:?} {view:?} at {width}x{height}: {keys:?} has no description"
                        );
                    }
                }
            }
        }
    }

    // A list that does not fit says so.
    let mut app = App::new(Vec::new());
    app.view = View::Jobs;
    app.on_key(Key::Char('?'));
    assert!(screen_sized(&app, 80, 24).contains("more ↓"));
}

/// The selected view's controls and the shared help entry point are visible
/// without scrolling on a typical terminal and browser viewport.
#[test]
fn help_opens_on_view_controls_and_keeps_colon_help_in_view() {
    let expected = [
        (
            View::Fleet,
            "Fleet",
            "enter",
            "host detail: capabilities, GPUs, jobs",
        ),
        (View::Jobs, "Jobs", "enter", "open job log"),
        (View::Logs, "Logs", "f", "follow"),
        (View::Run, "Run", "i", "edit selected field"),
        (View::Sync, "Sync", "enter", "plan profile; y runs it"),
        (View::Sessions, "Sessions", "enter", "peek at session"),
        (
            View::Config,
            "Config",
            "h s p n",
            "hosts / sets / plans / add host",
        ),
    ];
    for face in [Face::Terminal, Face::Browser] {
        for (view, title, keys, action) in expected {
            let mut app = App::new(Vec::new());
            app.face = face;
            app.view = view;
            app.on_key(Key::Char('?'));
            let rendered = screen_sized(&app, 80, 24);

            assert!(rendered.contains(title), "{face:?} {view:?}: {rendered}");
            assert!(rendered.contains(keys), "{face:?} {view:?}: {rendered}");
            assert!(rendered.contains(action), "{face:?} {view:?}: {rendered}");
            assert!(
                rendered.contains("enter command (:help)"),
                "{face:?} {view:?}: {rendered}"
            );
            assert!(
                rendered.contains("show help"),
                "{face:?} {view:?}: {rendered}"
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
        run_id: None,
        host: "worker01".to_owned(),
        tag: None,
        manifest: None,
        gang: None,
        status: JobStatus::Running,
        liveness_error: None,
    }];
    app.view = View::Jobs;
    app.on_key(Key::Char('c'));
    let rendered = screen(&app);
    assert!(rendered.contains("sd-1"), "{rendered}");
    assert!(rendered.contains("worker01"), "{rendered}");
    assert!(rendered.contains("y: approve"), "{rendered}");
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
        Effect::RefreshFleet,
        Some("plan-1".to_owned()),
        Some(99),
        Some("run".to_owned()),
    );

    let rendered = screen_sized(&app, 110, 20);
    assert!(rendered.contains("retries: 4"), "{rendered}");
    assert!(!rendered.contains("press y to run"), "{rendered}");

    assert_eq!(app.on_key(Key::Char('d')), Effect::None);
    let rendered = screen_sized(&app, 110, 20);
    assert!(rendered.contains("press y to run"), "{rendered}");
    assert!(rendered.contains("offset 8"), "{rendered}");
    assert_eq!(app.on_key(Key::Char('y')), Effect::RefreshFleet);
}

#[test]
fn browser_run_form_masks_private_environment_values() {
    let mut app = App::new(Vec::new());
    app.face = app::Face::Browser;
    app.view = View::Run;
    app.run_env = "TOKEN='secret value' MODE=fast".to_owned();
    let rendered = screen_sized(&app, 100, 20);
    if env::var_os("SPACEDECK_PRINT_FRAMES").is_some() {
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
        app.input = Some(Input {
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
    app.input = Some(Input {
        kind: InputKind::Run(RunField::Env),
        buffer: "TOKEN MODE".to_owned(),
    });
    assert!(screen_sized(&app, 100, 20).contains("field:TOKEN MODE"));
}

#[test]
fn the_frame_shows_countdown_and_expiring_confirmation() {
    let mut app = App::new(Vec::new());
    app.schedule_refresh(1_000, Duration::from_secs(5));
    let rendered = screen(&app);
    assert!(rendered.contains("refresh in 5s"), "{rendered}");

    app.show_confirmation(
        "run on edge".to_owned(),
        Effect::RefreshFleet,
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
    assert!(screen.contains("TOML · enter: submit"), "{screen}");
    assert!(screen.contains("drain on"), "{screen}");
    // At 80 columns, submit, plan, help, and picker controls remain visible.
    let narrow = screen_sized(&app, 80, 24);
    for needle in [
        "enter: submit",
        "p: plan",
        "?: help",
        "i: edit",
        "m: file",
        "t: token",
        "drain on",
    ] {
        assert!(narrow.contains(needle), "{needle}: {narrow}");
    }
}

#[test]
fn session_detail_explains_peek_and_attach_without_inventing_a_browser_tty() {
    let mut app = App::new(Vec::new());
    app.view = View::Sessions;
    app.absorb_sessions(vec![SessionRow {
        host: "edge".to_owned(),
        name: "main".to_owned(),
        backend: "zellij".to_owned(),
        exited: false,
    }]);
    app.on_key(Key::Char('d'));
    let screen = screen(&app);
    assert!(screen.contains("edge/main"), "{screen}");
    assert!(screen.contains("a opens a terminal session"), "{screen}");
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
    app.on_key(Key::Char('/'));
    for c in "nov".chars() {
        app.on_key(Key::Char(c));
    }
    let screen = screen(&app);
    assert!(screen.contains("/nov"), "the filter is stated: {screen}");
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
    app.on_key(Key::Char('f'));
    assert!(screen(&app).contains("free"));
    app.free_slots.insert(
        "edge".to_owned(),
        CapacityRow {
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
    app.absorb_logs(&LogChunk {
        text: "before\n".to_owned(),
        next_offset: 7,
        generation: 0,
    });
    app.absorb_logs(&LogChunk {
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
            screen.contains("Inventory is on the server") && screen.contains("reads it over HTTP"),
            "pane {pane}: {screen}"
        );
    }

    // The plans pane is not an inventory read, and still shows what it has.
    app.config_pane = 2;
    assert!(!screen(&app).contains("Inventory is on the server"));

    // And where the inventory *is* readable, nothing changed.
    app.inventory_is_readable = true;
    app.config_pane = 0;
    app.config_hosts = vec![ConfigHostRow {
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
    app.jobs = vec![ops::JobRow {
        id: "01JQZ0000000000000000000".to_owned(),
        run_id: None,
        host: "edge".to_owned(),
        status: JobStatus::Running,
        tag: None,
        manifest: Some("sweep".to_owned()),
        gang: None,
        liveness_error: None,
    }];
    app.ledger = vec![LedgerRow {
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
    app.config_hosts = vec![ConfigHostRow {
        name: "edge".to_owned(),
        addr: "edge.example".to_owned(),
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        no_exec: false,
        probe: None,
    }];
    app.checks = vec![
        CheckRow {
            name: "state".to_owned(),
            verdict: "ok".to_owned(),
            detail: "/home/x/.local/state/spacedeck".to_owned(),
        },
        CheckRow {
            name: "ssh-agent".to_owned(),
            verdict: "warn".to_owned(),
            detail: "SSH_AUTH_SOCK is not set".to_owned(),
        },
    ];
    let screen = screen(&app);
    assert!(screen.contains("Checks"), "{screen}");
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
        SessionRow {
            host: "edge".to_owned(),
            name: "main".to_owned(),
            backend: "zellij".to_owned(),
            exited: false,
        },
        SessionRow {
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
    app.config_hosts = vec![ConfigHostRow {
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
    assert!(screen.contains("n new host"), "{screen}");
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

    app.theme = Theme::Mono;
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

/// A failed profiles read is not "no sync profiles configured" (,
/// The pane reports a failed read, and a good read clears it.
#[test]
fn a_failed_profiles_read_is_not_drawn_as_none_configured() {
    let mut app = App::new(Vec::new());
    app.view = View::Sync;
    app.load_failed(View::Sync, "the server refused the token");
    let screen = screen(&app);
    assert!(!screen.contains("No sync profiles."), "{screen}");
    assert!(screen.contains("Sync profile read failed"), "{screen}");
    assert!(screen.contains("the server refused the token"), "{screen}");

    app.load_errors.remove(&View::Sync);
    assert!(screen_sized(&app, 100, 20).contains("No sync profiles."));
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
    app.on_key(Key::Char(':'));
    for c in "help".chars() {
        app.on_key(Key::Char(c));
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
    app.on_key(Key::Char('j'));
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
        Effect::RefreshFleet,
        None,
        None,
        Some("wake".to_owned()),
    );
    for (width, height) in [(60, 20), (40, 15)] {
        let screen = screen_sized(&app, width, height);
        assert!(screen.contains("y: approve"), "{width}: {screen}");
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
    app.absorb_jobs_listing(ops::Listing {
        rows: Vec::new(),
        unreachable: 5,
    });
    let screen = screen_sized(&app, 100, 20);
    assert!(!screen.contains("no active jobs"), "{screen}");
    assert!(screen.contains("Unanswered hosts: 5"), "{screen}");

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
    app.on_key(Key::Char('j'));
    let screen = screen_sized(&app, 100, 20);
    assert!(screen.contains("Session listing failed"), "{screen}");
    assert!(screen.contains("Sessions —"), "the title stays: {screen}");

    let mut app = App::new(Vec::new());
    app.load_failed(View::Fleet, "server gone");
    assert!(screen_sized(&app, 100, 20).contains("Fleet read failed"));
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
    app.absorb_sync_result(Synced {
        schema: "spacedeck/v1".to_owned(),
        ok: false,
        profile: "dots".to_owned(),
        direction: "push".to_owned(),
        hosts: vec!["node1".to_owned()],
        results: vec![SyncResult {
            host: "node1".to_owned(),
            ok: false,
            exit: 255,
            files: None,
            truncated: false,
        }],
        summary: SyncSummary {
            total: 1,
            ok: 0,
            failed: 1,
        },
    });
    assert!(app.alarm);
    let screen = screen_sized(&app, 100, 20);
    assert!(screen.contains("last run failed 1/1"), "{screen}");
    assert!(!screen.contains("idle"), "{screen}");
    app.on_key(Key::Char('d'));
    let screen = screen_sized(&app, 100, 20);
    assert!(screen.contains("node1"), "{screen}");
    assert!(screen.contains("rsync exit 255"), "{screen}");
}

/// A host that never ran shows its status and reason in the Run table.
#[test]
fn an_unreachable_run_row_says_unreachable_and_why() {
    let mut app = App::new(Vec::new());
    app.view = View::Run;
    app.absorb_stream_event(&StreamEvent::HostDone {
        schema: "spacedeck/v1".to_owned(),
        host: "hang".to_owned(),
        exit: None,
        status: HostStatus::Unreachable,
        duration_ms: 30_000,
        error: Some("did not finish the SSH handshake".to_owned()),
        retryable: None,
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
    assert_eq!(super::ellipsis("甲乙丙", 4), "甲…");
    assert_eq!(super::ellipsis("甲乙丙", 6), "甲乙丙");
    assert_eq!(super::ellipsis("e\u{301}xyz", 3), "e\u{301}x…");
    assert_eq!(super::ellipsis("a\u{1F1F1}\u{1F1FA}bc", 3), "a…");
    assert_eq!(super::ellipsis("node[1-8]", 7), "node[1…");
    assert_eq!(super::ellipsis("abc", 0), "");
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

/// Whether the row of the rendered screen that contains `needle` is drawn
/// reversed, the way a table marks its cursor.
fn row_is_reversed(app: &App, needle: &str) -> Option<bool> {
    let backend = TestBackend::new(110, 24);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|frame| draw(frame, app)).unwrap();
    let buffer = terminal.backend().buffer().clone();
    for y in 0..buffer.area.height {
        let line: String = (0..buffer.area.width)
            .map(|x| buffer[(x, y)].symbol())
            .collect();
        if let Some(byte) = line.find(needle) {
            let column = u16::try_from(line[..byte].chars().count()).unwrap();
            return Some(
                buffer[(column, y)]
                    .style()
                    .add_modifier
                    .contains(Modifier::REVERSED),
            );
        }
    }
    None
}

/// With no manifest files the picker says where they are looked for and how
/// to go on without one. With files it lists them, marks the ones submitted
/// before, and puts the cursor on the selected one.
#[test]
fn the_submit_picker_lists_manifests_or_says_where_none_were_found() {
    let mut app = App::new(Vec::new());
    app.view = View::Jobs;
    app.overlay = Overlay::Submit;
    let empty = screen_sized(&app, 110, 24);
    assert!(empty.contains("No files in [tui] manifest_dirs"), "{empty}");
    assert!(empty.contains("m: inline TOML"), "{empty}");
    assert!(empty.contains("t: token"), "{empty}");
    assert!(!empty.contains("plan preview"), "{empty}");

    app.manifests = vec!["sweep.toml".to_owned(), "nightly.toml".to_owned()];
    app.manifest_cursor = 1;
    app.history = vec![ops::HistoryRow {
        at: "2026-01-01T00:00:00Z".to_owned(),
        action: "submit".to_owned(),
        on: "edge".to_owned(),
        argv: vec!["sweep.toml".to_owned()],
        plan_only: false,
    }];
    let listed = screen_sized(&app, 110, 24);
    assert!(listed.contains("recent  sweep.toml"), "{listed}");
    assert!(listed.contains("nightly.toml"), "{listed}");
    assert!(!listed.contains("recent  nightly.toml"), "{listed}");
    assert!(listed.contains("drain off"), "{listed}");
    assert!(
        !listed.contains("No files in [tui] manifest_dirs"),
        "{listed}"
    );
    assert_eq!(row_is_reversed(&app, "nightly.toml"), Some(true));
    assert_eq!(row_is_reversed(&app, "sweep.toml"), Some(false));
}

/// A returned plan is shown under the picker with the token it must be
/// confirmed with and when that token stops being accepted; a plan that
/// carries neither says so rather than leaving the line out.
#[test]
fn the_submit_plan_preview_shows_its_token_expiry_and_lines() {
    let mut app = App::new(Vec::new());
    app.view = View::Jobs;
    app.overlay = Overlay::Submit;
    app.manifests = vec!["sweep.toml".to_owned()];
    app.submit_plan_lines = vec!["gang matrix: 2 job(s)".to_owned(), "hosts: edge".to_owned()];
    let bare = screen_sized(&app, 110, 30);
    assert!(bare.contains("plan"), "{bare}");
    assert!(bare.contains("token: -  expiry: -"), "{bare}");
    assert!(bare.contains("gang matrix: 2 job(s)"), "{bare}");
    assert!(bare.contains("hosts: edge"), "{bare}");

    app.submit_plan_token = Some("plan-1".to_owned());
    app.submit_plan_expires_at = Some(1_700_000_000);
    let held = screen_sized(&app, 110, 30);
    assert!(
        held.contains("token: plan-1  expires: 1700000000"),
        "{held}"
    );
}

/// While inline TOML is being typed the picker shows the text in the field,
/// not the text last kept, and the status line names how to leave it.
#[test]
fn inline_toml_being_typed_is_shown_in_place_of_the_kept_text() {
    let mut app = App::new(Vec::new());
    app.view = View::Jobs;
    app.overlay = Overlay::Submit;
    app.submit_text_mode = true;
    app.submit_text = "name = 'kept'".to_owned();
    app.input = Some(Input {
        kind: InputKind::SubmitText,
        buffer: "  name = 'typed'".to_owned(),
    });
    let screen = screen_sized(&app, 110, 24);
    assert!(screen.contains("│  name = 'typed'"), "{screen}");
    assert!(!screen.contains("name = 'kept'"), "{screen}");
    assert!(screen.contains("manifest:  name = 'typed'▏"), "{screen}");
    assert!(screen.contains("enter: newline"), "{screen}");
    assert!(screen.contains("esc: done"), "{screen}");
}

/// The status line names the field being typed into, so the same letters
/// read as a filter, a command, a search or a token.
#[test]
fn the_status_line_names_the_field_being_typed_into() {
    let fields = [
        (InputKind::Filter, "/"),
        (InputKind::Command, ":"),
        (InputKind::LogSearch, "search:"),
        (InputKind::Run(RunField::Command), "field:"),
        (InputKind::SyncOn, "--on:"),
        (InputKind::SubmitToken, "token:"),
        (InputKind::SubmitText, "manifest:"),
    ];
    for (kind, prefix) in fields {
        let mut app = App::new(Vec::new());
        app.input = Some(Input {
            kind: kind.clone(),
            buffer: "typed".to_owned(),
        });
        let screen = screen_sized(&app, 100, 20);
        let line = screen
            .lines()
            .find(|line| line.contains("typed▏"))
            .unwrap_or_default();
        assert!(
            line.trim_start().starts_with(&format!("{prefix}typed▏")),
            "{kind:?}: {screen}"
        );
        assert!(!line.contains("?: keys"), "{kind:?}: {line}");
    }
}

/// The width of the host cell the Fleet table drew for `prefix`'s row,
/// ellipsis included.
fn fleet_label_cells(app: &App, width: u16, prefix: &str) -> usize {
    let rendered = screen_sized(app, width, 12);
    let row = rendered
        .lines()
        .find(|line| line.contains(prefix) && line.split_whitespace().any(|cell| cell == "up"))
        .unwrap_or_else(|| panic!("no fleet row for {prefix}:\n{rendered}"));
    let start = row.find(prefix).unwrap();
    let cell = row[start..].split_whitespace().next().unwrap();
    assert!(cell.ends_with('…'), "the host cell was not cut: {cell:?}");
    cell.chars().count()
}

/// The host column gets what the other columns leave, and each optional
/// column, once shown, takes its share from it: a long host name is cut
/// exactly where the remaining room ends at every width tier.
#[test]
fn a_long_host_name_gets_only_the_room_the_other_fleet_columns_leave() {
    let name = "abcdefghijklmnopqrstuvwxyz0123456789ABCD";
    let mut app = App::new(Vec::new());
    app.absorb_fleet(vec![sample(name, true)]);
    // Inner width, then the columns beside the host: state, load and padding
    // (18), memory and disk (26), GPU (11), trend (21), jobs (12) and free (17).
    for (inner, free, room) in [
        (70_u16, false, 70_usize - 18 - 26 - 11),
        (90, false, 90 - 18 - 26 - 11 - 21),
        (100, false, 100 - 18 - 26 - 11 - 21 - 12),
        (87, true, 87 - 18 - 26 - 11 - 17),
    ] {
        app.show_free = free;
        assert_eq!(
            fleet_label_cells(&app, inner + 2, "abcdefgh"),
            room,
            "inner {inner}, free {free}"
        );
    }
}

/// Whether the Fleet table row of `host` is drawn reversed.
fn fleet_row_is_reversed(app: &App, host: &str) -> bool {
    let backend = TestBackend::new(110, 24);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|frame| draw(frame, app)).unwrap();
    let buffer = terminal.backend().buffer().clone();
    (0..buffer.area.height)
        .find_map(|y| {
            let line: String = (0..buffer.area.width)
                .map(|x| buffer[(x, y)].symbol())
                .collect();
            let mut cells = line.split(|c: char| c == '│' || c.is_whitespace());
            let first = cells.find(|cell| !cell.is_empty())?;
            let state = |cell: &str| matches!(cell, "up" | "unreachable");
            (first == host && line.split_whitespace().any(state)).then(|| {
                let column =
                    u16::try_from(line[..line.find(host).unwrap()].chars().count()).unwrap();
                buffer[(column, y)]
                    .style()
                    .add_modifier
                    .contains(Modifier::REVERSED)
            })
        })
        .unwrap_or_else(|| panic!("no fleet row for {host}:\n{}", screen_sized(app, 110, 24)))
}

/// The cursor row of the Fleet table is reversed, and only that row.
#[test]
fn only_the_selected_fleet_row_is_reversed() {
    let mut app = App::new(Vec::new());
    app.absorb_fleet(vec![sample("alpha", true), sample("bravo", false)]);
    app.host_cursor = 0;
    assert!(fleet_row_is_reversed(&app, "alpha"));
    assert!(!fleet_row_is_reversed(&app, "bravo"));
    app.host_cursor = 1;
    assert!(!fleet_row_is_reversed(&app, "alpha"));
    assert!(fleet_row_is_reversed(&app, "bravo"));
}

/// The foreground of the first cell of `needle` on the rendered screen.
fn cell_colour(app: &App, needle: &str) -> Option<Color> {
    let backend = TestBackend::new(110, 24);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal.draw(|frame| draw(frame, app)).unwrap();
    let buffer = terminal.backend().buffer().clone();
    (0..buffer.area.height).find_map(|y| {
        let line: String = (0..buffer.area.width)
            .map(|x| buffer[(x, y)].symbol())
            .collect();
        let byte = line.find(needle)?;
        let column = u16::try_from(line[..byte].chars().count()).unwrap();
        Some(buffer[(column, y)].style().fg.unwrap_or(Color::Reset))
    })
}

/// A Run row that exited zero reads as good and any other as bad; the cursor
/// row alone is reversed.
#[test]
fn run_rows_are_coloured_by_exit_and_reversed_only_at_the_cursor() {
    let mut app = App::new(Vec::new());
    app.view = View::Run;
    app.run_results = vec![
        RunRow {
            hosts: "zeroexit".to_owned(),
            exit: Some(0),
            output: "fine\n".to_owned(),
        },
        RunRow {
            hosts: "oneexit".to_owned(),
            exit: Some(1),
            output: "broke\n".to_owned(),
        },
    ];
    let palette = super::Palette::of(&app);
    assert_ne!(palette.good, palette.bad);
    assert_eq!(cell_colour(&app, "zeroexit"), Some(palette.good));
    assert_eq!(cell_colour(&app, "oneexit"), Some(palette.bad));

    app.result_cursor = 0;
    assert_eq!(row_is_reversed(&app, "zeroexit"), Some(true));
    assert_eq!(row_is_reversed(&app, "oneexit"), Some(false));
    app.result_cursor = 1;
    assert_eq!(row_is_reversed(&app, "zeroexit"), Some(false));
    assert_eq!(row_is_reversed(&app, "oneexit"), Some(true));
}

/// A host that printed something before it failed shows that output; its
/// reason takes the output cell only when there was no output at all.
#[test]
fn a_failed_host_with_output_shows_the_output_not_the_reason() {
    use spacedeck::contract::Stream;
    let mut app = App::new(Vec::new());
    app.view = View::Run;
    for (host, line) in [("talker", Some("partial-answer")), ("silent", None)] {
        if let Some(line) = line {
            app.absorb_stream_event(&StreamEvent::line(host, Stream::Stdout, line));
        }
        app.absorb_stream_event(&StreamEvent::HostDone {
            schema: "spacedeck/v1".to_owned(),
            host: host.to_owned(),
            exit: None,
            status: HostStatus::Failed,
            duration_ms: 1,
            error: Some(format!("{host}-reason")),
            retryable: None,
        });
    }
    let rendered = screen_sized(&app, 110, 24);
    assert!(rendered.contains("partial-answer"), "{rendered}");
    assert!(!rendered.contains("talker-reason"), "{rendered}");
    assert!(rendered.contains("silent-reason"), "{rendered}");
}

/// The refresh countdown is hidden while a field has focus or an overlay is
/// up, except a peek that is being re-read on the Sessions view.
#[test]
fn the_countdown_hides_while_the_refresh_is_paused() {
    let detail = || Overlay::Detail {
        title: "peek".to_owned(),
        body: vec!["pane text".to_owned()],
    };
    let mut app = App::new(Vec::new());
    app.schedule_refresh(1_000, Duration::from_secs(5));
    assert!(screen_sized(&app, 110, 24).contains("refresh in 5s"));

    app.input = Some(Input {
        kind: InputKind::Filter,
        buffer: String::new(),
    });
    assert!(!screen_sized(&app, 110, 24).contains("refresh in"));
    app.input = None;

    // A detail overlay pauses the refresh on any view but a re-read peek.
    for (view, repeek, paused) in [
        (View::Fleet, false, true),
        (View::Fleet, true, true),
        (View::Sessions, false, true),
        (View::Sessions, true, false),
    ] {
        app.view = view;
        app.repeek = repeek;
        app.overlay = detail();
        let rendered = screen_sized(&app, 110, 24);
        assert_eq!(
            !rendered.contains("refresh in 5s"),
            paused,
            "{view:?} repeek {repeek}: {rendered}"
        );
    }
}

/// The footer gives the whole key reminder when it fits beside the status,
/// and only the two keys that lead to the rest when it does not.
#[test]
fn the_full_key_reminder_is_shown_exactly_when_it_fits() {
    let mut app = App::new(Vec::new());
    app.status = "ready".to_owned();
    let wide = screen_sized(&app, 110, 24);
    assert!(
        wide.contains("/: filter  :: command  tab: view  q: quit"),
        "{wide}"
    );

    app.status = "s".repeat(50);
    let narrow = screen_sized(&app, 80, 24);
    assert!(!narrow.contains("tab: view"), "{narrow}");
    assert!(narrow.contains("?: keys  q: quit"), "{narrow}");
}
