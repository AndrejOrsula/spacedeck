//! Shared liveness-diagnostic fixture for native and browser rendering.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use spacedeck::inventory::Theme;
use spacedeck::job::JobStatus;
use spacedeck_tui::ops::{JobDetail, JobRow};
use spacedeck_tui::{App, View};

#[cfg(not(target_arch = "wasm32"))]
use ratatui::Terminal;
#[cfg(not(target_arch = "wasm32"))]
use ratatui::backend::TestBackend;
#[cfg(target_arch = "wasm32")]
use ratzilla::ratatui::Terminal;
#[cfg(target_arch = "wasm32")]
use ratzilla::ratatui::backend::TestBackend;
use spacedeck_tui::app::Face;
use spacedeck_tui::view;

const JOB_ID: &str = "sd-01JQZ000000000000000000000";
const HOST: &str = "target";
const REASON: &str = "process_group_liveness_unknown";

/// A selected active job whose status remains authoritative while liveness is
/// uncertain.
pub fn jobs() -> App {
    let mut app = base(View::Jobs);
    app.absorb_jobs(vec![JobRow {
        id: JOB_ID.to_owned(),
        run_id: None,
        host: HOST.to_owned(),
        tag: None,
        manifest: Some("d075-diagnostic".to_owned()),
        gang: None,
        status: JobStatus::Running,
        liveness_error: Some(REASON.to_owned()),
    }]);
    app.job_cursor = 0;
    "recorded liveness diagnostic".clone_into(&mut app.status);
    app
}

/// The same selected job after its detail response arrives.
pub fn detail() -> App {
    let mut app = jobs();
    app.show_job_detail(&JobDetail {
        id: JOB_ID.to_owned(),
        host: HOST.to_owned(),
        status: "running".to_owned(),
        liveness_error: Some(REASON.to_owned()),
        ..JobDetail::default()
    });
    app
}

/// Native `TestBackend` reference for one fixture app and geometry.
pub fn native_rows(app: &App, width: u16, height: u16) -> String {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).expect("TestBackend");
    terminal
        .draw(|frame| view::draw(frame, app))
        .expect("draw fixture");
    let buffer = terminal.backend().buffer();
    (0..height)
        .map(|y| {
            (0..width)
                .map(|x| buffer[(x, y)].symbol())
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Assert the diagnostic survives both wide and narrow rendering.
pub fn verify(mut render: impl FnMut(&str, &App, u16, u16) -> String) {
    for (name, app) in [("jobs", jobs()), ("detail", detail())] {
        for width in [110, 40] {
            let app = &app;
            let rows = render(name, app, width, 20);
            assert!(
                rows.contains(REASON),
                "{name} diagnostic disappeared at {width} columns: {rows}"
            );
            assert_eq!(
                app.selected_job()
                    .map(|job| job.status.to_string())
                    .as_deref(),
                Some("running"),
                "{name} status changed at {width} columns: {rows}"
            );
        }
    }
}

fn base(view: View) -> App {
    let mut app = App::new(Vec::new());
    app.view = view;
    app.now_ms = Some(1_700_000_000_000);
    app.theme = Theme::Mono;
    app.face = Face::Browser;
    app
}
