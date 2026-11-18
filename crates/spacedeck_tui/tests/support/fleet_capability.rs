//! Deterministic measured-support states shared by native and browser tests.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use spacedeck::capability::JobSupport;
use spacedeck::inventory::Theme;
use spacedeck::telemetry::HostSample;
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

/// Equal telemetry must not collapse different measured job support.
pub fn fixture() -> App {
    let mut app = App::new(Vec::new());
    app.view = View::Fleet;
    app.theme = Theme::Mono;
    app.face = Face::Browser;
    app.now_ms = Some(1_700_000_000_000);
    app.absorb_fleet(
        [
            Some(JobSupport::Supported),
            Some(JobSupport::Degraded),
            Some(JobSupport::Unsupported),
            None,
        ]
        .into_iter()
        .enumerate()
        .map(|(index, support)| HostSample {
            host: format!("node{}", index + 1),
            reachable: true,
            slots: 4,
            load: Some([0.25; 3]),
            job_support: support,
            job_support_error: support
                .is_none()
                .then(|| "capability probe timed out".to_owned()),
            ..HostSample::default()
        })
        .collect(),
    );
    app.absorb_jobs(Vec::new());
    app
}

/// Exact `TestBackend` reference, including trailing spaces.
pub fn native_rows(app: &App, width: u16, height: u16) -> String {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
    terminal.draw(|frame| view::draw(frame, app)).unwrap();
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

/// Wide and narrow views retain the selected support and diagnostic.
pub fn verify(mut render: impl FnMut(&App, u16, u16) -> String) {
    let mut app = fixture();
    for width in [110, 40] {
        for (index, support) in ["supported", "degraded", "unsupported", "unknown"]
            .into_iter()
            .enumerate()
        {
            app.host_cursor = index;
            let rows = render(&app, width, 20);
            assert_eq!(rows, render(&app, width, 20), "stable Fleet state changed");
            let text = rows.split_whitespace().collect::<Vec<_>>().join(" ");
            assert!(
                text.contains(&format!("selected host node{}: jobs {support}", index + 1)),
                "selected support disappeared at width {width}: {rows}"
            );
            for host in ["node1", "node2", "node3", "node4"] {
                assert!(
                    rows.contains(host),
                    "{host} folded into a different support: {rows}"
                );
            }
            assert!(
                !rows.contains("node[1-4]"),
                "different support folded: {rows}"
            );
            if support == "unknown" {
                assert!(text.contains("capability probe timed out"), "{rows}");
            }
        }
    }
}
