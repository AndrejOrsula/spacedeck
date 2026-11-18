//! Shared job-diagnostic detail fixture for native and browser rendering.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use spacedeck::inventory::Theme;
use spacedeck::job::{JobStatus, LifecycleEvent};
use spacedeck::job_diagnostics;
use spacedeck::job_diagnostics::TelemetryContext;
use spacedeck::ring::{GpuPoint, Point};
use spacedeck::telemetry::GpuProcess;
use spacedeck_tui::app::Face;
use spacedeck_tui::ops::{JobDetail, JobRow};
use spacedeck_tui::{App, Key, View};

#[cfg(not(target_arch = "wasm32"))]
use ratatui::Terminal;
#[cfg(not(target_arch = "wasm32"))]
use ratatui::backend::TestBackend;
#[cfg(target_arch = "wasm32")]
use ratzilla::ratatui::Terminal;
#[cfg(target_arch = "wasm32")]
use ratzilla::ratatui::backend::TestBackend;
use spacedeck::job;
use spacedeck_tui::view;

const JOB_ID: &str = "sd-01JDIAGNOSTIC0000000000000";
const HOST: &str = "target";

/// A completed job with a long context and bounded stderr tail.
pub fn detail() -> App {
    use std::fmt::Write as _;

    let mut app = App::new(Vec::new());
    app.view = View::Jobs;
    app.now_ms = Some(1_700_000_000_000);
    app.theme = Theme::Mono;
    app.face = Face::Browser;
    app.absorb_jobs(vec![JobRow {
        id: JOB_ID.to_owned(),
        run_id: None,
        host: HOST.to_owned(),
        tag: Some("diagnostic".to_owned()),
        manifest: Some("d081-diagnostic".to_owned()),
        gang: None,
        status: JobStatus::Exited(17),
        liveness_error: None,
    }]);
    app.job_cursor = 0;
    let mut stderr_tail = String::new();
    for index in 0..20 {
        writeln!(&mut stderr_tail, "stderr-{index:02}").expect("stderr fixture writes");
    }
    app.show_job_detail(&JobDetail {
        id: JOB_ID.to_owned(),
        host: HOST.to_owned(),
        status: "exited:17".to_owned(),
        tag: Some("diagnostic".to_owned()),
        manifest: Some("d081-diagnostic".to_owned()),
        exit: Some(17),
        result_line: Some("result: diagnostic".to_owned()),
        events: (0..15)
            .map(|index| LifecycleEvent {
                event: format!("event_{index}"),
                schema: job::LIFECYCLE_EVENT_SCHEMA.to_owned(),
            })
            .collect(),
        telemetry_context: Some(context()),
        stderr_tail: Some(stderr_tail),
        stderr_tail_truncated: true,
        ..JobDetail::default()
    });
    "recorded job diagnostics".clone_into(&mut app.status);
    app
}

fn context() -> TelemetryContext {
    let points = (1..=20_u64)
        .map(|second| Point {
            at: second * 1_000,
            reachable: true,
            load: Some(f64::from(u32::try_from(second).expect("second fits")) / 2.0),
            mem_pct: Some(u32::try_from(20 + second).expect("memory fits")),
            gpus: (0..8_u32)
                .map(|index| GpuPoint {
                    index,
                    util: (index * 7 + u32::try_from(second).expect("second fits")) % 101,
                    temp: 40,
                    util_unknown: false,
                    temp_unknown: false,
                })
                .collect(),
            gpu_procs: 8,
            gpu_procs_unknown: false,
            sampled_by: Some(if second % 2 == 0 {
                "native".to_owned()
            } else {
                "cli".to_owned()
            }),
            processes: Some(
                (0..8_u32)
                    .map(|pid| GpuProcess {
                        gpu: Some(pid),
                        pid: pid + 1000,
                        user: Some(format!("user-{pid}")),
                        command: format!("process-{pid}"),
                        memory_mb: Some(u64::from(pid + 1) * 10),
                    })
                    .collect(),
            ),
        })
        .collect::<Vec<_>>();
    job_diagnostics::summarize(
        &points,
        Some("1970-01-01T00:00:01Z"),
        Some("1970-01-01T00:00:20Z"),
        1_700_000_000_000,
        "native",
    )
}

/// Exact `TestBackend` reference, including trailing spaces.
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

/// Render enough scroll positions to inspect the full diagnostic detail.
pub fn verify(mut render: impl FnMut(&str, &App, u16, u16) -> String) {
    for width in [110, 40] {
        let mut combined = String::new();
        let mut previous = None;
        let mut changed = false;
        for offset in [
            0, 8, 16, 24, 32, 40, 48, 56, 64, 72, 80, 88, 96, 104, 112, 120, 128, 136, 144, 152,
            160, 168, 176, 184, 192, 208, 224, 240, 256, 320, 336, 344, 352, 360, 368, 376, 384,
            448, 512,
        ] {
            let mut app = detail();
            app.help_scroll = offset;
            let rows = render("detail", &app, width, 20);
            assert_eq!(rows, render("detail", &app, width, 20));
            if let Some(previous) = &previous {
                changed |= previous != &rows;
            }
            previous = Some(rows.clone());
            combined.push_str(&rows);
        }
        assert!(changed, "detail did not scroll at {width}");
        let flat = combined.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(
            flat.contains("telemetry samples:"),
            "missing context: {combined}"
        );
        assert!(
            flat.contains("GPU process snapshots") && flat.contains("unattributed"),
            "missing process provenance: {combined}"
        );
        assert!(
            flat.contains("64, 96 omitted"),
            "missing bounded process count: {combined}"
        );
        for field in [
            "at=20000",
            "gpu=7",
            "pid=1007",
            "user=user-7",
            "command=process-7",
            "memory_mb=80",
            "sampled_by=native",
        ] {
            assert!(
                flat.contains(field),
                "missing process detail field {field}: {combined}"
            );
        }
        assert!(
            flat.contains("stderr tail"),
            "missing stderr heading: {combined}"
        );
        assert!(
            flat.contains("stderr-00"),
            "missing stderr start: {combined}"
        );
        assert!(flat.contains("stderr-19"), "missing stderr end: {combined}");
        let mut final_app = detail();
        final_app.help_scroll = usize::MAX;
        let final_rows = render("detail-final", &final_app, width, 20);
        assert!(
            final_rows.contains("stderr tail truncated"),
            "final diagnostic fact unreachable at {width}: {final_rows}"
        );
    }
}

/// Exercise the fixture through the state-machine scroll binding.
pub fn verify_key_scroll(mut render: impl FnMut(&App, u16, u16) -> String) {
    for width in [110, 40] {
        let mut app = detail();
        let first = render(&app, width, 20);
        for _ in 0..1024 {
            app.on_key(Key::Char('j'));
        }
        let last = render(&app, width, 20);
        assert_ne!(first, last, "key scroll had no effect at {width}");
        assert!(last.contains("stderr tail truncated"), "{last}");
    }
}
