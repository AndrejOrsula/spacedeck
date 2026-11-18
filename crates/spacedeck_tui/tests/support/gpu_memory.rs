//! Deterministic per-card GPU memory states shared by native and browser tests.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use spacedeck::inventory::Theme;
use spacedeck::telemetry::{GpuMemoryStatus, GpuSample, HostSample};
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

fn card(
    index: u32,
    name: &str,
    total: Option<u64>,
    used: Option<u64>,
    memory: Option<GpuMemoryStatus>,
) -> GpuSample {
    GpuSample {
        index,
        name: name.to_owned(),
        memory_total_mb: total,
        memory_used_mb: used,
        memory,
        utilization_pct: index,
        utilization_unknown: false,
        temperature_c: 40 + index,
        temperature_unknown: false,
        uuid: None,
    }
}

fn old_wire_numeric_gpu() -> HostSample {
    // This is the shape a pre-server sent: no `memory` marker. Numeric
    // pairs remain supported through the model's compatibility fallback.
    serde_json::from_value(serde_json::json!({
        "host": "dgx-queue-01",
        "reachable": true,
        "slots": 4,
        "gpus": [{
            "index": 0,
            "name": "NVIDIA A100",
            "memory_total_mb": 8192,
            "memory_used_mb": 4096,
            "utilization_pct": 40,
            "temperature_c": 65
        }]
    }))
    .expect("old GPU response decodes")
}

/// Eight cards cover old numeric wire data, explicit numeric support, GB10
/// unsupported, malformed unknown and mixed unknown cards.
pub fn fixture() -> App {
    let old = old_wire_numeric_gpu();
    let mut first = HostSample {
        host: "dgx-queue-01".to_owned(),
        reachable: true,
        slots: 4,
        ..HostSample::default()
    };
    first.gpus = vec![
        old.gpus.into_iter().next().expect("old numeric card"),
        card(
            1,
            "NVIDIA GB10",
            None,
            None,
            Some(GpuMemoryStatus::Unsupported),
        ),
        card(2, "NVIDIA GB10", None, None, Some(GpuMemoryStatus::Unknown)),
        // A separately parsed number must not make an explicit unknown look
        // complete.
        card(
            3,
            "NVIDIA A100",
            Some(16_384),
            None,
            Some(GpuMemoryStatus::Unknown),
        ),
        // Numeric pairs without an explicit marker keep the old-wire fallback.
        card(4, "NVIDIA A100", Some(10_240), Some(5_120), None),
        card(
            5,
            "NVIDIA GB10",
            None,
            None,
            Some(GpuMemoryStatus::Unsupported),
        ),
        card(6, "NVIDIA GB10", None, None, Some(GpuMemoryStatus::Unknown)),
        card(
            7,
            "NVIDIA A100",
            Some(20_480),
            Some(10_240),
            Some(GpuMemoryStatus::Supported),
        ),
    ];

    let mut second = first.clone();
    "llm-a100-02".clone_into(&mut second.host);
    // Equal telemetry except for this card. Folding must preserve the
    // unsupported/unknown distinction.
    second.gpus[1].memory = Some(GpuMemoryStatus::Unknown);

    let mut app = App::new(Vec::new());
    app.view = View::Fleet;
    app.theme = Theme::Mono;
    app.face = Face::Browser;
    app.now_ms = Some(1_700_000_000_000);
    app.absorb_fleet(vec![first, second]);
    app.absorb_jobs(Vec::new());
    app
}

/// A host-detail answer layered over the current fleet snapshot.
pub fn host_detail() -> App {
    let mut app = fixture();
    app.show_host_detail(
        "dgx-queue-01".to_owned(),
        vec![
            ("addr".to_owned(), "10.0.0.11".to_owned()),
            ("tags".to_owned(), "gpu, train".to_owned()),
            ("slots".to_owned(), "4".to_owned()),
            ("gpus (declared)".to_owned(), "8".to_owned()),
            ("jobs".to_owned(), "Supported".to_owned()),
            ("uname".to_owned(), "Linux 6.8 x86_64".to_owned()),
            ("hostname".to_owned(), "dgx-queue-01".to_owned()),
            ("nproc".to_owned(), "64".to_owned()),
            ("path".to_owned(), "/usr/local/bin".to_owned()),
        ],
    );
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

/// Wide and narrow fleet views retain host selection and row identity. The
/// per-card detail facts are checked by [`verify_host_detail`].
pub fn verify(mut render: impl FnMut(&App, u16, u16) -> String) {
    let app = fixture();
    for width in [110, 40] {
        let rows = render(&app, width, 20);
        assert_eq!(rows, render(&app, width, 20), "stable Fleet state changed");
        #[cfg(not(target_arch = "wasm32"))]
        println!("--- GPU memory native frame {width}x20 ---\n{rows}");
        assert!(rows.contains("dgx-queue-01"), "{rows}");
        assert!(rows.contains("llm-a100-02"), "{rows}");
        let flat = rows.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(
            flat.contains("selected host dgx-queue-01"),
            "selected host disappeared at width {width}: {rows}"
        );
        assert!(
            !flat.contains("GPU memory gpu0"),
            "footer grew again: {rows}"
        );
        // Distinct memory availability is part of the fold key. A folded
        // rangeset would hide which host carries which card truth.
        assert!(!rows.contains("dgx-queue-[01]"), "rows folded: {rows}");
        assert!(!rows.contains("llm-a100-[02]"), "rows folded: {rows}");
    }
}

/// The existing host-detail overlay remains bounded and scrollable at both
/// widths. Every card is present in some real rendered scroll position, and
/// capability facts follow the fleet sample facts.
pub fn verify_host_detail(mut render: impl FnMut(&App, u16, u16) -> String) {
    let expected = [
        "gpu0 memory  4/8GiB",
        "gpu1 memory  n/a",
        "gpu2 memory  unknown",
        "gpu3 memory  unknown",
        "gpu4 memory  5/10GiB",
        "gpu5 memory  n/a",
        "gpu6 memory  unknown",
        "gpu7 memory  10/20GiB",
    ];
    for width in [110, 40] {
        let mut combined = String::new();
        let mut first = None;
        let mut changed = false;
        for offset in [0, 4, 8, 12, 16, 24] {
            let mut app = host_detail();
            app.help_scroll = offset;
            let rows = render(&app, width, 20);
            assert_eq!(rows, render(&app, width, 20), "unstable detail at {width}");
            #[cfg(not(target_arch = "wasm32"))]
            println!("--- GPU memory detail native frame {width}x20 offset {offset} ---\n{rows}");
            if let Some(previous) = &first {
                changed |= previous != &rows;
            } else {
                first = Some(rows.clone());
            }
            combined.push_str(&rows);
            if offset == 0 {
                assert!(
                    rows.contains("latest Fleet sample"),
                    "missing provenance: {rows}"
                );
            }
        }
        assert!(changed, "detail did not scroll at {width} columns");
        for marker in expected {
            assert!(
                combined.contains(marker),
                "card fact unreachable at {width}: {marker}\n{combined}"
            );
        }
        assert!(
            combined.contains("addr") && combined.contains("10.0.0.11"),
            "capability facts missing after fleet sample at {width}: {combined}"
        );
    }
}
