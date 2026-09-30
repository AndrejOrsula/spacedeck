//! Real answers rendered through the browser DOM backend.

#![cfg(target_arch = "wasm32")]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

#[path = "../../spacedeck_tui/tests/support/success_recording.rs"]
mod success_recording;

#[path = "../../spacedeck_tui/tests/support/sync_confirmation.rs"]
mod sync_confirmation;

#[path = "../../spacedeck_tui/tests/support/plan_confirmation.rs"]
mod plan_confirmation;

#[path = "../../spacedeck_tui/tests/support/fleet_capability.rs"]
mod fleet_capability;

#[path = "../../spacedeck_tui/tests/support/liveness_diagnostic.rs"]
mod liveness_diagnostic;

#[path = "../../spacedeck_tui/tests/support/job_diagnostics.rs"]
mod job_diagnostics;

#[path = "../../spacedeck_tui/tests/support/gpu_memory.rs"]
mod gpu_memory;

#[path = "../../spacedeck_tui/tests/support/gpu_recovery.rs"]
mod gpu_recovery;

use ratzilla::DomBackend;
use ratzilla::ratatui::backend::Backend;
use ratzilla::ratatui::layout::{Rect, Size};
use ratzilla::ratatui::{Terminal, TerminalOptions, Viewport};
use spacedeck_tui::App;
use wasm_bindgen_test::wasm_bindgen_test;

wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_browser);

const WIDTH: u16 = 110;
const HEIGHT: u16 = 20;
const HOST_STYLE: &str = "position:absolute;left:0;top:0;margin:0;padding:0;border:0;\
    box-sizing:content-box;overflow:hidden;font:14px monospace;line-height:normal;";

/// Removes only this test's host, including during assertion unwinding.
struct DomHost(web_sys::Element);

impl DomHost {
    fn new(id: &str, columns: u16, rows: u16) -> Self {
        let document = web_sys::window().unwrap().document().unwrap();
        assert!(document.get_element_by_id(id).is_none());
        let element = document.create_element("div").unwrap();
        element.set_id(id);
        element.set_attribute("style", HOST_STYLE).unwrap();
        document.body().unwrap().append_child(&element).unwrap();
        let host = Self(element);

        // Match DomBackend's own cell probe. A fractional-cell margin avoids
        // CSS pixel rounding dropping the final column or row; the backend's
        // measured cell count is asserted before drawing.
        let pre = document.create_element("pre").unwrap();
        pre.set_attribute("style", "margin:0;padding:0;border:0;line-height:normal;")
            .unwrap();
        let span = document.create_element("span").unwrap();
        span.set_text_content(Some("█"));
        span.set_attribute("style", "display:inline-block;width:1ch;")
            .unwrap();
        pre.append_child(&span).unwrap();
        host.0.append_child(&pre).unwrap();
        let cell = span.get_bounding_client_rect();
        assert!(cell.width() > 0.0 && cell.height() > 0.0);
        let width = (f64::from(columns) + 0.25) * cell.width();
        let height = (f64::from(rows) + 0.25) * cell.height();
        pre.remove();
        host.0
            .set_attribute(
                "style",
                &format!("{HOST_STYLE}width:{width}px;height:{height}px;"),
            )
            .unwrap();
        host
    }

    fn rows(&self, height: u16) -> String {
        let grid = self.0.first_element_child().expect("rendered DOM grid");
        let mut row = grid.first_element_child();
        let mut rows = Vec::new();
        while let Some(element) = row {
            rows.push(element.text_content().expect("rendered row text"));
            row = element.next_element_sibling();
        }
        assert_eq!(rows.len(), usize::from(height));
        rows.join("\n")
    }
}

impl Drop for DomHost {
    fn drop(&mut self) {
        self.0.remove();
    }
}

fn render_dom(name: &str, app: &App) -> String {
    render_dom_sized(name, app, WIDTH, HEIGHT)
}

fn render_dom_sized(name: &str, app: &App, width: u16, height: u16) -> String {
    let id = format!("spacedeck-x4-{name}");
    let host = DomHost::new(&id, width, height);
    let rows = {
        let mut backend = DomBackend::new_by_id(&id).expect("create DomBackend");
        assert_eq!(
            backend.window_size().unwrap().columns_rows,
            Size::new(width, height),
            "fixed browser geometry for {name}"
        );
        let mut terminal = Terminal::with_options(
            backend,
            TerminalOptions {
                viewport: Viewport::Fixed(Rect::new(0, 0, width, height)),
            },
        )
        .unwrap();
        terminal
            .draw(|frame| spacedeck_tui::view::draw(frame, app))
            .unwrap();
        host.rows(height)
    }; // Drop the backend and its resize listener before removing the host.
    drop(host);
    assert!(
        web_sys::window()
            .unwrap()
            .document()
            .unwrap()
            .get_element_by_id(&id)
            .is_none()
    );
    rows
}

#[wasm_bindgen_test]
fn browser_private_run_form_matches_native_masked_rows() {
    use spacedeck_tui::app::{Face, Input, InputKind, RunField, View};

    let mut app = App::new(Vec::new());
    app.face = Face::Browser;
    app.view = View::Run;
    "TOKEN='private-run-sentinel' MODE=fast".clone_into(&mut app.run_env);
    for width in [100, 50] {
        for editing in [false, true] {
            app.input = editing.then(|| Input {
                kind: InputKind::Run(RunField::Env),
                buffer: "TOKEN='private-edit-sentinel'".to_owned(),
            });
            let rows = render_dom_sized("private-run", &app, width, HEIGHT);
            assert_eq!(rows, plan_confirmation::native_rows(&app, width, HEIGHT));
            assert!(rows.contains("TOKEN=[redacted]"), "{rows}");
            assert!(!rows.contains("private-run-sentinel"), "{rows}");
            assert!(!rows.contains("private-edit-sentinel"), "{rows}");
            wasm_bindgen_test::console_log!(
                "private Run {width}x{HEIGHT}, editing={editing}\n{rows}"
            );
        }
    }
}

#[wasm_bindgen_test]
fn recorded_success_matches_native_jobs_detail_and_log_rows() {
    let apps = success_recording::apps();
    let native = success_recording::native_rows();
    for (name, app, expected) in [
        ("jobs", &apps.jobs, &native.jobs),
        ("detail", &apps.detail, &native.detail),
        ("stdout", &apps.logs, &native.logs),
        ("stderr", &apps.stderr, &native.stderr),
    ] {
        let rendered = render_dom(name, app);
        assert_eq!(&rendered, expected, "{name}: DOM differs from TestBackend");
        let marker = if name == "stderr" {
            "x4-stderr"
        } else {
            "x4-success"
        };
        assert!(
            rendered.contains(marker),
            "{name}: missing real answer\n{rendered}"
        );
    }
}

#[wasm_bindgen_test]
fn sync_confirmation_matches_native_rows_and_preserves_approval() {
    sync_confirmation::verify(|app| {
        let rows = render_dom("sync-confirmation", app);
        assert_eq!(rows, sync_confirmation::native_rows(app));
        rows
    });
}

#[wasm_bindgen_test]
fn plan_confirmation_matches_native_rows_at_wide_and_narrow_sizes() {
    plan_confirmation::verify(|app, width, height| {
        let rows = render_dom_sized(&format!("plan-confirmation-{width}"), app, width, height);
        assert_eq!(
            rows,
            plan_confirmation::native_rows(app, width, height),
            "plan confirmation DOM differs from TestBackend at {width} columns"
        );
        rows
    });
}

#[wasm_bindgen_test]
fn measured_fleet_support_matches_native_wide_and_narrow_rows() {
    fleet_capability::verify(|app, width, height| {
        let rows = render_dom_sized("fleet-capability", app, width, height);
        assert_eq!(rows, fleet_capability::native_rows(app, width, height));
        rows
    });
}

#[wasm_bindgen_test]
fn selected_job_liveness_diagnostic_matches_native_wide_and_narrow_rows() {
    liveness_diagnostic::verify(|name, app, width, height| {
        let rows = render_dom_sized(&format!("liveness-{name}-{width}"), app, width, height);
        assert_eq!(
            rows,
            liveness_diagnostic::native_rows(app, width, height),
            "{name} at {width}: DOM differs from TestBackend"
        );
        rows
    });
}

#[wasm_bindgen_test]
fn job_diagnostics_context_and_stderr_tail_match_native_rows() {
    job_diagnostics::verify(|name, app, width, height| {
        let rows = render_dom_sized(
            &format!("job-diagnostics-{name}-{width}"),
            app,
            width,
            height,
        );
        assert_eq!(
            rows,
            job_diagnostics::native_rows(app, width, height),
            "{name} at {width}: DOM differs from TestBackend"
        );
        rows
    });
}

#[wasm_bindgen_test]
fn job_diagnostics_scroll_keys_reach_the_final_fact() {
    job_diagnostics::verify_key_scroll(|app, width, height| {
        let id = format!("job-diagnostics-scroll-{width}");
        render_dom_sized(&id, app, width, height)
    });
}

#[wasm_bindgen_test]
fn gpu_memory_states_match_native_wide_and_narrow_rows() {
    gpu_memory::verify(|app, width, height| {
        let rows = render_dom_sized(&format!("gpu-memory-{width}"), app, width, height);
        assert_eq!(
            rows,
            gpu_memory::native_rows(app, width, height),
            "GPU memory DOM differs from TestBackend at {width} columns"
        );
        rows
    });
}

#[wasm_bindgen_test]
fn host_detail_scroll_reaches_all_gpu_cards_like_native() {
    gpu_memory::verify_host_detail(|app, width, height| {
        let rows = render_dom_sized(&format!("gpu-memory-detail-{width}"), app, width, height);
        assert_eq!(
            rows,
            gpu_memory::native_rows(app, width, height),
            "GPU memory detail DOM differs from TestBackend at {width} columns"
        );
        rows
    });
}

#[wasm_bindgen_test]
fn gpu_recovery_states_match_native_wide_and_narrow_rows() {
    gpu_recovery::verify(|app, width, height| {
        let rows = render_dom_sized(&format!("gpu-recovery-{width}"), app, width, height);
        assert_eq!(
            rows,
            gpu_recovery::native_rows(app, width, height),
            "GPU recovery DOM differs from TestBackend at {width} columns"
        );
        rows
    });
}

#[wasm_bindgen_test]
fn gpu_recovery_card_reasons_scroll_like_native() {
    gpu_recovery::verify_host_detail(|app, width, height| {
        let rows = render_dom_sized(&format!("gpu-recovery-detail-{width}"), app, width, height);
        assert_eq!(
            rows,
            gpu_recovery::native_rows(app, width, height),
            "GPU recovery detail DOM differs from TestBackend at {width} columns"
        );
        rows
    });
}
