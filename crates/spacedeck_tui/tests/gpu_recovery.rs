//! Per-host GPU-recovery capacity presentation on native Fleet views.

use std::env;

#[path = "support/gpu_recovery.rs"]
mod gpu_recovery;

fn capture_rows(app: &spacedeck_tui::App, width: u16, height: u16) -> String {
    let rows = gpu_recovery::native_rows(app, width, height);
    if env::var_os("SPACEDECK_PRINT_FRAMES").is_some() {
        println!("recovery {width}x{height}\n{rows}\n");
    }
    rows
}

#[test]
fn recovery_states_and_capacity_warnings_remain_visible_wide_and_narrow() {
    gpu_recovery::verify(capture_rows);
}

#[test]
fn recovery_card_reasons_scroll_in_host_detail() {
    gpu_recovery::verify_host_detail(capture_rows);
}
