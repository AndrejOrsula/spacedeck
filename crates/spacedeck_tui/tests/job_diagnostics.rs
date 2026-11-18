//! Native job-detail rendering proof.

use std::env;

#[path = "support/job_diagnostics.rs"]
mod job_diagnostics;

fn capture_rows(app: &spacedeck_tui::App, width: u16, height: u16) -> String {
    let rows = job_diagnostics::native_rows(app, width, height);
    if env::var_os("SPACEDECK_PRINT_FRAMES").is_some() {
        println!("job diagnostics {width}x{height}\n{rows}\n");
    }
    rows
}

#[test]
fn job_diagnostics_context_and_stderr_tail_scroll_at_wide_and_narrow_sizes() {
    job_diagnostics::verify(|_, app, width, height| capture_rows(app, width, height));
}

#[test]
fn job_diagnostics_detail_scroll_keys_reach_the_final_fact() {
    job_diagnostics::verify_key_scroll(capture_rows);
}
