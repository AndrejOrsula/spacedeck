//! Selected-job diagnostics at native widths.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

#[path = "support/liveness_diagnostic.rs"]
mod liveness_diagnostic;

#[test]
fn selected_job_liveness_diagnostic_is_stable_wide_and_narrow() {
    liveness_diagnostic::verify(|name, app, width, height| {
        let rows = liveness_diagnostic::native_rows(app, width, height);
        assert_eq!(rows, liveness_diagnostic::native_rows(app, width, height));
        eprintln!("{name} {width}x{height}\n{rows}");
        rows
    });
}
