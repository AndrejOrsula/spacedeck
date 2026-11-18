//! Shared command previews through the real confirmation renderer.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::env;

#[path = "support/plan_confirmation.rs"]
mod support;

#[test]
fn every_command_is_visible_at_wide_and_narrow_confirmation_sizes() {
    support::verify(|app, width, height| {
        let rows = support::native_rows(app, width, height);
        if env::var_os("SPACEDECK_PRINT_FRAMES").is_some() {
            println!("confirmation {width}x{height}\n{rows}\n");
        }
        rows
    });
}
