//! Per-host transfer previews through the real shared confirmation renderer.

#[path = "support/sync_confirmation.rs"]
mod support;

#[test]
fn every_sync_transfer_is_visible_and_approval_keeps_its_request() {
    support::verify(support::native_rows);
}
