//! Measured capability presentation on wide and narrow cockpits.

#[path = "support/fleet_capability.rs"]
mod fleet_capability;

#[test]
fn fleet_support_and_probe_errors_remain_visible() {
    fleet_capability::verify(fleet_capability::native_rows);
}
