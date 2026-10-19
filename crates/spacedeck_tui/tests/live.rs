//! The cockpit, rendered against a real fleet.
//!
//! Ignored by default and env-gated, like every other live test here: the
//! canned tests prove the view logic, and this proves the wiring between it and
//! an actual host. It checks real telemetry and that the jobs view can read the
//! explicitly private target root. An empty private root is not positive job
//! coverage.

#![cfg(feature = "native")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use ratatui::Terminal;
use ratatui::backend::TestBackend;
use spacedeck::Inventory;
use spacedeck::ssh::{HostKeyPolicy, SshTransport};
mod common;
use common::require_private_local_state;

use spacedeck_tui::{App, FleetOps, NativeOps, View};

fn live_target_state_root() -> String {
    format!("/tmp/spacedeck-live-tui-{}", spacedeck::job::JobId::mint())
}

fn live_config_text(addr: &str, state_root: &str) -> String {
    format!(
        "[hosts.live]\naddr = {addr:?}\nstate_root = {state_root:?}\ntags = [\"gpu\"]\n\n[defaults]\njob_retention_days = 0\n\n[sync.demo]\ndirection = \"push\"\nsources = [\"~/x\"]\nto = \"live:~/y\"\n"
    )
}

#[test]
fn live_fixture_config_uses_private_target_root_and_disables_retention() {
    let root = live_target_state_root();
    let id = root.strip_prefix("/tmp/spacedeck-live-tui-").unwrap();
    spacedeck::job::JobId::parse(id).expect("private target root contains a minted job id");
    let (config, inventory) = Inventory::from_toml(&live_config_text("host.example", &root))
        .expect("parse private live fixture config");
    assert_eq!(config.defaults.job_retention_days, 0);
    assert_eq!(
        inventory.get("live").unwrap().state_root.as_deref(),
        Some(root.as_str())
    );
}

fn screen(app: &App) -> String {
    let backend = TestBackend::new(110, 24);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| spacedeck_tui::view::draw(frame, app))
        .unwrap();
    let buffer = terminal.backend().buffer().clone();
    (0..buffer.area.height)
        .map(|y| {
            (0..buffer.area.width)
                .map(|x| buffer[(x, y)].symbol())
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
#[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST"]
async fn the_fleet_view_renders_a_real_host() {
    // NativeOps discovers local ring, usage, plan and audit stores. Keep all of
    // them inside the caller's private HOME/XDG/TMP roots before any host IO.
    require_private_local_state();
    let addr = std::env::var("SPACEDECK_LIVE_HOST")
        .expect("SPACEDECK_LIVE_HOST is required when this ignored test is selected");
    assert!(
        !addr.trim().is_empty(),
        "SPACEDECK_LIVE_HOST must name the explicitly authorized test host"
    );
    let state_root = live_target_state_root();
    let (mut config, inventory) =
        Inventory::from_toml(&live_config_text(&addr, &state_root)).unwrap();
    config.defaults.job_retention_days = 0;
    let user = std::env::var("USER").unwrap_or_else(|_| "root".to_owned());
    let transport =
        SshTransport::from_user_config(user).with_host_key_policy(HostKeyPolicy::Strict);
    let ops = NativeOps::new(config, inventory, transport).unwrap();

    let mut app = App::new(ops.sync_profiles());
    let hosts = ops.fleet().await.unwrap();
    assert_eq!(hosts.len(), 1);
    assert!(hosts[0].reachable, "the live host did not answer");
    app.absorb_fleet(hosts);

    let rendered = screen(&app);
    assert!(rendered.contains("live"), "{rendered}");
    assert!(rendered.contains("up"), "{rendered}");
    // The whole point of the grid: real numbers, not dashes where a probe
    // silently returned nothing.
    assert!(
        !rendered.contains("-              -"),
        "the fleet row is all dashes, so the probe answered nothing:\n{rendered}"
    );

    // Jobs are read from this run's fresh target root. An empty private root is
    // a valid observation, not positive coverage of the operator's jobs.
    app.view = View::Jobs;
    app.absorb_jobs(ops.jobs(false).await.unwrap().rows);
    let rendered = screen(&app);
    assert!(rendered.contains("Jobs"), "{rendered}");

    // And the sync view reads the same profiles the CLI would.
    app.view = View::Sync;
    let rendered = screen(&app);
    assert!(rendered.contains("demo"), "{rendered}");
    assert!(rendered.contains("push"), "{rendered}");
}
