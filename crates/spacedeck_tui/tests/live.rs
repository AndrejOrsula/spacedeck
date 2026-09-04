//! The cockpit, rendered against a real fleet.
//!
//! Ignored by default and env-gated, like every other live test here: the
//! canned tests prove the view logic, and this proves the wiring between it and
//! an actual host. What it catches is the class of bug no fixture can — a
//! telemetry field that is always `None` in practice, a job table that comes
//! back empty because the poll used the wrong scope.

#![cfg(feature = "native")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use ratatui::backend::TestBackend;
use ratatui::Terminal;
use spacedeck::ssh::{HostKeyPolicy, SshTransport};
use spacedeck::Inventory;
use spacedeck_tui::{App, FleetOps, NativeOps, View};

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
    let Ok(addr) = std::env::var("SPACEDECK_LIVE_HOST") else {
        eprintln!("skipping: SPACEDECK_LIVE_HOST is not set");
        return;
    };
    let config_text = format!(
        "[hosts.live]\naddr = {addr:?}\ntags = [\"gpu\"]\n\n[sync.demo]\ndirection = \"push\"\nsources = [\"~/x\"]\nto = \"live:~/y\"\n"
    );
    let (config, inventory) = Inventory::from_toml(&config_text).unwrap();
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

    // The jobs view has to render whatever the fleet actually has, including
    // nothing at all.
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
