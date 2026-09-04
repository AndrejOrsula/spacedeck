//! The HTTP data source, against a real `spacedeck serve`.
//!
//! This is the claim made checkable: the same views, the same state machine,
//! a different data source. What it proves natively is what the browser build
//! will rely on — and it catches the mismatches a fixture cannot, like a field
//! the API spells differently from the struct that reads it.

#![cfg(all(feature = "http", feature = "native"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use ratatui::backend::TestBackend;
use ratatui::Terminal;
use spacedeck::plan::PlanStore;
use spacedeck::ssh::{HostKeyPolicy, SshTransport};
use spacedeck::Inventory;
use spacedeck_tui::{App, FleetOps, HttpOps, View};

fn screen(app: &App) -> String {
    let backend = TestBackend::new(110, 20);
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
async fn the_cockpit_renders_the_same_fleet_over_http_as_over_ssh() {
    let Ok(addr) = std::env::var("SPACEDECK_LIVE_HOST") else {
        eprintln!("skipping: SPACEDECK_LIVE_HOST is not set");
        return;
    };
    let config_text = format!("[hosts.live]\naddr = {addr:?}\ntags = [\"gpu\"]\n");
    let (config, inventory) = Inventory::from_toml(&config_text).unwrap();
    let user = std::env::var("USER").unwrap_or_else(|_| "root".to_owned());
    let transport =
        SshTransport::from_user_config(user).with_host_key_policy(HostKeyPolicy::Strict);
    let plans = PlanStore::at(std::env::temp_dir().join("spacedeck-remote-test-plans"));
    let deck = spacedeck_server::Spacedeck::new(config, inventory, transport, plans, None, None);

    // A port the operating system chooses, so two runs of this suite cannot
    // collide on a fixed one.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let router = spacedeck_server::http::router(deck, "test-token".to_owned());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let ops = HttpOps::new(&format!("http://{bound}"), "test-token").unwrap();

    let hosts = ops.fleet().await.unwrap();
    assert_eq!(hosts.len(), 1, "{hosts:?}");
    assert!(hosts[0].reachable, "the live host did not answer over HTTP");
    assert_eq!(hosts[0].host, "live");

    let mut app = App::new(Vec::new());
    app.absorb_fleet(hosts);
    let rendered = screen(&app);
    assert!(rendered.contains("live"), "{rendered}");
    assert!(rendered.contains("up"), "{rendered}");

    // The job table comes back too, even when it is empty.
    app.view = View::Jobs;
    app.absorb_jobs(ops.jobs(false).await.unwrap().rows);
    assert!(screen(&app).contains("Jobs"));

    // And a wrong token is a message a person can act on, not a parse error.
    let bad = HttpOps::new(&format!("http://{bound}"), "wrong").unwrap();
    let error = bad.fleet().await.unwrap_err();
    assert!(error.contains("token"), "{error}");

    server.abort();
}
