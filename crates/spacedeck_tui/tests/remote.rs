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
use spacedeck_tui::{App, FleetOps, HttpOps, RunAnswer, View};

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
    let plans = PlanStore::at(std::env::temp_dir().join(format!(
        "spacedeck-remote-test-plans-{}",
        std::process::id()
    )));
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
    assert!(error.message.contains("token"), "{error}");

    server.abort();
}

/// A server over hosts that will never answer, on a port the OS chooses.
///
/// No sshd and no fleet: what is being tested is the *seam* — the shapes the
/// API sends and the cockpit's reading of them — and a host that does not
/// answer exercises it as well as one that does, while running in a suite that
/// has no machines. The live test above is the other half and stays
/// `#[ignore]`d, because only a real host can show that the two data sources
/// agree about one.
async fn served() -> (String, tokio::task::JoinHandle<()>) {
    let text = r#"
[hosts.h1]
addr = "127.0.0.99"
tags = ["gpu"]

[hosts.h2]
addr = "127.0.0.98"

[hosts.h3]
addr = "127.0.0.97"

[sync.push-code]
direction = "push"
sources = ["~/code"]
into = "~/code"
"#;
    let (config, inventory) = Inventory::from_toml(text).unwrap();
    let transport = SshTransport::from_user_config("nobody".to_owned())
        .with_host_key_policy(HostKeyPolicy::Strict);
    let plans = PlanStore::at(std::env::temp_dir().join(format!(
        "spacedeck-remote-offline-plans-{}",
        std::process::id()
    )));
    let deck = spacedeck_server::Spacedeck::new(config, inventory, transport, plans, None, None);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let router = spacedeck_server::http::router(deck, "test-token".to_owned());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{bound}"), server)
}

#[tokio::test]
async fn the_http_data_source_reads_the_api_this_server_serves() {
    // The cockpit's remote backend against the router in this process. It
    // catches what a fixture cannot — a field the API spells differently from
    // the struct that reads it — and it needs no fleet to do it.
    let (base, server) = served().await;
    let ops = HttpOps::new(&base, "test-token").unwrap();

    // Every inventory host is a row, whether or not it answered. A backend
    // that dropped the unreachable ones would show a shrinking fleet as
    // machines went down, which is the opposite of what the grid is for.
    let hosts = ops.fleet().await.unwrap();
    assert_eq!(hosts.len(), 3, "{hosts:?}");
    assert!(hosts.iter().all(|h| !h.reachable), "{hosts:?}");
    assert_eq!(hosts[0].host, "h1");

    // And they render: the view layer does not know which backend it is on,
    // which is the acceptance criterion.
    let mut app = App::new(Vec::new());
    app.absorb_fleet(hosts);
    let rendered = screen(&app);
    assert!(
        rendered.contains("h1") && rendered.contains("h2"),
        "{rendered}"
    );

    // The sync profiles come from the *server's* configuration, which is the
    // authoritative one for the fleet being driven — a laptop's own profiles
    // would be the wrong answer, and the browser has none at all. They are
    // fetched once and then answered synchronously, because every other
    // backend has the list in hand and the view layer must not learn which
    // kind it is talking to.
    let fetched = ops.fetch_sync_profiles().await.unwrap();
    assert!(fetched.iter().any(|p| p.name == "push-code"), "{fetched:?}");
    let ops = ops.with_profiles(fetched);
    let profiles = ops.sync_profiles();
    assert!(
        profiles.iter().any(|p| p.name == "push-code"),
        "{profiles:?}"
    );

    // An empty job table is an answer, not an error.
    let jobs = ops.jobs(false).await.unwrap();
    assert!(jobs.rows.is_empty(), "{jobs:?}");

    server.abort();
}

/// Every view the cockpit draws, answered over HTTP.
///
/// The backend used to refuse thirteen of its own trait's methods with "not
/// available from this backend", so a phone could look at the Fleet and Jobs
/// views and act on nothing. What is checked here is that each one now reaches
/// a route and comes back with something the view layer can render — against a
/// fleet of three hosts nobody can reach, which is enough: what a wrong field
/// name breaks is the decode, not the fleet.
#[tokio::test]
async fn every_view_the_cockpit_draws_is_answered_over_http() {
    let (base, server) = served().await;
    let ops = HttpOps::new(&base, "test-token").unwrap();

    // Capacity: three hosts, none reachable, so none is a candidate — an
    // empty map rather than three hosts reported free on the strength of not
    // knowing.
    let free = ops.free_slots().await.unwrap();
    assert!(free.is_empty(), "{free:?}");

    // Sessions: nobody is on any of them, and the count of hosts that could
    // not be asked travels with the answer.
    let sessions = ops.sessions().await.unwrap();
    assert!(sessions.rows.is_empty(), "{sessions:?}");
    assert_eq!(sessions.unreachable, 3, "{sessions:?}");

    // This machine's own state, which needs no fleet at all.
    let history = ops.history().await.unwrap();
    assert!(history.is_empty(), "{history:?}");
    let plans = ops.plans().await.unwrap();
    assert!(plans.is_empty(), "{plans:?}");

    // A ping and a host detail name the host they are about.
    let why = ops.ping("h1").await.unwrap_err();
    assert!(why.message.contains("h1"), "{why}");
    let facts = ops.host_detail("h1").await.unwrap();
    assert!(!facts.is_empty(), "{facts:?}");

    // The refusals that remain are the server's own sentences, not silence.
    let why = ops
        .job_detail("01JQZ0000000000000000000")
        .await
        .unwrap_err();
    assert!(!why.message.is_empty(), "{why}");
    let why = ops.peek("h1", "main").await.unwrap_err();
    assert!(why.message.contains("h1"), "{why}");
    let why = ops.resume("nosuch").await.unwrap_err();
    assert!(!why.message.is_empty(), "{why}");
    let why = ops.sync("nosuch", None, true).await.unwrap_err();
    assert!(why.message.contains("nosuch"), "{why}");

    // Revoking a token nobody minted is not an error: the caller has the
    // outcome it wanted.
    let note = ops.revoke_plan("nosuchtoken").await.unwrap();
    assert!(!note.is_empty(), "{note}");

    // And a submit wide enough to need confirming comes back as the plan
    // rather than as a placement.
    let answer = ops
        .submit(
            "[manifest]\nname = \"m\"\non = \"@all\"\n\n[job]\ncommand = [\"true\"]\n",
            "t1",
            None,
            false,
        )
        .await
        .unwrap();
    assert!(!answer.is_empty(), "{answer}");

    server.abort();
}

#[tokio::test]
async fn a_wrong_token_is_a_sentence_and_not_a_parse_error() {
    let (base, server) = served().await;
    let bad = HttpOps::new(&base, "wrong").unwrap();
    let error = bad.fleet().await.unwrap_err();
    // The person holding the phone has to be able to act on this.
    assert!(error.message.to_lowercase().contains("token"), "{error}");
    server.abort();
}

#[tokio::test]
async fn a_run_over_the_autoconfirm_count_comes_back_as_a_plan() {
    // The gate is core's now, and this face answers with the plan
    // rather than with a refusal telling a browser to go and find a shell: the
    // summary and the token come back so the cockpit can confirm in place.
    let (base, server) = served().await;
    let ops = HttpOps::new(&base, "test-token").unwrap();
    // Three hosts, because `autoconfirm_max_hosts` is two by default and a
    // two-host run is executed without a plan by design.
    let answer = ops
        .run("h1,h2,h3", &["true".to_owned()], None, &[])
        .await
        .expect("the gate is an answer, not an error");
    let RunAnswer::NeedsConfirmation { token, summary } = answer else {
        panic!("a three-host run executed without a plan: {answer:?}");
    };
    assert!(!token.is_empty(), "the token is what makes it confirmable");
    assert!(summary.contains("run"), "{summary}");

    // And the token is spendable from here, which is the whole of the same
    // call again, carrying the approval. These hosts are unreachable, so the
    // run itself fails per host — what matters is that the gate let it through
    // rather than minting a second plan.
    let confirmed = ops
        .confirm_run("h1,h2,h3", &["true".to_owned()], &token)
        .await
        .expect("a confirmed run is an answer");
    assert!(
        matches!(confirmed, RunAnswer::Rows(_)),
        "the token was not spent: {confirmed:?}"
    );

    // One shot: offering it again is refused, so a token cannot authorise a
    // second fan-out.
    let again = ops
        .confirm_run("h1,h2,h3", &["true".to_owned()], &token)
        .await;
    assert!(
        again.is_err() || matches!(again, Ok(RunAnswer::NeedsConfirmation { .. })),
        "a spent token was accepted a second time: {again:?}"
    );
    server.abort();
}
