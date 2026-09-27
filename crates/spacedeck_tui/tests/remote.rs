//! The HTTP data source, against a real `spacedeck serve`.
//!
//! This is the claim made checkable: the same views, the same state machine,
//! a different data source. What it proves natively is what the browser build
//! will rely on — and it catches the mismatches a fixture cannot, like a field
//! the API spells differently from the struct that reads it.

#![cfg(all(feature = "http", feature = "native"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use axum::routing::{any, get};
use axum::{Json, Router};
use ratatui::backend::TestBackend;
use ratatui::Terminal;
use spacedeck::plan::PlanStore;
use spacedeck::ssh::{HostKeyPolicy, SshTransport};
use spacedeck::Inventory;
use spacedeck_tui::ops::{
    CancelRequest, Gated, ManifestInput, OpsError, ResumeAnswer, ResumeRequest, SubmitRequest,
    SyncRequest, WakeRequest,
};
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
static SERVED_SERIAL: AtomicUsize = AtomicUsize::new(0);

struct OfflinePlanRoot(std::path::PathBuf);

impl Drop for OfflinePlanRoot {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            eprintln!(
                "cannot remove offline plan fixture {}: {error}",
                self.0.display()
            );
        }
    }
}

async fn served() -> (String, tokio::task::JoinHandle<()>) {
    let (base, server, _) = served_with_plan_root().await;
    (base, server)
}

async fn served_with_plan_root() -> (String, tokio::task::JoinHandle<()>, std::path::PathBuf) {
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
    // One store per server, not per process: the tests in this binary run
    // in parallel, and a plan one of them mints must not appear in another's
    // `plans` listing.
    let plan_root = std::env::temp_dir().join(format!(
        "spacedeck-remote-offline-plans-{}-{}",
        std::process::id(),
        SERVED_SERIAL.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&plan_root).expect("exclusively create offline plan fixture");
    let plan_guard = OfflinePlanRoot(plan_root.clone());
    let plans = PlanStore::at(plan_root.clone());
    let deck = spacedeck_server::Spacedeck::new(config, inventory, transport, plans, None, None);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let router = spacedeck_server::http::router(deck, "test-token".to_owned());
    let server = tokio::spawn(async move {
        let _plan_guard = plan_guard;
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{bound}"), server, plan_root)
}

#[tokio::test]
async fn offline_server_shutdown_removes_its_private_pending_plans() {
    let (base, server, root) = served_with_plan_root().await;
    let ops = HttpOps::new(&base, "test-token").unwrap();
    let answer = ops
        .run("h1,h2,h3", &["true".to_owned()], None, &[])
        .await
        .unwrap();
    let RunAnswer::NeedsConfirmation { token, .. } = answer else {
        panic!("expected private pending plan");
    };
    assert!(root.join(format!("{token}.json")).is_file());
    server.abort();
    let _ = server.await;
    assert!(!root.exists(), "private plans survived shutdown: {root:?}");
}

#[derive(Clone, Copy)]
enum AdapterOperation {
    Jobs,
    Status,
    Run,
    Submit,
    Resume,
    Sync,
    Cancel,
    Wake,
    Ping,
    History,
}

fn malformed_body(operation: AdapterOperation) -> serde_json::Value {
    match operation {
        AdapterOperation::History => serde_json::json!({"schema": "spacedeck/v1"}),
        AdapterOperation::Jobs => serde_json::json!({
            "summary": {"unreachable": 0}
        }),
        AdapterOperation::Status => serde_json::json!({
            "job_id": "job",
            "host": "h1",
            "meta": {}
        }),
        AdapterOperation::Run => serde_json::json!({
            "schema": "spacedeck/v1",
            "ok": true,
            "command": "run",
            "summary": {"total": 0, "ok": 0, "failed": 0, "unreachable": 0}
        }),
        AdapterOperation::Submit => serde_json::json!({
            "schema": "spacedeck/v1",
            "ok": true,
            "total": 0,
            "finished": [],
            "running": [],
            "unplaced": [],
            "note": "done"
        }),
        AdapterOperation::Resume => serde_json::json!({
            "schema": "spacedeck/v1",
            "ok": true,
            "manifest_id": "manifest",
            "total": 0,
            "already_placed": 0,
            "remaining": 0,
            "running": [],
            "unplaced": [],
            "note": "done"
        }),
        AdapterOperation::Sync => serde_json::json!({
            "schema": "spacedeck/v1",
            "ok": true,
            "direction": "push",
            "hosts": [],
            "results": [],
            "summary": {"total": 0, "ok": 0, "failed": 0}
        }),
        AdapterOperation::Cancel => serde_json::json!({
            "schema": "spacedeck/v1",
            "ok": true,
            "cancelled": []
        }),
        AdapterOperation::Wake => serde_json::json!({
            "schema": "spacedeck/v1",
            "ok": true,
            "relayed": [],
            "summary": {"total": 0, "ok": 0, "failed": 0, "unreachable": 0}
        }),
        AdapterOperation::Ping => serde_json::json!({
            "host": "h1",
            "ok": true
        }),
    }
}

fn valid_body(operation: AdapterOperation) -> serde_json::Value {
    let mut body = match operation {
        AdapterOperation::History => serde_json::json!({
            "schema": "spacedeck/v1",
            "records": [],
            "skipped_lines": 0
        }),
        AdapterOperation::Jobs => serde_json::json!({
            "results": [],
            "summary": {"unreachable": 0}
        }),
        AdapterOperation::Status => serde_json::json!({
            "job_id": "job",
            "host": "h1",
            "status": "running",
            "meta": {}
        }),
        AdapterOperation::Run => serde_json::json!({
            "schema": "spacedeck/v1",
            "ok": true,
            "command": "run",
            "results": [],
            "summary": {"total": 0, "ok": 0, "failed": 0, "unreachable": 0}
        }),
        AdapterOperation::Submit => serde_json::json!({
            "schema": "spacedeck/v1",
            "ok": true,
            "manifest_id": "manifest",
            "total": 0,
            "finished": [],
            "running": [],
            "unplaced": [],
            "note": "done"
        }),
        AdapterOperation::Resume => serde_json::json!({
            "schema": "spacedeck/v1",
            "ok": true,
            "manifest_id": "manifest",
            "found_on": "h1",
            "total": 0,
            "already_placed": 0,
            "remaining": 0,
            "running": [],
            "unplaced": [],
            "note": "done"
        }),
        AdapterOperation::Sync => serde_json::json!({
            "schema": "spacedeck/v1",
            "ok": true,
            "profile": "profile",
            "direction": "push",
            "hosts": [],
            "results": [],
            "summary": {"total": 0, "ok": 0, "failed": 0}
        }),
        AdapterOperation::Cancel => serde_json::json!({
            "schema": "spacedeck/v1",
            "ok": true,
            "cancelled": [],
            "summary": {"total": 0}
        }),
        AdapterOperation::Wake => serde_json::json!({
            "schema": "spacedeck/v1",
            "ok": true,
            "sent": [],
            "relayed": [],
            "summary": {"total": 0, "ok": 0, "failed": 0, "unreachable": 0}
        }),
        AdapterOperation::Ping => serde_json::json!({
            "host": "h1",
            "ok": true,
            "elapsed_ms": 3
        }),
    };
    body["future_field"] = serde_json::json!("additive");
    body
}

fn endpoint_path(operation: AdapterOperation) -> &'static str {
    match operation {
        AdapterOperation::History => "/api/v1/history",
        AdapterOperation::Jobs => "/api/v1/jobs",
        AdapterOperation::Status => "/api/v1/jobs/job",
        AdapterOperation::Run => "/api/v1/run",
        AdapterOperation::Submit => "/api/v1/submit",
        AdapterOperation::Resume => "/api/v1/resume",
        AdapterOperation::Sync => "/api/v1/sync",
        AdapterOperation::Cancel => "/api/v1/jobs/job/cancel",
        AdapterOperation::Wake => "/api/v1/wake",
        AdapterOperation::Ping => "/api/v1/ping/h1",
    }
}

async fn fixture_server(
    operation: AdapterOperation,
    body: serde_json::Value,
) -> (
    String,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
    tokio::task::JoinHandle<()>,
) {
    let capability_calls = Arc::new(AtomicUsize::new(0));
    let endpoint_calls = Arc::new(AtomicUsize::new(0));
    let capability_calls_in_handler = Arc::clone(&capability_calls);
    let endpoint_calls_in_handler = Arc::clone(&endpoint_calls);
    let body = Arc::new(body);
    let body_in_handler = Arc::clone(&body);
    let router = Router::new()
        .route(
            "/api/v1/capabilities",
            get(move || {
                let calls = Arc::clone(&capability_calls_in_handler);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Json(serde_json::json!({
                        "schema": "spacedeck/v1",
                        "api_version": "spacedeck/http/v1",
                        "approval_version": "spacedeck/approval/v2",
                        "features": {
                            "plan_only": true,
                            "narrowed_sync": true,
                            "safe_plan_summaries": true,
                            "typed_mutations": true
                        }
                    }))
                }
            }),
        )
        .route(
            endpoint_path(operation),
            any(move || {
                let calls = Arc::clone(&endpoint_calls_in_handler);
                let body = Arc::clone(&body_in_handler);
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Json((*body).clone())
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (
        format!("http://{bound}"),
        capability_calls,
        endpoint_calls,
        server,
    )
}

async fn call_adapter_operation(
    ops: &HttpOps,
    operation: AdapterOperation,
) -> Result<(), OpsError> {
    match operation {
        AdapterOperation::History => ops.history().await.map(|_| ()),
        AdapterOperation::Jobs => ops.jobs(false).await.map(|_| ()),
        AdapterOperation::Status => ops.job_detail("job").await.map(|_| ()),
        AdapterOperation::Run => {
            let command = vec!["true".to_owned()];
            ops.run("h1", &command, None, &[]).await.map(|_| ())
        }
        AdapterOperation::Submit => {
            let request = SubmitRequest::text(
                "[manifest]\nname = \"m\"\non = \"h1\"\n\n[job]\ncommand = [\"true\"]\n",
                "id",
            );
            ops.submit(&request).await.map(|_| ())
        }
        AdapterOperation::Resume => ops
            .resume(&ResumeRequest::new("manifest"))
            .await
            .map(|_| ()),
        AdapterOperation::Sync => ops.sync(&SyncRequest::new("profile")).await.map(|_| ()),
        AdapterOperation::Cancel => ops.cancel(&CancelRequest::new("job")).await.map(|_| ()),
        AdapterOperation::Wake => ops.wake(&WakeRequest::new("h1")).await.map(|_| ()),
        AdapterOperation::Ping => ops.ping("h1").await.map(|_| ()),
    }
}

#[tokio::test]
async fn http_200_missing_required_adapter_fields_fail_once() {
    let cases = [
        ("jobs.results", AdapterOperation::Jobs),
        ("job.status", AdapterOperation::Status),
        ("run.results", AdapterOperation::Run),
        ("submit.manifest_id", AdapterOperation::Submit),
        ("resume.found_on", AdapterOperation::Resume),
        ("sync.profile", AdapterOperation::Sync),
        ("cancel.summary", AdapterOperation::Cancel),
        ("wake.sent", AdapterOperation::Wake),
        ("ping.elapsed_ms", AdapterOperation::Ping),
    ];
    for (name, operation) in cases {
        let (base, capability_calls, endpoint_calls, server) =
            fixture_server(operation, malformed_body(operation)).await;
        let ops = HttpOps::new(&base, "test-token").unwrap();
        let error = call_adapter_operation(&ops, operation)
            .await
            .expect_err(name);
        assert!(error.message.contains("invalid"), "{name}: {error}");
        assert_eq!(
            endpoint_calls.load(Ordering::SeqCst),
            1,
            "{name}: malformed HTTP 200 was retried"
        );
        let expected_capability_calls = usize::from(!matches!(
            operation,
            AdapterOperation::Jobs | AdapterOperation::Status | AdapterOperation::Ping
        ));
        assert_eq!(
            capability_calls.load(Ordering::SeqCst),
            expected_capability_calls,
            "{name}: capability negotiation count"
        );
        server.abort();
    }
}

#[tokio::test]
async fn http_200_additive_adapter_fields_are_tolerated() {
    let cases = [
        ("jobs", AdapterOperation::Jobs),
        ("job", AdapterOperation::Status),
        ("run", AdapterOperation::Run),
        ("submit", AdapterOperation::Submit),
        ("resume", AdapterOperation::Resume),
        ("sync", AdapterOperation::Sync),
        ("cancel", AdapterOperation::Cancel),
        ("wake", AdapterOperation::Wake),
        ("ping", AdapterOperation::Ping),
    ];
    for (name, operation) in cases {
        let (base, capability_calls, endpoint_calls, server) =
            fixture_server(operation, valid_body(operation)).await;
        let ops = HttpOps::new(&base, "test-token").unwrap();
        call_adapter_operation(&ops, operation)
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(endpoint_calls.load(Ordering::SeqCst), 1, "{name}");
        let expected_capability_calls = usize::from(!matches!(
            operation,
            AdapterOperation::Jobs | AdapterOperation::Status | AdapterOperation::Ping
        ));
        assert_eq!(
            capability_calls.load(Ordering::SeqCst),
            expected_capability_calls,
            "{name}: capability negotiation count"
        );
        server.abort();
    }
}

#[tokio::test]
async fn http_200_ping_without_a_host_or_naming_another_host_fails_once() {
    // B26: a ping envelope is typed on the client. A missing `host` is a
    // decode failure; a present but different `host` is a typed mismatch. Both
    // fail once, without retrying the endpoint.
    let cases = [
        (
            "ping.host missing",
            serde_json::json!({"ok": true, "elapsed_ms": 3}),
            "invalid ping response",
        ),
        (
            "ping.host mismatched",
            serde_json::json!({"host": "h2", "ok": true, "elapsed_ms": 3}),
            "expected \"h1\"",
        ),
    ];
    for (name, body, expected) in cases {
        let (base, capability_calls, endpoint_calls, server) =
            fixture_server(AdapterOperation::Ping, body).await;
        let ops = HttpOps::new(&base, "test-token").unwrap();
        let error = ops.ping("h1").await.expect_err(name);
        assert!(error.message.contains(expected), "{name}: {error}");
        assert!(!error.retryable, "{name}: {error}");
        assert_eq!(
            endpoint_calls.load(Ordering::SeqCst),
            1,
            "{name}: the ping endpoint was retried"
        );
        assert_eq!(capability_calls.load(Ordering::SeqCst), 0, "{name}");
        server.abort();
    }

    let (base, _, endpoint_calls, server) =
        fixture_server(AdapterOperation::Ping, valid_body(AdapterOperation::Ping)).await;
    let ops = HttpOps::new(&base, "test-token").unwrap();
    let answer = ops.ping("h1").await.unwrap();
    assert!(answer.contains("h1"), "{answer}");
    assert!(answer.contains("3 ms"), "{answer}");
    assert_eq!(endpoint_calls.load(Ordering::SeqCst), 1);
    server.abort();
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
    app.fleet_unfolded = true;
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

    // A job table no host answered is a failure, not an empty answer:
    // every host of this fleet is unreachable, so "no jobs" would be
    // a claim about hosts that said nothing.
    let why = ops.jobs(false).await.unwrap_err();
    assert!(why.retryable, "{why:?}");
    assert!(why.message.contains("no host answered"), "{why}");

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

    // Sessions: no host could be asked, which is a failure that says so
    // rather than an empty list.
    let why = ops.sessions().await.unwrap_err();
    assert!(why.retryable, "{why:?}");
    assert!(why.message.contains("3 of 3"), "{why}");

    // This machine's own state, which needs no fleet at all.
    let history = ops.history().await.unwrap();
    assert!(history.rows.is_empty(), "{history:?}");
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
    let why = ops.resume(&ResumeRequest::new("nosuch")).await.unwrap_err();
    assert!(!why.message.is_empty(), "{why}");
    let why = ops.sync(&SyncRequest::new("nosuch")).await.unwrap_err();
    assert!(why.message.contains("nosuch"), "{why}");

    // Revoking a token nobody minted is not an error: the caller has the
    // outcome it wanted.
    let note = ops.revoke_plan("nosuchtoken").await.unwrap();
    assert!(!note.is_empty(), "{note}");

    // And a submit wide enough to need confirming comes back as the plan
    // rather than as a placement.
    let answer = ops
        .submit(&SubmitRequest::text(
            "[manifest]\nname = \"m\"\non = \"@all\"\n\n[job]\ncommand = [\"true\"]\n",
            "t1",
        ))
        .await
        .unwrap();
    assert!(matches!(answer, Gated::Plan(plan)
        if plan.has_token()
            && plan.summary.contains("command:")
            && plan.jobs.as_ref().is_some_and(|jobs| !jobs.is_empty())));

    // A path is never sent to the server as if it were manifest text.
    let error = ops
        .submit(&SubmitRequest {
            manifest: ManifestInput::File("/tmp/manifest.toml".to_owned()),
            idempotency_token: "t2".to_owned(),
            on: None,
            drain: false,
            plan_only: false,
            plan_token: None,
            content_identity: None,
        })
        .await
        .expect_err("remote submit must reject file references");
    assert!(error.message.contains("manifest text"), "{error}");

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
    let RunAnswer::NeedsConfirmation {
        token,
        expires_at,
        summary,
    } = answer
    else {
        panic!("a three-host run executed without a plan: {answer:?}");
    };
    assert!(!token.is_empty(), "the token is what makes it confirmable");
    assert!(
        expires_at > 0,
        "the plan expiry is what bounds confirmation"
    );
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

#[tokio::test]
async fn remote_run_carries_client_directory_and_environment_into_the_plan() {
    let (base, server) = served().await;
    let ops = HttpOps::new(&base, "test-token").unwrap();
    let command = ["true".to_owned()];
    let environment = ["PATH".to_owned()];
    for (directory, names, should_confirm) in [
        ("/tmp/project with spaces", environment.as_slice(), true),
        ("/tmp/different", environment.as_slice(), false),
        ("/tmp/project with spaces", [].as_slice(), false),
    ] {
        // A refused confirmation may consume its one-shot token. Every case
        // starts from its own plan, so a previous refusal cannot mask an
        // incorrectly accepted changed field.
        let answer = ops
            .run(
                "h1,h2,h3",
                &command,
                Some("/tmp/project with spaces"),
                &environment,
            )
            .await
            .expect("HTTP must carry the client's run context");
        let RunAnswer::NeedsConfirmation { token, .. } = answer else {
            panic!("run context bypassed the gate");
        };
        let confirmed = ops
            .confirm_run_with_context("h1,h2,h3", &command, Some(directory), names, &token)
            .await;
        if should_confirm {
            assert!(matches!(confirmed.unwrap(), RunAnswer::Rows(_)));
        } else {
            let error = confirmed.expect_err("changed context must refuse approval");
            assert_eq!(error.kind, spacedeck::ops::FleetErrorKind::Refused);
        }
    }
    server.abort();
}

struct ExpiryCountingTransport(Arc<AtomicUsize>);

impl spacedeck::transport::Transport for ExpiryCountingTransport {
    fn exec<'a>(
        &'a self,
        host: &'a spacedeck::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> spacedeck::transport::BoxFuture<
        'a,
        Result<spacedeck::transport::ExecOutcome, spacedeck::transport::TransportError>,
    > {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            Err(spacedeck::transport::TransportError::Unreachable {
                host: host.name.clone(),
                message: "expiry fixture must never contact a target".to_owned(),
            })
        })
    }
}

#[tokio::test]
async fn explicit_run_environment_stays_private_and_binds_confirmation() {
    let (config, inventory) = Inventory::from_toml("[hosts.\"h[1-3]\"]\n").unwrap();
    let root = std::env::temp_dir().join(format!(
        "spacedeck-explicit-env-{}-{}",
        std::process::id(),
        SERVED_SERIAL.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&root).unwrap();
    let guard = OfflinePlanRoot(root.clone());
    let calls = Arc::new(AtomicUsize::new(0));
    let deck = spacedeck_server::Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(ExpiryCountingTransport(Arc::clone(&calls))),
        PlanStore::at(root.join("plans")),
        Some(spacedeck::audit::AuditLog::at(root.join("audit.jsonl"))),
        None,
        None,
    );
    let router = spacedeck_server::http::router(deck, "private-env-test".to_owned());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let _guard = guard;
        axum::serve(listener, router).await
    });
    let ops = HttpOps::new(&base, "private-env-test").unwrap();
    let command = ["true".to_owned()];
    let secret = "browser-only $ ' = value";
    let environment = spacedeck::env::SecretEnvironment::new(vec![
        ("TOKEN".to_owned(), secret.to_owned()),
        ("EMPTY".to_owned(), String::new()),
    ])
    .unwrap();
    let changed = spacedeck::env::SecretEnvironment::new(vec![
        ("TOKEN".to_owned(), "changed-private-value".to_owned()),
        ("EMPTY".to_owned(), String::new()),
    ])
    .unwrap();

    for (confirmation_env, matches) in [(&changed, false), (&environment, true)] {
        let answer = ops
            .run_with_explicit_environment("h1,h2,h3", &command, None, &environment)
            .await
            .unwrap();
        let RunAnswer::NeedsConfirmation { token, summary, .. } = answer else {
            panic!("explicit environment must use the shared plan gate");
        };
        assert!(!summary.contains(secret));
        assert!(!format!("{:?}", ops.plans().await.unwrap()).contains(secret));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let result = ops
            .confirm_run_with_explicit_environment(
                "h1,h2,h3",
                &command,
                None,
                confirmation_env,
                &token,
            )
            .await;
        if matches {
            assert!(matches!(result.unwrap(), RunAnswer::Rows(_)));
            assert!(calls.load(Ordering::SeqCst) > 0);
        } else {
            let error = result.expect_err("changed private values must refuse");
            assert_eq!(error.kind, spacedeck::ops::FleetErrorKind::Refused);
            assert!(!error.message.contains(secret));
            assert!(!error.message.contains("changed-private-value"));
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        }
    }
    let audit = std::fs::read_to_string(root.join("audit.jsonl")).unwrap();
    assert!(!audit.contains(secret));
    assert!(!audit.contains("changed-private-value"));
    server.abort();
    let _ = server.await;
    assert!(!root.exists());
}

#[tokio::test]
async fn an_expired_remote_confirmation_is_refused_without_target_work() {
    let (config, inventory) = Inventory::from_toml("[hosts.\"h[1-3]\"]\n").unwrap();
    let root = std::env::temp_dir().join(format!(
        "spacedeck-remote-expiry-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let calls = Arc::new(AtomicUsize::new(0));
    let deck = spacedeck_server::Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(ExpiryCountingTransport(Arc::clone(&calls))),
        PlanStore::at(root.join("plans")),
        Some(spacedeck::audit::AuditLog::at(root.join("audit.jsonl"))),
        None,
        None,
    );
    let router = spacedeck_server::http::router(deck.clone(), "expiry-token".to_owned());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let ops = HttpOps::new(&base, "expiry-token").unwrap();
    let command = ["true".to_owned()];
    let answer = ops.run("h1,h2,h3", &command, None, &[]).await.unwrap();
    let RunAnswer::NeedsConfirmation { token, .. } = answer else {
        panic!("wide remote run did not return its approval: {answer:?}");
    };
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // Advance only this private approval's metadata, without sleeping through
    // the TTL or changing the canonical request/HMAC binding.
    let path = deck.plans().path().join(format!("{token}.json"));
    let mut stored: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    stored["expires_at"] = serde_json::json!(0);
    std::fs::write(path, serde_json::to_vec(&stored).unwrap()).unwrap();

    let error = ops
        .confirm_run("h1,h2,h3", &command, &token)
        .await
        .expect_err("an expired remote approval cannot execute");
    assert_eq!(error.kind, spacedeck::ops::FleetErrorKind::Refused);
    assert!(error.message.contains("expired"), "{error}");
    assert!(
        !error.retryable,
        "expiry must not trigger an automatic retry"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    server.abort();
    let _ = server.await;
    std::fs::remove_dir_all(root).unwrap();
}

/// `history` carries the count of audit lines the server could not read, and
/// an older server that sends none reads as none skipped rather than as a
/// decode failure — the field is additive.
#[tokio::test]
async fn remote_history_carries_the_skipped_line_count_and_tolerates_its_absence() {
    let (base, _capabilities, calls, server) = fixture_server(
        AdapterOperation::History,
        serde_json::json!({
            "schema": "spacedeck/v1",
            "records": [],
            "skipped_lines": 3
        }),
    )
    .await;
    let ops = HttpOps::new(&base, "test-token").unwrap();
    let history = ops.history().await.unwrap();
    assert!(history.rows.is_empty(), "{history:?}");
    assert_eq!(history.skipped, 3, "{history:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    server.abort();

    let (base, _capabilities, _calls, server) = fixture_server(
        AdapterOperation::History,
        serde_json::json!({"schema": "spacedeck/v1", "records": []}),
    )
    .await;
    let ops = HttpOps::new(&base, "test-token").unwrap();
    let history = ops.history().await.unwrap();
    assert_eq!(history.skipped, 0, "{history:?}");
    server.abort();
}

/// The journal comes over the wire in order with its skipped count,
/// and an older server that answers without it still decodes.
#[tokio::test]
async fn remote_job_detail_carries_the_lifecycle_journal_and_tolerates_its_absence() {
    let context =
        spacedeck::job_diagnostics::TelemetryContext::unavailable("server", "ring unavailable");
    let (base, _capabilities, calls, server) = fixture_server(
        AdapterOperation::Status,
        serde_json::json!({
            "job_id": "job",
            "host": "h1",
            "status": "killed",
            "liveness_error": "supervisor_liveness_unknown",
            "stderr_tail": "diagnostic-1\ndiagnostic-2\n",
            "stderr_tail_truncated": true,
            "telemetry_context": serde_json::to_value(&context).unwrap(),
            "meta": {},
            "events": [
                {"event": "supervisor_started", "schema": "spacedeck/lifecycle-v1"},
                {"event": "cancel_requested", "schema": "spacedeck/lifecycle-v1"},
                {"event": "killed", "schema": "spacedeck/lifecycle-v9"}
            ],
            "events_skipped": 2
        }),
    )
    .await;
    let ops = HttpOps::new(&base, "test-token").unwrap();
    let detail = ops.job_detail("job").await.unwrap();
    // The status is the server's word, whatever the journal says.
    assert_eq!(detail.status, "killed", "{detail:?}");
    assert_eq!(
        detail
            .events
            .iter()
            .map(|e| e.event.as_str())
            .collect::<Vec<_>>(),
        ["supervisor_started", "cancel_requested", "killed"],
        "{detail:?}"
    );
    // An event-line schema this build does not know is kept, not dropped.
    assert_eq!(detail.events[2].schema, "spacedeck/lifecycle-v9");
    assert_eq!(detail.events_skipped, 2, "{detail:?}");
    assert_eq!(
        detail.liveness_error.as_deref(),
        Some("supervisor_liveness_unknown"),
        "{detail:?}"
    );
    assert_eq!(
        detail.stderr_tail.as_deref(),
        Some("diagnostic-1\ndiagnostic-2\n"),
        "{detail:?}"
    );
    assert!(detail.stderr_tail_truncated, "{detail:?}");
    assert_eq!(
        detail
            .telemetry_context
            .as_ref()
            .map(spacedeck::job_diagnostics::TelemetryContext::text_lines),
        Some(context.text_lines()),
        "{detail:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    // And the detail the cockpit draws from it carries the section (the
    // rows themselves are pinned by the state machine's own test; the test
    // screen is too short to show them all).
    let mut app = App::new(Vec::new());
    app.show_job_detail(&detail);
    let text = screen(&app);
    assert!(
        text.contains("events      3 recorded, 2 unreadable"),
        "{text}"
    );
    server.abort();

    let (base, _capabilities, _calls, server) = fixture_server(
        AdapterOperation::Status,
        valid_body(AdapterOperation::Status),
    )
    .await;
    let ops = HttpOps::new(&base, "test-token").unwrap();
    let detail = ops.job_detail("job").await.unwrap();
    assert!(detail.events.is_empty(), "{detail:?}");
    assert_eq!(detail.events_skipped, 0, "{detail:?}");
    assert_eq!(detail.liveness_error, None, "{detail:?}");
    assert_eq!(detail.stderr_tail, None, "{detail:?}");
    assert!(!detail.stderr_tail_truncated, "{detail:?}");
    assert_eq!(detail.telemetry_context, None, "{detail:?}");
    server.abort();
}

/// Diagnostics are additive on job rows, and an old response without
/// the field still decodes as an absent diagnostic.
#[tokio::test]
async fn remote_jobs_carries_liveness_diagnostics_and_tolerates_old_rows() {
    let (base, _capabilities, calls, server) = fixture_server(
        AdapterOperation::Jobs,
        serde_json::json!({
            "results": [{
                "job_id": "job",
                "host": "h1",
                "status": "running",
                "liveness_error": "missing_supervisor_process_group_id"
            }],
            "summary": {"unreachable": 0}
        }),
    )
    .await;
    let ops = HttpOps::new(&base, "test-token").unwrap();
    let listing = ops.jobs(false).await.unwrap();
    assert_eq!(
        listing.rows[0].liveness_error.as_deref(),
        Some("missing_supervisor_process_group_id")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    server.abort();

    let (base, _capabilities, _calls, server) = fixture_server(
        AdapterOperation::Jobs,
        serde_json::json!({
            "results": [{
                "job_id": "job",
                "host": "h1",
                "status": "running"
            }],
            "summary": {"unreachable": 0}
        }),
    )
    .await;
    let ops = HttpOps::new(&base, "test-token").unwrap();
    let listing = ops.jobs(false).await.unwrap();
    assert_eq!(listing.rows[0].liveness_error, None);
    server.abort();
}

/// Resume diagnostics are additive on the HTTP response, and old responses
/// without the list still decode as an empty diagnostic set.
#[tokio::test]
async fn remote_resume_carries_liveness_diagnostics_and_tolerates_old_responses() {
    let body = serde_json::json!({
        "schema": "spacedeck/v1",
        "ok": true,
        "manifest_id": "manifest",
        "found_on": "h1",
        "total": 1,
        "already_placed": 1,
        "remaining": 0,
        "placed_now": 0,
        "unread_excluded": [],
        "liveness_errors": [{
            "host": "h1",
            "job_id": "sd-01JQZ000000000000000000000",
            "liveness_error": "process_group_liveness_unknown"
        }]
    });
    let (base, _capabilities, calls, server) = fixture_server(AdapterOperation::Resume, body).await;
    let ops = HttpOps::new(&base, "test-token").unwrap();
    let answer = ops.resume(&ResumeRequest::new("manifest")).await.unwrap();
    let Gated::Completed(ResumeAnswer::Preview(preview)) = answer else {
        panic!("expected resume preview: {answer:?}");
    };
    assert_eq!(
        preview.liveness_errors[0].liveness_error,
        "process_group_liveness_unknown"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    server.abort();

    let old_body = serde_json::json!({
        "schema": "spacedeck/v1",
        "ok": true,
        "manifest_id": "manifest",
        "found_on": "h1",
        "total": 1,
        "already_placed": 1,
        "remaining": 0,
        "placed_now": 0,
        "unread_excluded": []
    });
    let (base, _capabilities, _calls, server) =
        fixture_server(AdapterOperation::Resume, old_body).await;
    let ops = HttpOps::new(&base, "test-token").unwrap();
    let answer = ops.resume(&ResumeRequest::new("manifest")).await.unwrap();
    let Gated::Completed(ResumeAnswer::Preview(preview)) = answer else {
        panic!("expected old resume preview: {answer:?}");
    };
    assert!(preview.liveness_errors.is_empty(), "{preview:?}");
    server.abort();
}

#[tokio::test]
async fn remote_cancel_carries_unreachable_rows_and_tolerates_their_absence() {
    // A partial cancel answers `ok: false` with one `unreachable` row
    // per host the server could not ask. The cockpit must keep those rows,
    // or a partial cancel reads as a complete one while jobs keep running.
    let partial = serde_json::json!({
        "schema": "spacedeck/v1",
        "ok": false,
        "cancelled": [{
            "host": "a",
            "job_id": "sd-01JQZ0000000000000000000",
            "outcome": "signalled"
        }],
        "summary": {"total": 1},
        "unreachable": [
            {"host": "b", "error": "connection refused", "retryable": true},
            {"host": "c", "error": "host key mismatch"}
        ]
    });
    let (base, _capabilities, calls, server) =
        fixture_server(AdapterOperation::Cancel, partial).await;
    let ops = HttpOps::new(&base, "test-token").unwrap();
    let answer = ops.cancel(&CancelRequest::new("job")).await.unwrap();
    let Gated::Completed(cancelled) = answer else {
        panic!("a completed cancel was read as a plan: {answer:?}");
    };
    assert!(!cancelled.ok, "{cancelled:?}");
    assert_eq!(cancelled.cancelled.len(), 1, "{cancelled:?}");
    let hosts: Vec<(&str, bool)> = cancelled
        .unreachable
        .iter()
        .map(|row| (row.host.as_str(), row.retryable))
        .collect();
    assert_eq!(hosts, [("b", true), ("c", false)], "{cancelled:?}");
    assert_eq!(cancelled.unreachable[0].error, "connection refused");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    server.abort();

    // Older servers omit `unreachable` entirely.
    let (base, _capabilities, _calls, server) = fixture_server(
        AdapterOperation::Cancel,
        valid_body(AdapterOperation::Cancel),
    )
    .await;
    let ops = HttpOps::new(&base, "test-token").unwrap();
    let Gated::Completed(cancelled) = ops.cancel(&CancelRequest::new("job")).await.unwrap() else {
        panic!("a completed cancel was read as a plan");
    };
    assert!(cancelled.ok, "{cancelled:?}");
    assert!(cancelled.unreachable.is_empty(), "{cancelled:?}");
    server.abort();
}

#[tokio::test]
async fn remote_cancel_that_reached_nothing_is_a_retryable_unreachable_failure() {
    // A 503 `unreachable` is "could not ask", not "nothing to cancel": the
    // server's sentence naming the hosts is what the cockpit shows.
    let router = Router::new()
        .route(
            "/api/v1/capabilities",
            get(|| async {
                Json(serde_json::json!({
                    "schema": "spacedeck/v1",
                    "api_version": "spacedeck/http/v1",
                    "approval_version": "spacedeck/approval/v2",
                    "features": {
                        "plan_only": true,
                        "narrowed_sync": true,
                        "safe_plan_summaries": true,
                        "typed_mutations": true
                    }
                }))
            }),
        )
        .route(
            "/api/v1/jobs/{id}/cancel",
            any(|| async {
                (
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    Json(serde_json::json!({
                        "ok": false,
                        "code": "unreachable",
                        "error": "could not ask host b: connection refused",
                        "host": "b",
                        "retryable": true
                    })),
                )
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    let ops = HttpOps::new(&format!("http://{bound}"), "test-token").unwrap();
    let error: OpsError = ops
        .cancel(&CancelRequest::new("job"))
        .await
        .expect_err("a 503 cancel must fail");
    assert_eq!(error.kind, spacedeck_tui::ops::OpsErrorKind::Transport);
    assert!(error.retryable, "{error:?}");
    assert!(error.message.contains("could not ask host b"), "{error}");
    server.abort();
}
