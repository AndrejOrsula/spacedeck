//! Incomplete job discovery remains an unavailable read on both remote faces.

#![cfg(all(feature = "http", feature = "mcp-http"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt as _;
use rmcp::ClientServiceExt as _;
use rmcp::model::{
    CallToolRequestParams, ClientCapabilities, ClientConfig, Implementation, ProtocolVersion,
};
use rmcp::service::ClientLifecycleMode;
use rmcp::transport::StreamableHttpClientTransport;
use spacedeck::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
use tower::ServiceExt as _;

#[path = "support/schema.rs"]
mod schema;
use schema::conforms;

#[path = "support/log_bounds.rs"]
mod log_bounds_fixture;

struct Unavailable;

impl Transport for Unavailable {
    fn exec<'a>(
        &'a self,
        host: &'a spacedeck::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            Err(TransportError::Unreachable {
                host: host.name.clone(),
                message: "fixture offline".to_owned(),
            })
        })
    }
}

async fn rest_unavailable(router: &axum::Router, path: &str, token: &str) -> serde_json::Value {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri(path)
                .header("Authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn rest_and_mcp_job_lookup_preserves_unavailable_host_evidence() {
    const TOKEN: &str = "job-lookup-test";
    const JOB: &str = "sd-01M0Q9KG24AKFRJAP7M14T8P3F";
    let (config, inventory) = spacedeck::Inventory::from_toml("[hosts.offline]\n").unwrap();
    let deck = spacedeck_server::Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(Unavailable),
        spacedeck::plan::PlanStore::at(spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-lookup-plan-unused-{}",
            std::process::id()
        ))),
        None,
        None,
        None,
    );
    let router = spacedeck_server::http::router(deck, TOKEN.to_owned());
    assert_evidence(&rest_unavailable(&router, &format!("/api/v1/jobs/{JOB}/logs"), TOKEN).await);
    assert_evidence(&rest_unavailable(&router, &format!("/api/v1/jobs/{JOB}"), TOKEN).await);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let mut transport_config =
        rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig::with_uri(
            format!("{base}/mcp"),
        );
    transport_config.auth_header = Some(TOKEN.to_owned());
    let transport = StreamableHttpClientTransport::from_config(transport_config);
    let mut info = ClientConfig::new(
        ClientCapabilities::default(),
        Implementation::new("lookup-test", "0.0.1"),
    );
    info.protocol_version = ProtocolVersion::V_2026_07_28;
    let client = info
        .serve_with_lifecycle(
            transport,
            ClientLifecycleMode::Discover {
                preferred_versions: vec![ProtocolVersion::V_2026_07_28],
            },
        )
        .await
        .unwrap();
    let arguments = serde_json::json!({"job_id": JOB});
    let error = client
        .call_tool(
            CallToolRequestParams::new("job_logs")
                .with_arguments(arguments.as_object().unwrap().clone()),
        )
        .await
        .expect_err("an incomplete lookup is not a log slice");
    let rmcp::ServiceError::McpError(error) = error else {
        panic!("expected typed MCP error: {error:?}");
    };
    assert_evidence(error.data.as_ref().expect("structured lookup evidence"));

    let error = client
        .call_tool(
            CallToolRequestParams::new("job_status").with_arguments(
                serde_json::json!({"job_id": JOB})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        )
        .await
        .expect_err("an incomplete status lookup is not a missing job");
    let rmcp::ServiceError::McpError(error) = error else {
        panic!("expected typed MCP error: {error:?}");
    };
    assert_evidence(
        error
            .data
            .as_ref()
            .expect("structured status lookup evidence"),
    );
    client.cancel().await.unwrap();
    server.abort();
}

fn assert_evidence(body: &serde_json::Value) {
    assert_eq!(body["code"], "unreachable");
    assert_eq!(body["kind"], "transport");
    assert_eq!(body["host"], "offline");
    assert_eq!(body["retryable"], true);
    assert_eq!(body["lookup"]["queried"], 1);
    assert_eq!(body["lookup"]["answered"], 0);
    assert_eq!(body["lookup"]["failed"], 1);
    assert_eq!(body["lookup"]["failures"][0]["host"], "offline");
}

/// The local transport, except that call number `fail_at` (one-based) is a
/// retryable read timeout.
struct FailNth {
    inner: spacedeck::transport::LocalTransport,
    calls: std::sync::atomic::AtomicUsize,
    fail_at: usize,
}

impl FailNth {
    fn new(fail_at: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: spacedeck::transport::LocalTransport::new(),
            calls: std::sync::atomic::AtomicUsize::new(0),
            fail_at,
        })
    }
}

impl Transport for FailNth {
    fn exec<'a>(
        &'a self,
        host: &'a spacedeck::Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        if call == self.fail_at {
            return Box::pin(async move {
                Err(TransportError::ReadTimedOut {
                    host: host.name.clone(),
                    timeout_ms: 1,
                })
            });
        }
        self.inner.exec(host, command, stdin)
    }
}

/// A log read that fails after the lookup found the job keeps the failure's
/// host and retryability on both served faces, as the CLI does, instead of a
/// bare internal error; and the REST slice carries `size`, as MCP's does.
#[tokio::test]
async fn a_log_read_that_fails_after_its_lookup_stays_typed() {
    const TOKEN: &str = "log-read-test";
    // The log read is the last call of a request on a fresh deck; count them.
    let counting = FailNth::new(usize::MAX);
    let fixture = log_bounds_fixture::stored_log_job_over("typed-count", counting.clone());
    let job = fixture.job.clone();
    let router = spacedeck_server::http::router(fixture.deck.clone(), TOKEN.to_owned());
    let response = router
        .oneshot(
            Request::builder()
                .uri(format!("/api/v1/jobs/{job}/logs"))
                .header("Authorization", format!("Bearer {TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["size"], fixture.stdout_bytes, "{body}");
    let log_read = counting.calls.load(std::sync::atomic::Ordering::SeqCst);
    fixture.cleanup();

    let fixture = log_bounds_fixture::stored_log_job_over("typed-rest", FailNth::new(log_read));
    let router = spacedeck_server::http::router(fixture.deck.clone(), TOKEN.to_owned());
    let body = rest_unavailable(&router, &format!("/api/v1/jobs/{job}/logs"), TOKEN).await;
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["code"], "unreachable", "{body}");
    assert_eq!(body["host"], "target", "{body}");
    assert_eq!(body["retryable"], true, "{body}");
    fixture.cleanup();

    let fixture = log_bounds_fixture::stored_log_job_over("typed-mcp", FailNth::new(log_read));
    let router = spacedeck_server::http::router(fixture.deck.clone(), TOKEN.to_owned());
    let (client, server) = mcp_client(router, TOKEN).await;
    let error = client
        .call_tool(
            CallToolRequestParams::new("job_logs").with_arguments(
                serde_json::json!({"job_id": job})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        )
        .await
        .expect_err("a failed log read is not a log slice");
    let rmcp::ServiceError::McpError(error) = error else {
        panic!("expected typed MCP error: {error:?}");
    };
    let data = error.data.expect("structured log read failure");
    assert_eq!(data["code"], "unreachable", "{data}");
    assert_eq!(data["host"], "target", "{data}");
    assert_eq!(data["retryable"], true, "{data}");
    client.cancel().await.unwrap();
    server.abort();
    fixture.cleanup();
}

/// A cancel that could not ask the only host is `unreachable` over
/// HTTP too, with the same 503 a lookup that could not ask gets.
#[tokio::test]
async fn rest_cancel_of_a_job_whose_host_did_not_answer_is_unavailable() {
    const TOKEN: &str = "cancel-lookup-test";
    const JOB: &str = "sd-01M0Q9KG24AKFRJAP7M14T8P3F";
    let (config, inventory) = spacedeck::Inventory::from_toml("[hosts.offline]\n").unwrap();
    let deck = spacedeck_server::Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(Unavailable),
        spacedeck::plan::PlanStore::at(spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-cancel-plan-unused-{}",
            std::process::id()
        ))),
        None,
        None,
        None,
    );
    let router = spacedeck_server::http::router(deck, TOKEN.to_owned());
    let response = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/v1/jobs/{JOB}/cancel"))
                .header("Authorization", format!("Bearer {TOKEN}"))
                .header("Content-Type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["code"], "unreachable", "{body}");
    assert_eq!(body["host"], "offline", "{body}");
    assert_eq!(body["retryable"], true, "{body}");
    assert_eq!(body["hosts"], serde_json::json!(["offline"]), "{body}");
}

/// The local transport, except that call number `stall_at` (one-based) never
/// finishes: the host answered its lookup and then went quiet.
struct StallNth {
    inner: spacedeck::transport::LocalTransport,
    calls: std::sync::atomic::AtomicUsize,
    stall_at: usize,
}

impl StallNth {
    fn new(stall_at: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: spacedeck::transport::LocalTransport::new(),
            calls: std::sync::atomic::AtomicUsize::new(0),
            stall_at,
        })
    }
}

impl Transport for StallNth {
    fn exec<'a>(
        &'a self,
        host: &'a spacedeck::Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        if call == self.stall_at {
            return Box::pin(std::future::pending());
        }
        self.inner.exec(host, command, stdin)
    }
}

/// A host that answers the lookup and then stalls on the read after
/// it — the status record and result line, or the log slice — is a typed
/// unavailable host within `telemetry_timeout` on both served faces. The
/// lookup's own deadline does not cover these reads.
#[tokio::test]
async fn a_read_that_stalls_after_its_lookup_is_unavailable_on_both_faces() {
    const TOKEN: &str = "stalled-read-test";
    // Long enough that the real local reads before the stall finish under a
    // loaded test run; the stalled read is what the deadline must end.
    const CONFIG: &str = "[defaults]\ntelemetry_timeout = \"2s\"\n\n";
    const BOUND: std::time::Duration = std::time::Duration::from_secs(20);
    let assert_stalled = |body: &serde_json::Value| {
        assert_eq!(body["code"], "unreachable", "{body}");
        assert_eq!(body["host"], "target", "{body}");
        assert_eq!(body["retryable"], true, "{body}");
    };

    for (suffix, tool) in [("", "job_status"), ("/logs", "job_logs")] {
        // The read under test is the last call of a request on a fresh deck.
        let counting = StallNth::new(usize::MAX);
        let fixture =
            log_bounds_fixture::stored_log_job_configured("stall-count", counting.clone(), CONFIG);
        let job = fixture.job.clone();
        let path = format!("/api/v1/jobs/{job}{suffix}");
        let router = spacedeck_server::http::router(fixture.deck.clone(), TOKEN.to_owned());
        let (status, body) = rest(&router, "GET", &path, TOKEN, None).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        let rest_last = counting.calls.load(std::sync::atomic::Ordering::SeqCst);
        fixture.cleanup();

        let fixture = log_bounds_fixture::stored_log_job_configured(
            "stall-rest",
            StallNth::new(rest_last),
            CONFIG,
        );
        let router = spacedeck_server::http::router(fixture.deck.clone(), TOKEN.to_owned());
        let body = tokio::time::timeout(BOUND, rest_unavailable(&router, &path, TOKEN))
            .await
            .unwrap_or_else(|_| panic!("{path} waited on the stalled read"));
        assert_stalled(&body);
        fixture.cleanup();

        let arguments = serde_json::json!({"job_id": job});
        let counting = StallNth::new(usize::MAX);
        let fixture = log_bounds_fixture::stored_log_job_configured(
            "stall-mcp-count",
            counting.clone(),
            CONFIG,
        );
        let router = spacedeck_server::http::router(fixture.deck.clone(), TOKEN.to_owned());
        let (client, server) = mcp_client(router, TOKEN).await;
        client
            .call_tool(
                CallToolRequestParams::new(tool)
                    .with_arguments(arguments.as_object().unwrap().clone()),
            )
            .await
            .unwrap_or_else(|error| panic!("{tool} on an answering host: {error:?}"));
        let mcp_last = counting.calls.load(std::sync::atomic::Ordering::SeqCst);
        client.cancel().await.unwrap();
        server.abort();
        fixture.cleanup();

        let fixture = log_bounds_fixture::stored_log_job_configured(
            "stall-mcp",
            StallNth::new(mcp_last),
            CONFIG,
        );
        let router = spacedeck_server::http::router(fixture.deck.clone(), TOKEN.to_owned());
        let (client, server) = mcp_client(router, TOKEN).await;
        let call = client.call_tool(
            CallToolRequestParams::new(tool).with_arguments(arguments.as_object().unwrap().clone()),
        );
        let error = tokio::time::timeout(BOUND, call)
            .await
            .unwrap_or_else(|_| panic!("{tool} waited on the stalled read"))
            .expect_err("a stalled read is not an answer");
        let rmcp::ServiceError::McpError(error) = error else {
            panic!("expected typed MCP error: {error:?}");
        };
        assert_stalled(error.data.as_ref().expect("structured read failure"));
        client.cancel().await.unwrap();
        server.abort();
        fixture.cleanup();
    }
}

/// A host that accepts every session and never finishes a command.
struct Stalled;

impl Transport for Stalled {
    fn exec<'a>(
        &'a self,
        _host: &'a spacedeck::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(std::future::pending())
    }
}

/// A host that stalls after the handshake is a typed unavailable host
/// within `telemetry_timeout` on both served faces, for status, logs and a
/// cancel's resolution alike; the lookup used to wait on it with no bound.
#[tokio::test]
async fn a_stalled_host_is_unavailable_within_the_read_deadline_on_both_faces() {
    const TOKEN: &str = "stalled-lookup-test";
    const JOB: &str = "sd-01M0Q9KG24AKFRJAP7M14T8P3F";
    const BOUND: std::time::Duration = std::time::Duration::from_secs(20);
    let (config, inventory) = spacedeck::Inventory::from_toml(
        "[defaults]\ntelemetry_timeout = \"300ms\"\n\n[hosts.stalled]\n",
    )
    .unwrap();
    let deck = spacedeck_server::Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(Stalled),
        spacedeck::plan::PlanStore::at(spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-stalled-plan-unused-{}",
            std::process::id()
        ))),
        None,
        None,
        None,
    );
    let router = spacedeck_server::http::router(deck, TOKEN.to_owned());
    let assert_stalled = |body: &serde_json::Value| {
        assert_eq!(body["code"], "unreachable", "{body}");
        assert_eq!(body["host"], "stalled", "{body}");
        assert_eq!(body["retryable"], true, "{body}");
    };

    for path in [
        format!("/api/v1/jobs/{JOB}"),
        format!("/api/v1/jobs/{JOB}/logs"),
    ] {
        let body = tokio::time::timeout(BOUND, rest_unavailable(&router, &path, TOKEN))
            .await
            .unwrap_or_else(|_| panic!("{path} waited on the stalled host"));
        assert_stalled(&body);
        assert_eq!(body["lookup"]["failures"][0]["host"], "stalled", "{body}");
    }
    let (status, body) = tokio::time::timeout(
        BOUND,
        rest(
            &router,
            "POST",
            &format!("/api/v1/jobs/{JOB}/cancel"),
            TOKEN,
            Some(serde_json::json!({})),
        ),
    )
    .await
    .expect("the cancel waited on the stalled host");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_stalled(&body);

    let (client, server) = mcp_client(router, TOKEN).await;
    for tool in ["job_status", "job_logs"] {
        let call = client.call_tool(
            CallToolRequestParams::new(tool).with_arguments(
                serde_json::json!({"job_id": JOB})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        );
        let error = tokio::time::timeout(BOUND, call)
            .await
            .unwrap_or_else(|_| panic!("{tool} waited on the stalled host"))
            .expect_err("a stalled lookup is not an answer");
        let rmcp::ServiceError::McpError(error) = error else {
            panic!("expected typed MCP error: {error:?}");
        };
        assert_stalled(error.data.as_ref().expect("structured lookup evidence"));
    }
    client.cancel().await.unwrap();
    server.abort();
}

/// Answers each host's capability probe, then never finishes another command:
/// the host accepted the session, said what it is, and went quiet.
#[derive(Default)]
struct StalledAfterProbe {
    probed: std::sync::Mutex<std::collections::HashSet<String>>,
}

impl Transport for StalledAfterProbe {
    fn exec<'a>(
        &'a self,
        host: &'a spacedeck::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let name = host.name.clone();
        if !self.probed.lock().unwrap().insert(name.clone()) {
            return Box::pin(std::future::pending());
        }
        let stdout = format!(
            "uname=Linux x86_64\nhost={name}\nsh=yes\nsetsid=yes\nsetsid_wait=yes\nbase64=-d\n\
             proc=yes\nmachine_id=machine-{name}\nboot_id=boot-{name}\npath=/usr/bin:/bin\n\
             home=/tmp\nhas_python3=yes\n"
        );
        Box::pin(async move {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout,
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

/// A gang watch's preparation reads its manifest and members under the
/// same deadline, so a host that answers its probe and then stalls is a typed
/// unavailable host within `telemetry_timeout` on both served faces, never a
/// watch start held open and never an `uncertain_membership` refusal.
#[tokio::test]
async fn a_gang_watch_over_a_stalled_host_is_unavailable_within_the_read_deadline() {
    const TOKEN: &str = "stalled-gang-watch-test";
    const BOUND: std::time::Duration = std::time::Duration::from_secs(20);
    let (config, inventory) = spacedeck::Inventory::from_toml(
        "[defaults]\ntelemetry_timeout = \"300ms\"\n\n[hosts.stalled]\n",
    )
    .unwrap();
    let deck = spacedeck_server::Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(StalledAfterProbe::default()),
        spacedeck::plan::PlanStore::at(spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-stalled-gang-plan-unused-{}",
            std::process::id()
        ))),
        None,
        None,
        None,
    );
    let router = spacedeck_server::http::router(deck, TOKEN.to_owned());
    let request = serde_json::json!({
        "control_id": "stalled-gang-watch-caller",
        "kind": "gang",
        "gang_id": "stalled-gang",
        "hosts": "stalled",
        "grace_secs": 1,
        "interval_secs": 1,
        "on_worker_exit": "notify",
        "plan": false
    });
    let assert_stalled = |body: &serde_json::Value| {
        assert_eq!(body["code"], "unreachable", "{body}");
        assert_eq!(body["host"], "stalled", "{body}");
        assert_eq!(body["retryable"], true, "{body}");
    };

    let started = std::time::Instant::now();
    let (status, body) = tokio::time::timeout(
        BOUND,
        rest(
            &router,
            "POST",
            "/api/v1/watch",
            TOKEN,
            Some(request.clone()),
        ),
    )
    .await
    .expect("the watch start waited on the stalled host");
    assert!(started.elapsed() >= std::time::Duration::from_millis(300));
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_stalled(&body);
    // The configured deadline is what ended the wait, not some other timer.
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|error| error.contains("within its 300 ms deadline")),
        "{body}"
    );

    let (client, server) = mcp_client(router, TOKEN).await;
    let call = client.call_tool(
        CallToolRequestParams::new("watch_start")
            .with_arguments(request.as_object().unwrap().clone()),
    );
    let error = tokio::time::timeout(BOUND, call)
        .await
        .expect("watch_start waited on the stalled host")
        .expect_err("a stalled watch start is not an answer");
    let rmcp::ServiceError::McpError(error) = error else {
        panic!("expected typed MCP error: {error:?}");
    };
    assert_stalled(error.data.as_ref().expect("structured unavailable host"));
    client.cancel().await.unwrap();
    server.abort();
}

/// A server over one host that never answers, with an audit log of its own.
fn offline_deck(name: &str) -> spacedeck_server::Spacedeck {
    offline_deck_over(name, "[hosts.offline]\n")
}

/// As [`offline_deck`], over an inventory of the caller's choosing.
fn offline_deck_over(name: &str, inventory: &str) -> spacedeck_server::Spacedeck {
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-faces-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let (config, inventory) = spacedeck::Inventory::from_toml(inventory).unwrap();
    spacedeck_server::Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(Unavailable),
        spacedeck::plan::PlanStore::at(dir.join("plans")),
        Some(spacedeck::audit::AuditLog::at(dir.join("audit.jsonl"))),
        None,
        None,
    )
}

/// An MCP client over `/mcp` on a loopback listener serving `router`.
async fn mcp_client(
    router: axum::Router,
    token: &str,
) -> (
    rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>,
    tokio::task::JoinHandle<Result<(), std::io::Error>>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let mut transport_config =
        rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig::with_uri(
            format!("{base}/mcp"),
        );
    transport_config.auth_header = Some(token.to_owned());
    let transport = StreamableHttpClientTransport::from_config(transport_config);
    let mut info = ClientConfig::new(
        ClientCapabilities::default(),
        Implementation::new("faces-test", "0.0.1"),
    );
    info.protocol_version = ProtocolVersion::V_2026_07_28;
    let client = info
        .serve_with_lifecycle(
            transport,
            ClientLifecycleMode::Discover {
                preferred_versions: vec![ProtocolVersion::V_2026_07_28],
            },
        )
        .await
        .unwrap();
    (client, server)
}

/// A REST request and its decoded answer. Every answer under `/api/v1` is
/// JSON, refusals included, so a body that does not parse fails here.
async fn rest(
    router: &axum::Router,
    method: &str,
    path: &str,
    token: &str,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("Authorization", format!("Bearer {token}"));
    let body = match body {
        Some(body) => {
            request = request.header("Content-Type", "application/json");
            Body::from(body.to_string())
        }
        None => Body::empty(),
    };
    let response = router
        .clone()
        .oneshot(request.body(body).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| panic!("{path}: not JSON: {}", String::from_utf8_lossy(&bytes)));
    (status, body)
}

/// A tool call that must be refused, and the refusal's message and `data`.
async fn mcp_refusal(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>,
    tool: &str,
    arguments: serde_json::Value,
) -> (String, serde_json::Value) {
    let result = client
        .call_tool(
            CallToolRequestParams::new(tool.to_owned())
                .with_arguments(arguments.as_object().unwrap().clone()),
        )
        .await;
    match result {
        Err(rmcp::ServiceError::McpError(error)) => (
            error.message.into_owned(),
            error.data.unwrap_or(serde_json::Value::Null),
        ),
        other => panic!("{tool}: expected a JSON-RPC refusal with data, got {other:?}"),
    }
}

/// A host that did not answer is never an empty or successful
/// answer, on either served face.
#[tokio::test]
async fn an_unanswered_host_is_a_failure_on_every_served_face() {
    const TOKEN: &str = "faces-unreachable";
    let router = spacedeck_server::http::router(offline_deck("unreachable"), TOKEN.to_owned());

    // Listings that reached no host: 503, not `ok: true` beside nothing.
    for path in ["/api/v1/jobs", "/api/v1/sessions"] {
        let (status, body) = rest(&router, "GET", path, TOKEN, None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}: {body}");
        assert_eq!(body["ok"], false, "{path}: {body}");
        assert_eq!(body["code"], "unreachable", "{path}: {body}");
    }
    // A peek at a session on a host that is off is a retryable gateway
    // failure, not a 500 `internal` that reads as a spacedeck bug.
    let (status, body) = rest(&router, "GET", "/api/v1/sessions/offline/main", TOKEN, None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "unreachable", "{body}");
    assert_eq!(body["host"], "offline", "{body}");
    assert_eq!(body["retryable"], true, "{body}");
    // No body, no content type: every cancel field is optional.
    let (status, body) = rest(
        &router,
        "POST",
        "/api/v1/jobs/sd-01M0Q9KG24AKFRJAP7M14T8P3F/cancel",
        TOKEN,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "unreachable", "{body}");

    let (client, server) = mcp_client(router, TOKEN).await;
    let run = client
        .call_tool(
            CallToolRequestParams::new("run").with_arguments(
                serde_json::json!({"hosts": "offline", "command": ["true"]})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        )
        .await
        .unwrap();
    let answer = run.structured_content.expect("a run answer");
    assert_eq!(answer["ok"], false, "{answer}");
    let fold = &answer["folded"][0];
    assert_eq!(fold["status"], "unreachable", "{answer}");
    assert_eq!(fold["retryable"], true, "{answer}");
    assert!(
        fold["error"]
            .as_str()
            .is_some_and(|e| e.contains("fixture offline")),
        "{answer}"
    );

    let (_, data) = mcp_refusal(
        &client,
        "peek_session",
        serde_json::json!({"host": "offline", "session": "main"}),
    )
    .await;
    assert_eq!(data["code"], "unreachable", "{data}");
    assert_eq!(data["retryable"], true, "{data}");

    let (_, data) = mcp_refusal(
        &client,
        "workflow_query",
        serde_json::json!({"host": "offline"}),
    )
    .await;
    assert_eq!(data["code"], "unreachable", "{data}");
    assert_eq!(data["host"], "offline", "{data}");

    let sessions = client
        .call_tool(CallToolRequestParams::new("list_sessions"))
        .await
        .unwrap()
        .structured_content
        .expect("a sessions answer");
    assert_eq!(sessions["ok"], false, "{sessions}");

    client.cancel().await.unwrap();
    server.abort();
}

/// The same refusal carries the same code on REST and on
/// MCP, and nothing a caller misspells is silently ignored.
#[tokio::test]
async fn a_refusal_has_one_code_on_every_served_face() {
    const TOKEN: &str = "faces-codes";
    let router = spacedeck_server::http::router(offline_deck("codes"), TOKEN.to_owned());

    // An inventory miss: `unknown_host`, and no flag the served faces lack.
    let (status, body) = rest(
        &router,
        "POST",
        "/api/v1/run",
        TOKEN,
        Some(serde_json::json!({"hosts": "stranger", "command": ["true"]})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["code"], "unknown_host", "{body}");
    assert!(
        !body["error"]
            .as_str()
            .unwrap()
            .contains("--unsafe-any-host"),
        "{body}"
    );

    // An unknown sync profile: `not_found`, 404.
    let (status, body) = rest(
        &router,
        "POST",
        "/api/v1/sync",
        TOKEN,
        Some(serde_json::json!({"profile": "nope", "plan": true})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["code"], "not_found", "{body}");

    // `on` is the alias of `hosts`; anything else unknown is refused.
    let (status, body) = rest(&router, "GET", "/api/v1/jobs?on=offline", TOKEN, None).await;
    assert_eq!(body["summary"]["hosts"], 1, "{status}: {body}");
    let (status, body) = rest(&router, "GET", "/api/v1/fleet?bogus=1", TOKEN, None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["code"], "invalid_arguments", "{body}");
    assert!(body["error"].as_str().unwrap().contains("bogus"), "{body}");

    let (client, server) = mcp_client(router, TOKEN).await;
    let (message, data) = mcp_refusal(
        &client,
        "run",
        serde_json::json!({"hosts": "stranger", "command": ["true"]}),
    )
    .await;
    assert_eq!(data["code"], "unknown_host", "{data}");
    assert!(!message.contains("--unsafe-any-host"), "{message}");

    let (_, data) = mcp_refusal(&client, "sync", serde_json::json!({"profile": "nope"})).await;
    assert_eq!(data["code"], "not_found", "{data}");
    let (_, data) = mcp_refusal(&client, "replay", serde_json::json!({"record_id": "nope"})).await;
    assert_eq!(data["code"], "not_found", "{data}");
    let (_, data) = mcp_refusal(
        &client,
        "job_status",
        serde_json::json!({"job_id": "sd-bogus"}),
    )
    .await;
    assert_eq!(data["code"], "invalid_arguments", "{data}");
    // A value outside a declared set is input validation, refused by the
    // schema as a parse failure is: an `isError` result the model reads and
    // corrects (R3-S3), not a JSON-RPC error it may never see.
    for (tool, arguments, value) in [
        ("ledger", serde_json::json!({"by": "bogus"}), "bogus"),
        (
            "peek_session",
            serde_json::json!({"host": "offline", "session": "main", "backend": "screen"}),
            "screen",
        ),
    ] {
        let answer = client
            .call_tool(
                CallToolRequestParams::new(tool)
                    .with_arguments(arguments.as_object().unwrap().clone()),
            )
            .await
            .expect("an input refusal is a tool result");
        assert_eq!(answer.is_error, Some(true), "{tool}: {answer:?}");
        assert!(answer.structured_content.is_none(), "{tool}: {answer:?}");
        let text = format!("{:?}", answer.content);
        assert!(text.contains("invalid_arguments: "), "{tool}: {text}");
        assert!(text.contains(value), "{tool}: {text}");
    }
    client.cancel().await.unwrap();
    server.abort();
}

/// A misspelled or malformed MCP argument is a tool
/// execution error the model can read and correct, carrying the same code.
#[tokio::test]
async fn a_malformed_mcp_argument_is_a_coded_tool_error() {
    const TOKEN: &str = "faces-arguments";
    let router = spacedeck_server::http::router(offline_deck("arguments"), TOKEN.to_owned());
    let (client, server) = mcp_client(router, TOKEN).await;
    // A misspelled read argument is refused by name, not answered as the
    // active listing; a malformed one likewise. Each is a tool execution
    // error, as the MCP specification asks, so a model sees it and corrects the
    // call. The code leads the text, and there is no `structuredContent`: it
    // would have to match the tool's `outputSchema`, and a client that
    // validates it would discard the refusal.
    for (tool, arguments, names) in [
        ("job_status", serde_json::json!({"job": "sd-x"}), "job_id"),
        ("run", serde_json::json!({"command": ["true"]}), "hosts"),
    ] {
        let answer = client
            .call_tool(
                CallToolRequestParams::new(tool)
                    .with_arguments(arguments.as_object().unwrap().clone()),
            )
            .await
            .expect("an argument refusal is a tool result");
        assert_eq!(answer.is_error, Some(true), "{tool}: {answer:?}");
        assert!(answer.structured_content.is_none(), "{tool}: {answer:?}");
        let text = answer
            .content
            .first()
            .and_then(|content| content.as_text())
            .map(|text| text.text.clone())
            .unwrap_or_default();
        assert!(text.starts_with("invalid_arguments: "), "{tool}: {text}");
        assert!(text.contains(names), "{tool}: {text}");
    }

    client.cancel().await.unwrap();
    server.abort();
}

/// REV1-S3: unreachable hosts that failed for the same reason fold into one
/// row, whatever their error sentence says about which host it was; and
/// REV1-S5: an MCP job listing that reached no host is a failure with a code,
/// as `list_sessions` and REST are.
#[tokio::test]
async fn unreachable_hosts_fold_by_reason_and_an_unanswered_listing_is_an_error() {
    const TOKEN: &str = "faces-fold";
    let deck = offline_deck_over("fold", "[hosts.a]\n[hosts.c]\n");
    let router = spacedeck_server::http::router(deck, TOKEN.to_owned());
    let (client, server) = mcp_client(router, TOKEN).await;
    let run = client
        .call_tool(
            CallToolRequestParams::new("run").with_arguments(
                serde_json::json!({"hosts": "a,c", "command": ["true"]})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        )
        .await
        .unwrap();
    let answer = run.structured_content.expect("a run answer");
    let folded = answer["folded"].as_array().unwrap();
    assert_eq!(folded.len(), 1, "{answer}");
    assert_eq!(folded[0]["hosts"], "a,c", "{answer}");
    assert_eq!(folded[0]["status"], "unreachable", "{answer}");
    assert_eq!(folded[0]["retryable"], true, "{answer}");

    for (tool, list) in [("job_status", "active"), ("list_sessions", "sessions")] {
        let result = client
            .call_tool(CallToolRequestParams::new(tool))
            .await
            .unwrap();
        assert_eq!(result.is_error, Some(true), "{tool}: {result:?}");
        let body = result.structured_content.expect("the listing is kept");
        assert_eq!(body["ok"], false, "{tool}: {body}");
        assert_eq!(body["code"], "unreachable", "{tool}: {body}");
        assert!(body[list].is_array(), "{tool}: {body}");
    }
    client.cancel().await.unwrap();
    server.abort();
}

/// REV2-S1: every `isError` result this face gives either carries no
/// `structuredContent` or carries content its tool's `outputSchema` accepts —
/// the MCP specification's MUST, which a validating client enforces by
/// discarding the result.
#[tokio::test]
async fn every_error_result_s_structured_content_matches_its_output_schema() {
    const TOKEN: &str = "faces-schema";
    let router = spacedeck_server::http::router(offline_deck("schema"), TOKEN.to_owned());
    let (client, server) = mcp_client(router, TOKEN).await;
    let tools = client.list_all_tools().await.unwrap();
    let calls = [
        ("run", serde_json::json!({"command": ["true"]})),
        ("history", serde_json::json!({"limit": -1})),
        ("job_status", serde_json::json!({"job": "x"})),
        ("job_status", serde_json::json!({})),
        ("list_sessions", serde_json::json!({})),
        ("submit", serde_json::json!({"manifest": 3})),
        ("watch_start", serde_json::json!({"kind": "nope"})),
        ("fleet_status", serde_json::json!({"bogus": true})),
    ];
    for (tool, arguments) in calls {
        let answer = client
            .call_tool(
                CallToolRequestParams::new(tool)
                    .with_arguments(arguments.as_object().unwrap().clone()),
            )
            .await
            .expect("a tool result");
        assert_eq!(
            answer.is_error,
            Some(true),
            "{tool} {arguments}: {answer:?}"
        );
        let Some(structured) = answer.structured_content else {
            continue;
        };
        let schema = tools
            .iter()
            .find(|candidate| candidate.name == tool)
            .and_then(|candidate| candidate.output_schema.clone())
            .expect("an output schema");
        let schema = serde_json::Value::Object((*schema).clone());
        assert!(
            conforms(&schema, &schema, &structured),
            "{tool} {arguments}: {structured} does not match its outputSchema"
        );
    }
    client.cancel().await.unwrap();
    server.abort();
}
