//! REST and MCP submit retries share one durable target-side submission.
//!
//! This drives both service faces against one [`Spacedeck`] and one real
//! [`LocalTransport`]. The target writes a marker once for each submission
//! member; retries must return the typed idempotent answer without adding
//! marker lines or target job records.

#![cfg(all(feature = "http", feature = "mcp-http"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt as _;
use rmcp::model::{
    CallToolRequestParams, ClientCapabilities, ClientInfo, Implementation, ProtocolVersion,
};
use rmcp::service::ClientLifecycleMode;
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::ClientServiceExt as _;
use spacedeck::audit::AuditLog;
use spacedeck::plan::PlanStore;
use spacedeck::token::TokenAuthority;
use spacedeck::transport::LocalTransport;
use spacedeck::Inventory;
use spacedeck_server::Spacedeck;
use tower::ServiceExt as _;

const API_TOKEN: &str = "submission-parity-api-token";
const MANIFEST_ID: &str = "submission-parity";
const GANG_MANIFEST_ID: &str = "submission-parity-gang";
static FIXTURE_SERIAL: AtomicU64 = AtomicU64::new(0);

struct Fixture {
    deck: Spacedeck,
    root: PathBuf,
    marker: PathBuf,
    ledger: PathBuf,
    manifest: String,
}

impl Fixture {
    fn new() -> Self {
        Self::new_with_ledger(true)
    }

    fn new_without_ledger() -> Self {
        Self::new_with_ledger(false)
    }

    fn new_with_ledger(inject_ledger: bool) -> Self {
        let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "spacedeck-submission-parity-{}-{serial}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let target_root = root.join("target");
        std::fs::create_dir_all(&target_root).expect("target fixture root");
        let marker = target_root.join("marker");
        // The server selects its ledger beside the injected audit path.
        let audit = root.join("audit.jsonl");
        let ledger = root.join("ledger.jsonl");
        let config_text = format!(
            "[defaults]\nmax_concurrent = 1\njob_retention_days = 0\n\n[hosts.target]\naddr = \"target\"\npeer_addr = \"127.0.0.1\"\nstate_root = {:?}\n\n[groups]\nwork = [\"target\"]\n",
            target_root.display().to_string()
        );
        let (mut config, inventory) = Inventory::from_toml(&config_text).expect("fixture config");
        config.token_authority = Some(
            TokenAuthority::new("target", local_machine_id(), "submission-parity")
                .expect("fixture authority"),
        );
        let manifest = format!(
            "[manifest]\nname = \"{MANIFEST_ID}\"\non = \"target\"\n\n[matrix]\nseed = [\"first\", \"second\"]\n\n[job]\ncommand = [\"sh\", \"-c\", \"printf '%s\\n' {{seed}} >> {}\"]\n",
            marker.display()
        );
        let deck = Spacedeck::new_with_transport(
            config,
            inventory,
            Arc::new(LocalTransport::new()),
            PlanStore::at(root.join("plans")),
            inject_ledger.then(|| AuditLog::at(audit)),
            None,
            None,
        );
        Self {
            deck,
            root,
            marker,
            ledger,
            manifest,
        }
    }

    fn rest_request(&self, token: &str) -> Request<Body> {
        Self::rest_request_with_manifest(token, &self.manifest)
    }

    fn rest_request_with_manifest(token: &str, manifest: &str) -> Request<Body> {
        Request::builder()
            .uri("/api/v1/submit")
            .method("POST")
            .header("Authorization", format!("Bearer {API_TOKEN}"))
            .header("Content-Type", "application/json")
            .body(Body::from(
                serde_json::json!({
                    "manifest": manifest,
                    "hosts": "target",
                    "drain": true,
                    "idempotency_token": token,
                })
                .to_string(),
            ))
            .expect("REST submit request")
    }

    fn mcp_arguments(&self, token: &str) -> serde_json::Map<String, serde_json::Value> {
        Self::mcp_arguments_with_manifest(token, &self.manifest)
    }

    fn mcp_arguments_with_manifest(
        token: &str,
        manifest: &str,
    ) -> serde_json::Map<String, serde_json::Value> {
        serde_json::json!({
            "manifest": manifest,
            "hosts": "target",
            "drain": true,
            "idempotency_token": token,
        })
        .as_object()
        .expect("MCP submit arguments")
        .clone()
    }

    fn gang_manifest(&self) -> String {
        format!(
            "[manifest]\nname = \"{GANG_MANIFEST_ID}\"\nkind = \"gang\"\non = \"target\"\nworkers = 1\ncoord_port = 29501\n\n[job]\ncommand = [\"sh\", \"-c\", \"printf '%s\\n' gang >> {}\"]\n",
            self.marker.display()
        )
    }

    fn marker_lines(&self) -> Vec<String> {
        std::fs::read_to_string(&self.marker)
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn ledger_lines(&self) -> Vec<serde_json::Value> {
        std::fs::read_to_string(&self.ledger)
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).expect("scratch ledger entry"))
            .collect()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn local_machine_id() -> String {
    for path in ["/etc/machine-id", "/var/lib/dbus/machine-id"] {
        if let Ok(value) = std::fs::read_to_string(path) {
            let value = value.trim();
            if !value.is_empty() {
                return value.to_owned();
            }
        }
    }
    let output = std::process::Command::new("uname")
        .arg("-n")
        .output()
        .expect("uname target identity");
    let value = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    assert!(
        !value.is_empty(),
        "the loopback target has no machine identity"
    );
    value
}

async fn rest_submit(
    app: &axum::Router,
    request: Request<Body>,
) -> (StatusCode, serde_json::Value) {
    let response = app.clone().oneshot(request).await.expect("REST response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("REST body")
        .to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).expect("REST JSON response"),
    )
}

async fn connect_mcp(uri: &str) -> rmcp::service::RunningService<rmcp::RoleClient, ClientInfo> {
    let mut config =
        rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig::with_uri(uri);
    config.auth_header = Some(API_TOKEN.to_owned());
    let transport = StreamableHttpClientTransport::from_config(config);
    let mut info = ClientInfo::new(
        ClientCapabilities::default(),
        Implementation::new("submission-parity", "0.0.1"),
    );
    info.protocol_version = ProtocolVersion::V_2026_07_28;
    info.serve_with_lifecycle(
        transport,
        ClientLifecycleMode::Discover {
            preferred_versions: vec![ProtocolVersion::V_2026_07_28],
        },
    )
    .await
    .expect("MCP handshake")
}

async fn mcp_submit(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ClientInfo>,
    arguments: serde_json::Map<String, serde_json::Value>,
) -> serde_json::Value {
    let answer = client
        .call_tool(CallToolRequestParams::new("submit").with_arguments(arguments))
        .await
        .expect("MCP submit response");
    assert!(!answer.is_error.unwrap_or(false), "{answer:?}");
    serde_json::to_value(&answer.structured_content).expect("MCP structured response")
}

fn assert_placed_for(body: &serde_json::Value, manifest_id: &str, total: usize) {
    assert_eq!(body["manifest_id"], manifest_id, "{body}");
    assert_eq!(body["total"].as_u64(), Some(total as u64), "{body}");
    assert_eq!(body["finished"].as_array().map(Vec::len), Some(2), "{body}");
    assert_eq!(body["running"].as_array().map(Vec::len), Some(0), "{body}");
    assert_eq!(body["unplaced"].as_array().map(Vec::len), Some(0), "{body}");
}

fn assert_placed(body: &serde_json::Value) {
    assert_placed_for(body, MANIFEST_ID, 2);
}

fn assert_gang_placed(body: &serde_json::Value) {
    assert_eq!(body["manifest_id"], GANG_MANIFEST_ID, "{body}");
    assert_eq!(body["total"].as_u64(), Some(1), "{body}");
    assert_eq!(body["finished"].as_array().map(Vec::len), Some(0), "{body}");
    assert_eq!(body["running"].as_array().map(Vec::len), Some(1), "{body}");
    assert_eq!(body["unplaced"].as_array().map(Vec::len), Some(0), "{body}");
}

fn assert_already_done(body: &serde_json::Value) -> String {
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["idempotent"], true, "{body}");
    let owner = body["manifest_id"].as_str().expect("existing owner");
    assert_eq!(owner.len(), 64, "{body}");
    assert!(owner.bytes().all(|byte| byte.is_ascii_hexdigit()), "{body}");
    owner.to_owned()
}

async fn assert_one_target_job_set(fixture: &Fixture, app: &axum::Router) {
    assert_target_job_set(fixture, app, MANIFEST_ID, &["first", "second"]).await;
    let entries = fixture.ledger_lines();
    assert_eq!(entries.len(), 2, "production injected ledger: {entries:?}");
    assert!(entries.iter().all(|entry| entry["manifest"] == MANIFEST_ID));
}

async fn assert_target_job_set(
    fixture: &Fixture,
    app: &axum::Router,
    manifest_id: &str,
    expected_marker: &[&str],
) {
    let expected_marker: Vec<String> = expected_marker
        .iter()
        .map(|line| (*line).to_owned())
        .collect();
    for _ in 0..100 {
        if fixture.marker_lines() == expected_marker {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(fixture.marker_lines(), expected_marker);
    let (status, body) = rest_submit(
        app,
        Request::builder()
            .uri("/api/v1/jobs?hosts=target&all=true")
            .header("Authorization", format!("Bearer {API_TOKEN}"))
            .body(Body::empty())
            .expect("job listing request"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = body["results"].as_array().expect("job rows");
    assert_eq!(rows.len(), expected_marker.len(), "{body}");
    assert!(rows.iter().all(|row| row["host"] == "target"), "{body}");
    assert!(
        rows.iter().all(|row| row["manifest_id"] == manifest_id),
        "{body}"
    );
}

#[tokio::test]
async fn rest_retry_and_mcp_retry_share_one_durable_submission() {
    let fixture = Fixture::new();
    let app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());
    let token = "rest-then-mcp-token";

    let (status, first) = rest_submit(&app, fixture.rest_request(token)).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_placed(&first);

    let (status, rest_retry) = rest_submit(&app, fixture.rest_request(token)).await;
    assert_eq!(status, StatusCode::OK, "{rest_retry}");
    let rest_owner = assert_already_done(&rest_retry);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("MCP listener");
    let uri = format!("http://{}/mcp", listener.local_addr().expect("MCP address"));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let client = connect_mcp(&uri).await;
    let mcp_retry = mcp_submit(&client, fixture.mcp_arguments(token)).await;
    let mcp_owner = assert_already_done(&mcp_retry);
    assert_eq!(mcp_owner, rest_owner);
    client.cancel().await.ok();
    server.abort();
    let _ = server.await;

    assert_one_target_job_set(
        &fixture,
        &spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned()),
    )
    .await;
}

#[tokio::test]
async fn submit_without_an_injected_ledger_writes_no_ledger_record() {
    if std::env::var_os("SPACEDECK_Z5_CHILD").is_none() {
        let root = std::env::temp_dir().join(format!(
            "spacedeck-submission-parity-ambient-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        for directory in ["home", "state", "config", "cache", "tmp"] {
            std::fs::create_dir_all(root.join(directory)).expect("ambient regression root");
        }
        let status = std::process::Command::new(
            std::env::current_exe().expect("submission parity test executable"),
        )
        .args([
            "--exact",
            "submit_without_an_injected_ledger_writes_no_ledger_record",
            "--nocapture",
        ])
        .env("SPACEDECK_Z5_CHILD", "1")
        .env("HOME", root.join("home"))
        .env("XDG_STATE_HOME", root.join("state"))
        .env("XDG_CONFIG_HOME", root.join("config"))
        .env("XDG_CACHE_HOME", root.join("cache"))
        .env("TMPDIR", root.join("tmp"))
        .status()
        .expect("run isolated no-ledger regression");
        assert!(status.success(), "isolated no-ledger regression failed");
        let _ = std::fs::remove_dir_all(root);
        return;
    }

    let fixture = Fixture::new_without_ledger();
    let state_root = std::path::PathBuf::from(
        std::env::var_os("XDG_STATE_HOME").expect("private XDG state root"),
    );
    assert!(
        std::fs::read_dir(&state_root)
            .expect("read private XDG state root")
            .next()
            .is_none(),
        "ambient XDG state is not empty before the test"
    );
    let ambient = spacedeck::ledger::Ledger::default_path().expect("private XDG state root");
    assert!(!ambient.exists(), "ambient ledger exists before the test");
    let app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());

    let (status, body) = rest_submit(&app, fixture.rest_request("without-ledger-token")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_placed(&body);
    assert!(fixture.ledger_lines().is_empty());
    assert!(!ambient.exists(), "a no-ledger submit discovered XDG state");
    assert!(
        std::fs::read_dir(state_root)
            .expect("read private XDG state root after submit")
            .next()
            .is_none(),
        "a no-ledger submit created ambient XDG state"
    );
}

#[tokio::test]
async fn mcp_retry_and_rest_retry_share_one_durable_submission() {
    let fixture = Fixture::new();
    let app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("MCP listener");
    let uri = format!("http://{}/mcp", listener.local_addr().expect("MCP address"));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let client = connect_mcp(&uri).await;
    let token = "mcp-then-rest-token";

    let first = mcp_submit(&client, fixture.mcp_arguments(token)).await;
    assert_placed(&first);
    let mcp_retry = mcp_submit(&client, fixture.mcp_arguments(token)).await;
    let mcp_owner = assert_already_done(&mcp_retry);

    let rest_app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());
    let (status, rest_retry) = rest_submit(&rest_app, fixture.rest_request(token)).await;
    assert_eq!(status, StatusCode::OK, "{rest_retry}");
    let rest_owner = assert_already_done(&rest_retry);
    assert_eq!(rest_owner, mcp_owner);

    assert_one_target_job_set(&fixture, &rest_app).await;
    client.cancel().await.ok();
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn rest_and_mcp_gang_retry_share_one_durable_submission() {
    let fixture = Fixture::new();
    let manifest = fixture.gang_manifest();
    let app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());
    let token = "gang-rest-then-mcp-token";

    let (status, first) =
        rest_submit(&app, Fixture::rest_request_with_manifest(token, &manifest)).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_gang_placed(&first);

    let (status, rest_retry) =
        rest_submit(&app, Fixture::rest_request_with_manifest(token, &manifest)).await;
    assert_eq!(status, StatusCode::OK, "{rest_retry}");
    let rest_owner = assert_already_done(&rest_retry);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("MCP listener");
    let uri = format!("http://{}/mcp", listener.local_addr().expect("MCP address"));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let client = connect_mcp(&uri).await;
    let mcp_retry = mcp_submit(
        &client,
        Fixture::mcp_arguments_with_manifest(token, &manifest),
    )
    .await;
    let mcp_owner = assert_already_done(&mcp_retry);
    assert_eq!(mcp_owner, rest_owner);

    let rest_app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());
    assert_target_job_set(&fixture, &rest_app, GANG_MANIFEST_ID, &["gang"]).await;
    client.cancel().await.ok();
    server.abort();
    let _ = server.await;
}
