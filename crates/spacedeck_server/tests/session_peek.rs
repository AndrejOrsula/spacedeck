//! Served session-peek regressions for
//!
//! The transport is a small target fixture: it answers the capability probe,
//! then a session listing, then the requested pane read. No multiplexer or
//! target state is used.

#![cfg(all(feature = "http", feature = "mcp-http"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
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
use spacedeck::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
use tower::ServiceExt as _;

const TOKEN: &str = "session-peek-test";
const HOST: &str = "target";
const SESSION: &str = "main";
const MCP_DEADLINE: Duration = Duration::from_secs(10);

static FIXTURE_SERIAL: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy)]
enum PaneReply {
    MalformedBase64,
    MissingData,
    DumpFailed,
    Unavailable,
    Missing,
    Empty,
}

struct FixtureRoot(PathBuf);

impl Drop for FixtureRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Fixture {
    deck: spacedeck_server::Spacedeck,
    calls: Arc<AtomicUsize>,
    _root: FixtureRoot,
}

#[derive(Clone)]
struct ScriptedTransport {
    reply: PaneReply,
    calls: Arc<AtomicUsize>,
}

impl Transport for ScriptedTransport {
    fn exec<'a>(
        &'a self,
        host: &'a spacedeck::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let reply = self.reply;
        Box::pin(async move {
            if matches!(reply, PaneReply::Unavailable) {
                return Err(TransportError::Unreachable {
                    host: host.name.clone(),
                    message: "fixture offline".to_owned(),
                });
            }
            match call {
                0 => Ok(probe_outcome()),
                1 => Ok(list_outcome(reply)),
                _ => Ok(pane_outcome(reply)),
            }
        })
    }
}

fn probe_outcome() -> ExecOutcome {
    ExecOutcome {
        exit: Some(0),
        stdout: concat!(
            "uname=Linux x86_64\n",
            "host=target\n",
            "sh=yes\n",
            "setsid=yes\n",
            "setsid_wait=yes\n",
            "base64=-d\n",
            "sha256=sha256sum\n",
            "proc=yes\n",
            "machine_id=session-peek-fixture\n",
            "boot_id=session-peek-boot\n",
            "nproc=1\n",
            "path=/bin\n",
            "home=/tmp/session-peek-fixture\n",
        )
        .to_owned(),
        stderr: String::new(),
        truncated: false,
    }
}

fn list_outcome(reply: PaneReply) -> ExecOutcome {
    let stdout = match reply {
        PaneReply::Missing => "now\t1700000000\n".to_owned(),
        _ => "now\t1700000000\ntmux\t1700000000\t0\t1\tmain\n".to_owned(),
    };
    ExecOutcome {
        exit: Some(0),
        stdout,
        stderr: String::new(),
        truncated: false,
    }
}

fn pane_outcome(reply: PaneReply) -> ExecOutcome {
    match reply {
        PaneReply::MalformedBase64 => ExecOutcome {
            exit: Some(0),
            stdout: "data=%%%\n".to_owned(),
            stderr: String::new(),
            truncated: false,
        },
        PaneReply::MissingData => ExecOutcome {
            exit: Some(0),
            stdout: "status=ok\n".to_owned(),
            stderr: String::new(),
            truncated: false,
        },
        PaneReply::DumpFailed => ExecOutcome {
            exit: Some(70),
            stdout: String::new(),
            stderr: "session backend produced no pane dump\n".to_owned(),
            truncated: false,
        },
        PaneReply::Empty => ExecOutcome {
            exit: Some(0),
            stdout: "data=\n".to_owned(),
            stderr: String::new(),
            truncated: false,
        },
        PaneReply::Unavailable | PaneReply::Missing => panic!("no pane read expected"),
    }
}

fn fixture(reply: PaneReply, label: &str) -> Fixture {
    let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
    let root = std::env::temp_dir().join(format!(
        "spacedeck-session-peek-{}-{label}-{serial}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir(&root).expect("exclusive private fixture root");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
            .expect("private fixture mode");
    }

    let inventory_text = format!(
        "[hosts.target]\naddr = \"target\"\nstate_root = {:?}\n",
        root.join("state").display().to_string()
    );
    let (config, inventory) = spacedeck::Inventory::from_toml(&inventory_text).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let transport = Arc::new(ScriptedTransport {
        reply,
        calls: Arc::clone(&calls),
    });
    let deck = spacedeck_server::Spacedeck::new_with_transport(
        config,
        inventory,
        transport,
        spacedeck::plan::PlanStore::at(root.join("plans")),
        None,
        None,
        None,
    );
    Fixture {
        deck,
        calls,
        _root: FixtureRoot(root),
    }
}

async fn rest(router: &axum::Router, path: &str) -> (StatusCode, serde_json::Value) {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri(path)
                .header("Authorization", format!("Bearer {TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| panic!("{path}: not JSON: {}", String::from_utf8_lossy(&bytes)));
    (status, body)
}

async fn mcp_client(
    router: axum::Router,
) -> (
    rmcp::service::RunningService<rmcp::RoleClient, ClientInfo>,
    tokio::task::JoinHandle<Result<(), std::io::Error>>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let mut transport_config =
        rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig::with_uri(
            format!("{base}/mcp"),
        );
    transport_config.auth_header = Some(TOKEN.to_owned());
    let transport = StreamableHttpClientTransport::from_config(transport_config);
    let mut info = ClientInfo::new(
        ClientCapabilities::default(),
        Implementation::new("session-peek-test", "0.0.1"),
    );
    info.protocol_version = ProtocolVersion::V_2026_07_28;
    let client = match tokio::time::timeout(
        MCP_DEADLINE,
        info.serve_with_lifecycle(
            transport,
            ClientLifecycleMode::Discover {
                preferred_versions: vec![ProtocolVersion::V_2026_07_28],
            },
        ),
    )
    .await
    {
        Ok(Ok(client)) => client,
        Ok(Err(error)) => {
            abort_mcp_server(server).await;
            panic!("MCP initialization failed: {error:?}");
        }
        Err(_) => {
            abort_mcp_server(server).await;
            panic!("MCP initialization exceeded {MCP_DEADLINE:?}");
        }
    };
    (client, server)
}

async fn abort_mcp_server(server: tokio::task::JoinHandle<Result<(), std::io::Error>>) {
    server.abort();
    let joined = tokio::time::timeout(MCP_DEADLINE, server)
        .await
        .expect("MCP server abort deadline");
    if let Err(error) = joined {
        assert!(
            error.is_cancelled(),
            "MCP server ended unexpectedly: {error:?}"
        );
    }
}

async fn stop_mcp(
    client: rmcp::service::RunningService<rmcp::RoleClient, ClientInfo>,
    server: tokio::task::JoinHandle<Result<(), std::io::Error>>,
) {
    let cancel = tokio::time::timeout(MCP_DEADLINE, client.cancel()).await;
    abort_mcp_server(server).await;
    match cancel {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => panic!("MCP client cancellation failed: {error:?}"),
        Err(error) => panic!("MCP client cancellation exceeded {MCP_DEADLINE:?}: {error}"),
    }
}

async fn mcp_refusal(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ClientInfo>,
    arguments: serde_json::Value,
) -> Result<(String, serde_json::Value), String> {
    let result = tokio::time::timeout(
        MCP_DEADLINE,
        client.call_tool(
            CallToolRequestParams::new("peek_session")
                .with_arguments(arguments.as_object().unwrap().clone()),
        ),
    )
    .await
    .map_err(|_| format!("MCP call exceeded {MCP_DEADLINE:?}"))?;
    match result {
        Err(rmcp::ServiceError::McpError(error)) => Ok((
            error.message.into_owned(),
            error.data.unwrap_or(serde_json::Value::Null),
        )),
        other => Err(format!("expected MCP refusal, got {other:?}")),
    }
}

fn peek_args(session: &str) -> serde_json::Value {
    serde_json::json!({
        "host": HOST,
        "session": session,
        "backend": "tmux",
        "lines": 10,
    })
}

fn assert_internal_host(status: StatusCode, body: &serde_json::Value) {
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["code"], "internal", "{body}");
    assert_eq!(body["host"], HOST, "{body}");
    assert!(body.get("retryable").is_none(), "{body}");
}

fn assert_mcp_internal_host(data: &serde_json::Value) {
    assert_eq!(data["code"], "internal", "{data}");
    assert_eq!(data["host"], HOST, "{data}");
    assert!(data.get("retryable").is_none(), "{data}");
}

#[tokio::test]
async fn rest_peek_malformed_base64_is_internal_with_host() {
    let Fixture { deck, calls, _root } = fixture(PaneReply::MalformedBase64, "rest-malformed");
    let router = spacedeck_server::http::router(deck, TOKEN.to_owned());
    let (status, body) = rest(&router, "/api/v1/sessions/target/main?backend=tmux").await;
    assert_internal_host(status, &body);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn rest_peek_dump_failure_is_internal_with_host() {
    let Fixture { deck, calls, _root } = fixture(PaneReply::DumpFailed, "rest-dump-failed");
    let router = spacedeck_server::http::router(deck, TOKEN.to_owned());
    let (status, body) = rest(&router, "/api/v1/sessions/target/main?backend=tmux").await;
    assert_internal_host(status, &body);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn rest_peek_missing_data_is_internal_with_host() {
    let Fixture { deck, calls, _root } = fixture(PaneReply::MissingData, "rest-missing-data");
    let router = spacedeck_server::http::router(deck, TOKEN.to_owned());
    let (status, body) = rest(&router, "/api/v1/sessions/target/main?backend=tmux").await;
    assert_internal_host(status, &body);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn rest_peek_unanswered_host_is_retryable_unreachable() {
    let Fixture { deck, calls, _root } = fixture(PaneReply::Unavailable, "rest-unavailable");
    let router = spacedeck_server::http::router(deck, TOKEN.to_owned());
    let (status, body) = rest(&router, "/api/v1/sessions/target/main?backend=tmux").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["code"], "unreachable", "{body}");
    assert_eq!(body["host"], HOST, "{body}");
    assert_eq!(body["retryable"], true, "{body}");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn rest_peek_absent_session_is_not_found() {
    let Fixture { deck, calls, _root } = fixture(PaneReply::Missing, "rest-missing");
    let router = spacedeck_server::http::router(deck, TOKEN.to_owned());
    let (status, body) = rest(&router, "/api/v1/sessions/target/missing?backend=tmux").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["code"], "not_found", "{body}");
    assert_eq!(body["host"], HOST, "{body}");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn rest_peek_control_character_is_invalid_before_transport() {
    let Fixture { deck, calls, _root } = fixture(PaneReply::Unavailable, "rest-invalid");
    let router = spacedeck_server::http::router(deck, TOKEN.to_owned());
    let (status, body) = rest(&router, "/api/v1/sessions/target/bad%0Aname?backend=tmux").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["code"], "invalid_arguments", "{body}");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn rest_peek_empty_pane_keeps_success_schema() {
    let Fixture { deck, calls, _root } = fixture(PaneReply::Empty, "rest-empty");
    let router = spacedeck_server::http::router(deck, TOKEN.to_owned());
    let (status, body) = rest(&router, "/api/v1/sessions/target/main?backend=tmux").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["schema"], "spacedeck/v1", "{body}");
    assert_eq!(body["host"], HOST, "{body}");
    assert_eq!(body["session"], SESSION, "{body}");
    assert_eq!(body["backend"], "tmux", "{body}");
    assert_eq!(body["text"], "", "{body}");
    assert!(body.get("ok").is_none(), "{body}");
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn mcp_peek_malformed_base64_is_internal_with_host() {
    let Fixture { deck, calls, _root } = fixture(PaneReply::MalformedBase64, "mcp-malformed");
    let (client, server) = mcp_client(spacedeck_server::http::router(deck, TOKEN.to_owned())).await;
    let refusal = mcp_refusal(&client, peek_args(SESSION)).await;
    stop_mcp(client, server).await;
    let (_, data) = refusal.expect("expected MCP refusal");
    assert_mcp_internal_host(&data);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn mcp_peek_dump_failure_is_internal_with_host() {
    let Fixture { deck, calls, _root } = fixture(PaneReply::DumpFailed, "mcp-dump-failed");
    let (client, server) = mcp_client(spacedeck_server::http::router(deck, TOKEN.to_owned())).await;
    let refusal = mcp_refusal(&client, peek_args(SESSION)).await;
    stop_mcp(client, server).await;
    let (_, data) = refusal.expect("expected MCP refusal");
    assert_mcp_internal_host(&data);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn mcp_peek_missing_data_is_internal_with_host() {
    let Fixture { deck, calls, _root } = fixture(PaneReply::MissingData, "mcp-missing-data");
    let (client, server) = mcp_client(spacedeck_server::http::router(deck, TOKEN.to_owned())).await;
    let refusal = mcp_refusal(&client, peek_args(SESSION)).await;
    stop_mcp(client, server).await;
    let (_, data) = refusal.expect("expected MCP refusal");
    assert_mcp_internal_host(&data);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn mcp_peek_unanswered_host_is_retryable_unreachable() {
    let Fixture { deck, calls, _root } = fixture(PaneReply::Unavailable, "mcp-unavailable");
    let (client, server) = mcp_client(spacedeck_server::http::router(deck, TOKEN.to_owned())).await;
    let refusal = mcp_refusal(&client, peek_args(SESSION)).await;
    stop_mcp(client, server).await;
    let (_, data) = refusal.expect("expected MCP refusal");
    assert_eq!(data["code"], "unreachable", "{data}");
    assert_eq!(data["host"], HOST, "{data}");
    assert_eq!(data["retryable"], true, "{data}");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn mcp_peek_absent_session_is_not_found() {
    let Fixture { deck, calls, _root } = fixture(PaneReply::Missing, "mcp-missing");
    let (client, server) = mcp_client(spacedeck_server::http::router(deck, TOKEN.to_owned())).await;
    let refusal = mcp_refusal(&client, peek_args("missing")).await;
    stop_mcp(client, server).await;
    let (_, data) = refusal.expect("expected MCP refusal");
    assert_eq!(data["code"], "not_found", "{data}");
    assert_eq!(data["host"], HOST, "{data}");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn mcp_peek_control_character_is_invalid_before_transport() {
    let Fixture { deck, calls, _root } = fixture(PaneReply::Unavailable, "mcp-invalid");
    let (client, server) = mcp_client(spacedeck_server::http::router(deck, TOKEN.to_owned())).await;
    let refusal = mcp_refusal(&client, peek_args("bad\nname")).await;
    stop_mcp(client, server).await;
    let (_, data) = refusal.expect("expected MCP refusal");
    assert_eq!(data["code"], "invalid_arguments", "{data}");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn mcp_peek_empty_pane_keeps_success_schema() {
    let Fixture { deck, calls, _root } = fixture(PaneReply::Empty, "mcp-empty");
    let (client, server) = mcp_client(spacedeck_server::http::router(deck, TOKEN.to_owned())).await;
    let answer = tokio::time::timeout(
        MCP_DEADLINE,
        client.call_tool(
            CallToolRequestParams::new("peek_session")
                .with_arguments(peek_args(SESSION).as_object().unwrap().clone()),
        ),
    )
    .await;
    stop_mcp(client, server).await;
    let answer = answer
        .expect("MCP call deadline")
        .expect("peek call succeeds");
    let body = answer.structured_content.expect("peek answer");
    assert_eq!(body["schema"], "spacedeck/v1", "{body}");
    assert_eq!(body["host"], HOST, "{body}");
    assert_eq!(body["session"], SESSION, "{body}");
    assert_eq!(body["backend"], "tmux", "{body}");
    assert_eq!(body["text"], "", "{body}");
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}
