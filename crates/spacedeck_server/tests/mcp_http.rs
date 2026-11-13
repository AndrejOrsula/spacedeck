//! The MCP face over streamable HTTP, driven by a real client (was by design).
//!
//! `tests/mcp_stdio.rs` drives the stdio face and `tests/http_api.rs` drives
//! the REST routes; nothing drove `/mcp`, which is the path an agent on
//! another machine takes and the one Claude Code takes by default. What is
//! exercised here is that path end to end: the bearer guard on the nested
//! service, the handshake at `2026-07-28`, the tool catalog, and a `run` wide
//! enough that the plan gate answers with a plan rather than a connection.

#![cfg(all(feature = "mcp-http", feature = "http"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use rmcp::ClientServiceExt as _;
use rmcp::model::{
    CacheScope, CallToolRequestParams, ClientCapabilities, ClientConfig, Implementation,
    PaginatedRequestParams, ProtocolVersion, ReadResourceRequestParams, ResultType,
    SubscriptionFilter,
};
use rmcp::service::ClientLifecycleMode;
use rmcp::transport::StreamableHttpClientTransport;
use spacedeck::Inventory;
use spacedeck::audit::AuditLog;
use spacedeck::plan::PlanStore;
use spacedeck::ssh::SshTransport;
use spacedeck::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
use spacedeck_server::Spacedeck;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const TOKEN: &str = "correct-horse-battery-staple";
const OVERFLOW_STDOUT_BYTES: usize = 8 * 1024 * 1024;
/// The result size past which the text block stops repeating the structured
/// content.
const ANSWER_BUDGET_BYTES: u64 = 15 * 1024 * 1024;
/// What the official Rust SDK accepts for one message.
const SDK_MESSAGE_LIMIT_BYTES: usize = 16 * 1024 * 1024;
const OVERFLOW_MARKER: &str = "spacedeck: output passed 8388608 bytes and was truncated\n";

#[derive(Clone)]
struct CountingTransport {
    calls: Arc<AtomicUsize>,
}

impl Transport for CountingTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a spacedeck::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: String::new(),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

struct OverflowTransport;

impl Transport for OverflowTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a spacedeck::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: "X".repeat(OVERFLOW_STDOUT_BYTES),
                stderr: String::new(),
                truncated: true,
            })
        })
    }
}

/// The token the phone gets.
const READONLY: &str = "read-only-and-nothing-else";

const INVENTORY: &str = r#"
[defaults]
# Not the default five seconds, so a `ttlMs` of the sampler's window cannot be
# confused with one of the watcher's cadence.
sampler_ttl = "11s"

[hosts."h[1-6]"]
addr = "h[1-6].example"
tags = ["gpu"]

[groups]
work = ["h[1-6]"]
"#;

/// A server on a loopback port, with its own audit log and plan store.
async fn served(name: &str) -> (String, std::path::PathBuf, tokio::task::JoinHandle<()>) {
    let (config, inventory) = Inventory::from_toml(INVENTORY).unwrap();
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-mcp-http-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let audit = dir.join("audit.jsonl");
    let deck = Spacedeck::new(
        config,
        inventory,
        SshTransport::from_user_config("nobody".to_owned()),
        PlanStore::at(dir.clone()),
        Some(AuditLog::at(audit.clone())),
        None,
    )
    .with_schema(serde_json::json!({"schema": "spacedeck/v1"}));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let router = spacedeck_server::http::router_with_tokens(
        deck,
        TOKEN.to_owned(),
        Some(READONLY.to_owned()),
        None,
    );
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (format!("http://{bound}/mcp"), audit, server)
}

fn counting_deck(name: &str) -> (Spacedeck, Arc<AtomicUsize>) {
    let (config, inventory) = Inventory::from_toml(INVENTORY).unwrap();
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-mcp-http-expired-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let calls = Arc::new(AtomicUsize::new(0));
    let transport = CountingTransport {
        calls: Arc::clone(&calls),
    };
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(transport),
        PlanStore::at(dir),
        None,
        None,
        None,
    );
    (deck, calls)
}

fn expire_plan(deck: &Spacedeck, token: &str) {
    let path = deck.plans().path().join(format!("{token}.json"));
    let mut stored: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).expect("the preview stored a plan")).unwrap();
    stored["expires_at"] = serde_json::json!(0);
    std::fs::write(path, serde_json::to_vec(&stored).unwrap()).unwrap();
}

/// A client over the streamable-HTTP transport, carrying a bearer token.
///
/// The error type is stringly on purpose: what these tests assert about a
/// refusal is that the handshake did not complete, and rmcp's initialise error
/// is an enum this crate has no reason to match on.
async fn connect(
    uri: &str,
    token: Option<&str>,
) -> Result<rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>, String> {
    let mut config =
        rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig::with_uri(uri);
    // The bare token: rmcp's reqwest client calls `bearer_auth`, which adds
    // the scheme itself.
    config.auth_header = token.map(ToOwned::to_owned);
    let transport = StreamableHttpClientTransport::from_config(config);
    let mut info = ClientConfig::new(
        ClientCapabilities::default(),
        Implementation::new("test-client", "0.0.1"),
    );
    info.protocol_version = ProtocolVersion::V_2026_07_28;
    // `server/discover` and self-contained per-request metadata: the modern
    // lifecycle, and the one this face had never been driven with. The legacy
    // `initialize` handshake does not attach the `_meta` a 2026-07-28 server
    // requires on every request, so a client that used it had every call after
    // the handshake refused.
    info.serve_with_lifecycle(
        transport,
        ClientLifecycleMode::Discover {
            preferred_versions: vec![ProtocolVersion::V_2026_07_28],
        },
    )
    .await
    .map_err(|e| e.to_string())
}

/// The records the audit log holds, oldest first.
fn records(path: &std::path::Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// The handshake, the catalog and the resources, over the transport an agent
/// on another machine actually uses.
#[tokio::test]
async fn the_streamable_http_face_serves_the_same_catalog() {
    let (uri, _audit, server) = served("catalog").await;
    let client = connect(&uri, Some(TOKEN)).await.expect("the handshake");

    let info = client.peer_info().expect("the server answered initialize");
    assert_eq!(info.protocol_version, ProtocolVersion::V_2026_07_28);

    let tools = client.list_all_tools().await.unwrap();
    assert_eq!(tools.len(), 32, "the same thirty-two tools as over stdio");
    assert!(tools.iter().any(|t| t.name == "run"));
    for name in [
        "workflow_query",
        "workflow_control",
        "workflow_submit",
        "workflow_copy",
    ] {
        assert!(tools.iter().any(|tool| tool.name == name), "{name}");
    }

    // Asked twice, answered in the same order: a client is allowed to cache
    // this, and an order that wobbles makes a cache a source of surprises.
    let again = client.list_all_tools().await.unwrap();
    let names: Vec<_> = tools.iter().map(|t| t.name.clone()).collect();
    let names_again: Vec<_> = again.iter().map(|t| t.name.clone()).collect();
    assert_eq!(names, names_again);

    let resources = client.list_all_resources().await.unwrap();
    assert!(
        resources.iter().any(|r| r.uri == "spacedeck://schema"),
        "{resources:?}"
    );

    client.cancel().await.ok();
    server.abort();
}

/// The nested service does not inherit the handlers' own authorisation, so the
/// guard on `/mcp` is what stops the whole tool catalog — `run` and `submit`
/// included — from being reachable by anything that can open the port.
#[tokio::test]
async fn the_mcp_endpoint_refuses_a_client_with_no_token() {
    let (uri, audit, server) = served("noauth").await;
    for token in [None, Some("wrong-token")] {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let address = uri
            .strip_prefix("http://")
            .and_then(|uri| uri.strip_suffix("/mcp"))
            .expect("loopback MCP URL");
        let mut stream = tokio::net::TcpStream::connect(address)
            .await
            .expect("MCP listener");
        let authorization = token
            .map(|token| format!("Authorization: Bearer {token}\r\n"))
            .unwrap_or_default();
        let body = "{}";
        stream
            .write_all(
                format!(
                    "POST /mcp HTTP/1.1\r\nHost: {address}\r\n{authorization}\
                     Content-Type: application/json\r\nContent-Length: {}\r\n\
                     Connection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .expect("send unauthorized MCP request");
        let mut response = Vec::new();
        stream
            .read_to_end(&mut response)
            .await
            .expect("read unauthorized MCP response");
        let response = String::from_utf8(response).expect("HTTP response is UTF-8");
        let (headers, body) = response.split_once("\r\n\r\n").expect("HTTP response body");
        assert!(headers.starts_with("HTTP/1.1 401"), "{headers}");
        assert!(
            headers
                .to_ascii_lowercase()
                .contains("content-type: application/json"),
            "refusal was not JSON: {headers}"
        );
        let envelope: serde_json::Value =
            serde_json::from_str(body).expect("JSON refusal envelope");
        assert_eq!(envelope["ok"], false, "{envelope}");
        assert_eq!(envelope["code"], "unauthorized", "{envelope}");
        assert!(
            envelope["error"].as_str().is_some_and(|e| !e.is_empty()),
            "{envelope}"
        );
        assert!(
            !audit.exists(),
            "an unauthorized handshake wrote audit state"
        );
    }
    server.abort();
}

/// A `run` over six hosts is a plan, not a fan-out — the same rail the stdio
/// face applies, from a face that had never been driven. The record it leaves
/// names the protocol the client spoke.
#[tokio::test]
async fn a_wide_run_over_http_is_answered_with_a_plan_and_recorded_as_one() {
    let (uri, audit, server) = served("plan").await;
    let client = connect(&uri, Some(TOKEN)).await.expect("the handshake");

    let mut arguments = serde_json::Map::new();
    arguments.insert("hosts".to_owned(), serde_json::json!("@work"));
    arguments.insert("command".to_owned(), serde_json::json!(["true"]));
    let answer = client
        .call_tool(CallToolRequestParams::new("run").with_arguments(arguments))
        .await
        .unwrap();
    assert!(!answer.is_error.unwrap_or(false), "{answer:?}");
    let body = serde_json::to_value(&answer.structured_content).unwrap();
    assert_eq!(body["confirmation_required"], true, "{body}");
    assert!(body["plan_token"].as_str().is_some_and(|t| !t.is_empty()));

    client.cancel().await.ok();

    let records = records(&audit);
    assert_eq!(records.len(), 1, "{records:?}");
    let record = &records[0];
    assert_eq!(record["action"], "run");
    assert_eq!(record["plan_only"], true, "nothing was executed");
    // The protocol is the client's own: it is carried per request in `_meta`.
    // The name is not. On the stateless streamable-HTTP path rmcp rebuilds the
    // peer for each request from that `_meta` alone and fills the rest with
    // `Implementation::default()`, so the record names the SDK rather than the
    // client that declared itself at initialize. That is a property of the
    // transport, recorded here rather than papered over.
    assert_eq!(record["client"]["protocol"], "2026-07-28", "{record}");
    assert_eq!(record["client"]["name"], "rmcp", "{record}");

    server.abort();
}

/// One authorised `POST /mcp` on its own connection: the response head and
/// its body, with a chunked body put back together.
async fn raw_post(address: &str, extra: &str, body: &str) -> Result<(String, Vec<u8>), String> {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let mut stream = tokio::net::TcpStream::connect(address)
        .await
        .map_err(|error| format!("connect: {error}"))?;
    let request = format!(
        "POST /mcp HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {TOKEN}\r\n\
         Content-Type: application/json\r\nAccept: application/json, text/event-stream\r\n\
         {extra}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|error| format!("send: {error}"))?;
    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .await
        .map_err(|error| format!("read: {error}"))?;
    let split = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or_else(|| "response had no head".to_owned())?;
    let head = String::from_utf8_lossy(&response[..split]).into_owned();
    if !head.starts_with("HTTP/1.1 20") {
        return Err(format!("request was refused: {head}"));
    }
    let mut rest = &response[split + 4..];
    if header(&head, "transfer-encoding").as_deref() != Some("chunked") {
        return Ok((head, rest.to_vec()));
    }
    let mut body = Vec::new();
    loop {
        let line = rest
            .windows(2)
            .position(|window| window == b"\r\n")
            .ok_or_else(|| "chunk had no size line".to_owned())?;
        let size = std::str::from_utf8(&rest[..line])
            .ok()
            .and_then(|size| usize::from_str_radix(size.trim(), 16).ok())
            .ok_or_else(|| "chunk size was not hexadecimal".to_owned())?;
        if size == 0 {
            return Ok((head, body));
        }
        let chunk = rest
            .get(line + 2..line + 2 + size)
            .ok_or_else(|| "chunk was cut short".to_owned())?;
        body.extend_from_slice(chunk);
        rest = &rest[line + 2 + size + 2..];
    }
}

/// A response header's value, by lower-case name.
fn header(head: &str, name: &str) -> Option<String> {
    head.lines().find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.eq_ignore_ascii_case(name)
            .then(|| value.trim().to_owned())
    })
}

/// The exact answer to the 8 MiB `run`: one JSON body, the stream whole in
/// the structured content, and a short notice as the text block because
/// repeating the stream would pass the answer budget.
fn check_eight_mib_answer(headers: &str, body: &[u8]) -> Result<(), String> {
    if header(headers, "content-type").as_deref() != Some("application/json") {
        return Err(format!("8 MiB run was not answered as JSON: {headers}"));
    }
    let answer: serde_json::Value = serde_json::from_slice(body)
        .map_err(|error| format!("8 MiB run answer was not JSON: {error}"))?;
    let answer = &answer["result"];
    if answer["isError"] != false {
        return Err(format!(
            "8 MiB run was marked as an error: {}",
            answer["isError"]
        ));
    }
    let structured = &answer["structuredContent"];
    let expected = serde_json::json!({
        "schema": "spacedeck/v1",
        "ok": true,
        "folded": [{
            "hosts": "h1",
            "status": "ok",
            "exit": 0,
            "stdout": "X".repeat(OVERFLOW_STDOUT_BYTES),
            "stderr": OVERFLOW_MARKER,
        }],
        "summary": {
            "total": 1,
            "ok": 1,
            "failed": 0,
            "unreachable": 0,
        },
    });
    if structured != &expected {
        return Err("structured 8 MiB run answer differed from the exact contract".to_owned());
    }
    let text = answer["content"][0]["text"]
        .as_str()
        .ok_or_else(|| "8 MiB run omitted its text JSON content".to_owned())?;
    let notice: serde_json::Value = serde_json::from_str(text)
        .map_err(|error| format!("8 MiB text content was not JSON: {error}"))?;
    let repeated = notice["result_bytes"].as_u64().unwrap_or(0);
    if notice["notice"] != "text_omitted"
        || notice["read"] != "structuredContent"
        || notice["limit_bytes"] != ANSWER_BUDGET_BYTES
        || repeated <= ANSWER_BUDGET_BYTES
    {
        return Err(format!("8 MiB text block was not the notice: {notice}"));
    }
    if body.len() >= SDK_MESSAGE_LIMIT_BYTES {
        return Err(format!(
            "8 MiB run answer is {} bytes, over the SDK's message limit",
            body.len()
        ));
    }
    Ok(())
}

#[tokio::test]
async fn mcp_http_json_terminal_response_preserves_eight_mib_run_output() {
    let (config, inventory) = Inventory::from_toml(INVENTORY).unwrap();
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-mcp-http-json-overflow-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(OverflowTransport),
        PlanStore::at(dir.clone()),
        None,
        None,
        None,
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let router = spacedeck_server::http::router(deck, TOKEN.to_owned());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    let uri = format!("http://{bound}/mcp");

    let outcome = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        // First the exact bytes off the socket, then the same call through
        // the official SDK client, which refuses a JSON body over 16 MiB
        // (since 3.9, RUSTSEC-2026-0462) and so could not read this answer
        // while it carried the 8 MiB twice.
        let address = uri
            .strip_prefix("http://")
            .and_then(|uri| uri.strip_suffix("/mcp"))
            .expect("loopback MCP URL");
        // One self-contained 2026-07-28 request: the stateless path, which is
        // the one this mount answers with a single JSON body.
        let (headers, body) = raw_post(
            address,
            "MCP-Protocol-Version: 2026-07-28\r\nMcp-Method: tools/call\r\nMcp-Name: run\r\n",
            &serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "run",
                    "arguments": {"hosts": "h1", "command": ["true"]},
                    "_meta": {
                        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                        "io.modelcontextprotocol/clientInfo":
                            {"name": "raw-client", "version": "0.0.1"},
                        "io.modelcontextprotocol/clientCapabilities": {},
                    },
                },
            })
            .to_string(),
        )
        .await?;
        check_eight_mib_answer(&headers, &body)?;

        let client = connect(&uri, Some(TOKEN))
            .await
            .map_err(|error| format!("handshake failed: {error}"))?;
        let result = async {
            let mut arguments = serde_json::Map::new();
            arguments.insert("hosts".to_owned(), serde_json::json!("h1"));
            arguments.insert("command".to_owned(), serde_json::json!(["true"]));
            let answer = client
                .call_tool(CallToolRequestParams::new("run").with_arguments(arguments))
                .await
                .map_err(|error| format!("the SDK client did not get the 8 MiB run: {error}"))?;
            let structured = serde_json::to_value(&answer.structured_content)
                .map_err(|error| format!("structured content: {error}"))?;
            if structured["folded"][0]["stdout"].as_str().map(str::len)
                != Some(OVERFLOW_STDOUT_BYTES)
            {
                return Err("the SDK client did not receive the whole stream".to_owned());
            }
            let tools = client
                .list_tools(None)
                .await
                .map_err(|error| format!("catalog request after 8 MiB run failed: {error}"))?;
            if !tools.tools.iter().any(|tool| tool.name == "run") {
                return Err("catalog request after 8 MiB run omitted run".to_owned());
            }
            Ok(())
        }
        .await;
        client.cancel().await.ok();
        result
    })
    .await;

    server.abort();
    let _ = server.await;
    let _ = std::fs::remove_dir_all(&dir);
    outcome
        .expect("MCP HTTP 8 MiB regression exceeded 30 seconds")
        .expect("MCP HTTP 8 MiB regression failed");
}

#[tokio::test]
async fn an_expired_mcp_http_plan_is_refused_before_transport() {
    let (deck, calls) = counting_deck("mcp");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bound = listener.local_addr().unwrap();
    let router = spacedeck_server::http::router(deck.clone(), TOKEN.to_owned());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    let uri = format!("http://{bound}/mcp");
    let client = connect(&uri, Some(TOKEN)).await.expect("the handshake");

    let mut arguments = serde_json::Map::new();
    arguments.insert("hosts".to_owned(), serde_json::json!("@work"));
    arguments.insert("command".to_owned(), serde_json::json!(["true"]));
    let preview = client
        .call_tool(CallToolRequestParams::new("run").with_arguments(arguments.clone()))
        .await
        .unwrap();
    let body = serde_json::to_value(&preview.structured_content).unwrap();
    let token = body["plan_token"].as_str().expect("a plan token");
    assert_eq!(calls.load(Ordering::SeqCst), 0, "planning reached a host");

    // Expiry is private plan metadata, independent of the HMAC binding. This
    // simulates time passing without sleeping through the fifteen-minute TTL.
    expire_plan(&deck, token);
    arguments.insert("plan_token".to_owned(), serde_json::json!(token));
    let refused = client
        .call_tool(CallToolRequestParams::new("run").with_arguments(arguments))
        .await
        .expect_err("an expired approval is refused");
    assert!(refused.to_string().contains("expired"), "{refused}");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "an expired approval reached the target transport"
    );
    client.cancel().await.ok();
    server.abort();
}

/// What a read is worth keeping, and for how long (SEP-2549), and the
/// subscription path 2026-07-28 replaced `resources/subscribe` with.
#[tokio::test]
async fn a_read_says_how_fresh_it_is_and_a_listen_is_accepted() {
    let (uri, _audit, server) = served("fresh").await;
    let client = connect(&uri, Some(TOKEN)).await.expect("the handshake");

    // The fleet is served from the sampler, so its answer is fresh for exactly
    // the sampler's window — eleven seconds here — and it names hosts, so it
    // is the client's to cache and no intermediary's.
    let read = client
        .read_resource(ReadResourceRequestParams::new("spacedeck://fleet/status"))
        .await
        .unwrap();
    assert_eq!(read.ttl_ms, Some(11_000));
    assert_eq!(read.cache_scope, Some(CacheScope::Private));

    // A job's log changes no faster than a watcher looks, which is the
    // cadence the jobs resource is given too.
    let jobs = client
        .read_resource(ReadResourceRequestParams::new("spacedeck://jobs"))
        .await
        .unwrap();
    assert_eq!(jobs.ttl_ms, Some(5_000));

    let listed = client.list_resources(None).await.unwrap();
    assert_eq!(listed.cache_scope, Some(CacheScope::Private));

    // `subscriptions/listen` is the 2026-07-28 spelling; the server answers
    // with the subset of what was asked for that it knows how to watch.
    let subscription = client
        .listen(
            SubscriptionFilter::builder()
                .resource_subscription("spacedeck://jobs")
                .resource_subscription("spacedeck://nothing")
                .build(),
        )
        .await
        .unwrap();
    assert_eq!(
        subscription
            .acknowledged()
            .resource_subscriptions
            .as_deref(),
        Some(&["spacedeck://jobs".to_owned()][..])
    );

    drop(subscription);
    client.cancel().await.ok();
    server.abort();
}

/// The read-only token over `/mcp`: the reads answer, the rest is refused.
#[tokio::test]
async fn the_read_only_token_calls_a_read_only_tool_and_no_other() {
    let (uri, audit, server) = served("readonly-tools").await;
    let client = connect(&uri, Some(READONLY))
        .await
        .expect("the handshake, which is a read");

    // A read-only tool answers: this is the point of the token, not a
    // consolation for it.
    let answer = client
        .call_tool(CallToolRequestParams::new("plans_list"))
        .await
        .unwrap();
    assert!(!answer.is_error.unwrap_or(false), "{answer:?}");

    // `run` is refused before the plan gate, so no token is minted and
    // nothing is recorded: the refusal is about what this caller may ask for,
    // not about how wide the ask was.
    let mut arguments = serde_json::Map::new();
    arguments.insert("hosts".to_owned(), serde_json::json!("@work"));
    arguments.insert("command".to_owned(), serde_json::json!(["true"]));
    let refused = client
        .call_tool(CallToolRequestParams::new("run").with_arguments(arguments))
        .await;
    let text = format!("{refused:?}");
    assert!(text.contains("read-only token"), "{text}");

    // Workflow control is mutating even when the request is incomplete: the
    // readonly rail rejects it before argument validation or the target path.
    let mut workflow_arguments = serde_json::Map::new();
    workflow_arguments.insert("action".to_owned(), serde_json::json!("acquire"));
    workflow_arguments.insert("host".to_owned(), serde_json::json!("h1"));
    let workflow_refused = client
        .call_tool(
            CallToolRequestParams::new("workflow_control").with_arguments(workflow_arguments),
        )
        .await;
    let workflow_text = format!("{workflow_refused:?}");
    assert!(workflow_text.contains("read-only token"), "{workflow_text}");

    client.cancel().await.ok();
    assert!(
        records(&audit).is_empty(),
        "a refused call is not an action: {:?}",
        records(&audit)
    );

    server.abort();
}

#[tokio::test]
async fn the_read_only_mcp_catalog_lists_only_allowed_tools() {
    let (uri, _audit, server) = served("readonly-catalog").await;
    let client = connect(&uri, Some(READONLY))
        .await
        .expect("the read-only handshake");

    // Ask through the paginated protocol shape, as list_all_tools does. The
    // filtered page must retain the same complete-page and schema metadata,
    // while its cache cannot be public because a full-grant caller sees a
    // different catalog.
    let listed = client
        .list_tools(Some(PaginatedRequestParams::default()))
        .await
        .unwrap();
    assert_eq!(listed.result_type, Some(ResultType::COMPLETE));
    assert_eq!(listed.next_cursor, None);
    assert_eq!(listed.ttl_ms, Some(0));
    assert_eq!(listed.cache_scope, Some(CacheScope::Private));

    let mut names: Vec<&str> = listed.tools.iter().map(|tool| tool.name.as_ref()).collect();
    names.sort_unstable();
    assert_eq!(
        names,
        [
            "config_check",
            "doctor",
            "fleet_status",
            "free_slots",
            "gpus_idle",
            "history",
            "job_logs",
            "job_status",
            "ledger",
            "list_sessions",
            "peek_session",
            "ping",
            "plans_list",
            "sync_plan",
            "watch_status",
            "workflow_query",
        ]
    );
    for tool in &listed.tools {
        assert_eq!(
            tool.annotations
                .as_ref()
                .and_then(|annotations| annotations.read_only_hint),
            Some(true),
            "read-only catalog exposed an unclassified tool: {}",
            tool.name
        );
        assert_eq!(
            tool.input_schema.get("type"),
            Some(&serde_json::json!("object"))
        );
        assert_eq!(
            tool.output_schema
                .as_ref()
                .and_then(|schema| schema.get("type")),
            Some(&serde_json::json!("object")),
            "{} has no object output schema",
            tool.name
        );
    }
    for name in [
        "run",
        "submit",
        "job_cancel",
        "plans_revoke",
        "workflow_control",
        "workflow_submit",
        "workflow_copy",
    ] {
        assert!(
            !names.contains(&name),
            "mutating tool leaked into catalog: {name}"
        );
    }

    client.cancel().await.ok();
    server.abort();
}

/// Sends one raw `POST /mcp` with the given `Host` and bearer token and
/// returns the response's status code.
///
/// Raw on purpose: the rmcp client derives `Host` from the URI it dials, and
/// the address a tailnet peer dials is not one a test on loopback can reach.
async fn mcp_status_with_host(uri: &str, host: &str, token: Option<&str>) -> u16 {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let authority = uri
        .strip_prefix("http://")
        .and_then(|rest| rest.strip_suffix("/mcp"))
        .expect("an http://<addr>/mcp uri");
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "host-test", "version": "0.0.1"}
        }
    })
    .to_string();
    let authorization = token
        .map(|token| format!("Authorization: Bearer {token}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "POST /mcp HTTP/1.1\r\nHost: {host}\r\n{authorization}Content-Type: application/json\r\nAccept: application/json, text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let mut stream = tokio::net::TcpStream::connect(authority).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut head = [0_u8; 12];
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        stream.read_exact(&mut head),
    )
    .await
    .expect("the server answered in time")
    .unwrap();
    let line = std::str::from_utf8(&head).unwrap();
    line[9..12].parse().unwrap()
}

/// Sends one raw request to `/mcp` and returns its status, its
/// `Mcp-Session-Id` header if any, and the head and whatever of the body
/// arrived with it.
///
/// Raw for the same reason as [`mcp_status_with_host`], and because a legacy
/// session's answer is an event stream that stays open: only the head and the
/// first read are taken.
async fn mcp_raw(
    uri: &str,
    method: &str,
    session: Option<&str>,
    body: &str,
) -> (u16, Option<String>, String) {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let authority = uri
        .strip_prefix("http://")
        .and_then(|rest| rest.strip_suffix("/mcp"))
        .expect("an http://<addr>/mcp uri");
    let session = session
        .map(|id| format!("Mcp-Session-Id: {id}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "{method} /mcp HTTP/1.1\r\nHost: {authority}\r\nAuthorization: Bearer {TOKEN}\r\n{session}Content-Type: application/json\r\nAccept: application/json, text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let mut stream = tokio::net::TcpStream::connect(authority).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut received = Vec::new();
    let mut chunk = [0_u8; 4096];
    while !received.windows(4).any(|window| window == b"\r\n\r\n") {
        let read = tokio::time::timeout(std::time::Duration::from_secs(5), stream.read(&mut chunk))
            .await
            .expect("the server answered in time")
            .unwrap();
        assert!(read > 0, "the connection closed before the head ended");
        received.extend_from_slice(&chunk[..read]);
    }
    let text = String::from_utf8_lossy(&received).into_owned();
    let status = text[9..12].parse().unwrap();
    let session = text
        .lines()
        .take_while(|line| !line.is_empty())
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("mcp-session-id")
                .then(|| value.trim().to_owned())
        });
    (status, session, text)
}

/// Rmcp keeps a legacy session until it is deleted or idles out for
/// five minutes, with no count limit, so the mount bounds how many are open.
/// The one past the bound is a 503 `refused`, not the SDK's 500, and opens
/// nothing; a stateless client is not counted; deleting a session gives its
/// place back.
#[tokio::test]
async fn the_mcp_mount_bounds_open_legacy_sessions_and_frees_a_closed_one() {
    const MAX_MCP_SESSIONS: usize = 64;
    let (uri, _audit, server) = served("session-bound").await;
    let initialize = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "session-bound", "version": "0.0.1"}
        }
    })
    .to_string();
    let mut sessions = Vec::new();
    for opened in 0..MAX_MCP_SESSIONS {
        let (status, session, head) = mcp_raw(&uri, "POST", None, &initialize).await;
        assert_eq!(status, 200, "session {opened}: {head}");
        sessions.push(session.unwrap_or_else(|| panic!("session {opened} has no id: {head}")));
    }

    let (status, session, answer) = mcp_raw(&uri, "POST", None, &initialize).await;
    assert_eq!(status, 503, "{answer}");
    assert_eq!(session, None, "a refused initialize still opened a session");
    assert!(answer.contains(r#""code":"refused""#), "{answer}");
    assert!(answer.contains("64 MCP sessions are open"), "{answer}");
    // A `2026-07-28` client opens no session, so a full table does not
    // refuse it.
    let client = connect(&uri, Some(TOKEN))
        .await
        .expect("a stateless handshake at the bound");
    assert!(!client.list_all_tools().await.unwrap().is_empty());
    client.cancel().await.ok();

    let (status, _, head) = mcp_raw(&uri, "DELETE", Some(&sessions[0]), "").await;
    assert!((200..300).contains(&status), "{head}");
    let (status, session, head) = mcp_raw(&uri, "POST", None, &initialize).await;
    assert_eq!(status, 200, "{head}");
    assert!(session.is_some(), "{head}");
    server.abort();
}

/// The documented deployment is a tailnet address or a `MagicDNS` name, and a
/// client dialling either sends that as its `Host`. rmcp's default
/// allowlist admits only loopback names, so `/mcp` answered 403 to exactly the
/// peers it exists for while the REST routes beside it answered 200. The token
/// is still what decides: the same request without it is 401.
#[tokio::test]
async fn the_mcp_endpoint_answers_at_a_tailnet_host_and_still_needs_the_token() {
    let (uri, _audit, server) = served("tailnet-host").await;
    let port = uri
        .rsplit(':')
        .next()
        .and_then(|rest| rest.strip_suffix("/mcp"))
        .unwrap()
        .to_owned();
    for host in [
        format!("100.101.102.103:{port}"),
        format!("edge.tail1234.ts.net:{port}"),
        format!("127.0.0.1:{port}"),
    ] {
        assert_eq!(
            mcp_status_with_host(&uri, &host, Some(TOKEN)).await,
            200,
            "Host: {host} with the token"
        );
        assert_eq!(
            mcp_status_with_host(&uri, &host, None).await,
            401,
            "Host: {host} without a token"
        );
    }
    server.abort();
}

/// Over the transport a remote agent uses: every published
/// `outputSchema` is an object at its root, and an argument that does not
/// deserialize is an `isError` tool result — the channel the MCP specification
/// gives input validation, so a model can correct its call — whose text
/// begins with `invalid_arguments`.
#[tokio::test]
async fn the_remote_catalog_and_its_refusals_are_machine_readable() {
    let (uri, _audit, server) = served("machine-readable").await;
    let client = connect(&uri, Some(TOKEN)).await.expect("the handshake");
    for tool in client.list_all_tools().await.unwrap() {
        if let Some(schema) = tool.output_schema.as_ref() {
            assert_eq!(
                schema.get("type"),
                Some(&serde_json::json!("object")),
                "{}",
                tool.name
            );
        }
    }
    let refused = client
        .call_tool(
            CallToolRequestParams::new("history").with_arguments(
                serde_json::json!({"limit": -1})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        )
        .await
        .expect("an argument refusal is a tool execution error");
    assert_eq!(refused.is_error, Some(true), "{refused:?}");
    assert!(refused.structured_content.is_none(), "{refused:?}");
    assert!(
        format!("{:?}", refused.content).contains("invalid_arguments: "),
        "{refused:?}"
    );
    // `on`, the command line's spelling of `hosts`, is listed in the schema of
    // every read tool that takes `hosts`, not accepted silently (REV2-S3).
    for tool in client.list_all_tools().await.unwrap() {
        let properties = tool.input_schema.get("properties");
        let takes_hosts = properties.and_then(|p| p.get("hosts")).is_some();
        let read_only = tool
            .annotations
            .as_ref()
            .and_then(|annotations| annotations.read_only_hint)
            .unwrap_or(false);
        if takes_hosts && read_only {
            assert!(
                properties.and_then(|p| p.get("on")).is_some(),
                "{} accepts `on` without listing it",
                tool.name
            );
        }
    }
    client.cancel().await.ok();
    server.abort();
}
