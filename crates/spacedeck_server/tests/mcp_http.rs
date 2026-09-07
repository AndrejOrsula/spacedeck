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

use rmcp::model::{
    CacheScope, CallToolRequestParams, ClientCapabilities, ClientInfo, Implementation,
    ProtocolVersion, ReadResourceRequestParams, SubscriptionFilter,
};
use rmcp::service::ClientLifecycleMode;
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::ClientServiceExt as _;
use spacedeck::audit::AuditLog;
use spacedeck::plan::PlanStore;
use spacedeck::ssh::SshTransport;
use spacedeck::Inventory;
use spacedeck_server::Spacedeck;

const TOKEN: &str = "correct-horse-battery-staple";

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
    let dir =
        std::env::temp_dir().join(format!("spacedeck-mcp-http-{}-{name}", std::process::id()));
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

/// A client over the streamable-HTTP transport, carrying a bearer token.
///
/// The error type is stringly on purpose: what these tests assert about a
/// refusal is that the handshake did not complete, and rmcp's initialise error
/// is an enum this crate has no reason to match on.
async fn connect(
    uri: &str,
    token: Option<&str>,
) -> Result<rmcp::service::RunningService<rmcp::RoleClient, ClientInfo>, String> {
    let mut config =
        rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig::with_uri(uri);
    // The bare token: rmcp's reqwest client calls `bearer_auth`, which adds
    // the scheme itself.
    config.auth_header = token.map(ToOwned::to_owned);
    let transport = StreamableHttpClientTransport::from_config(config);
    let mut info = ClientInfo::new(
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
    assert_eq!(tools.len(), 23, "the same twenty-three tools as over stdio");
    assert!(tools.iter().any(|t| t.name == "run"));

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
    let (uri, _audit, server) = served("noauth").await;
    assert!(
        connect(&uri, None).await.is_err(),
        "an unauthenticated client completed the handshake"
    );
    assert!(
        connect(&uri, Some("wrong-token")).await.is_err(),
        "a wrong token completed the handshake"
    );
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

    client.cancel().await.ok();
    assert!(
        records(&audit).is_empty(),
        "a refused call is not an action: {:?}",
        records(&audit)
    );

    server.abort();
}
