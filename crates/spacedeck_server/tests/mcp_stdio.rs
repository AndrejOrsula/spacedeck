//! The MCP face, driven by a real client over an in-memory pipe.
//!
//! What a client declares at `initialize` ends up in the audit record of what
//! it does, and the resource list names the schema.
//! Nothing here reaches a host: the plan gate answers a six-host `run` with a
//! plan, which is a record and no connection.

#![cfg(feature = "mcp")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
// The legacy subscribe pair is exactly what a pre-2026-07-28 client sends,
// and exercising it is the point of the test that calls it.
#![allow(deprecated)]

use std::collections::BTreeMap;

use rmcp::model::{
    CallToolRequestParams, ClientCapabilities, ClientInfo, Implementation, ProtocolVersion,
    TASKS_EXTENSION_ID,
};
use rmcp::ServiceExt as _;
use spacedeck::audit::AuditLog;
use spacedeck::plan::PlanStore;
use spacedeck::ssh::SshTransport;
use spacedeck::Inventory;
use spacedeck_server::Spacedeck;

const INVENTORY: &str = r#"
[hosts."h[1-6]"]
addr = "h[1-6].example"
tags = ["gpu"]

[groups]
work = ["h[1-6]"]
"#;

/// A server with its own audit log and plan store, never the operator's.
fn deck(name: &str) -> (Spacedeck, std::path::PathBuf) {
    let (config, inventory) = Inventory::from_toml(INVENTORY).unwrap();
    let dir = std::env::temp_dir().join(format!("spacedeck-mcp-{}-{name}", std::process::id()));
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
    (deck, audit)
}

/// A client that declares `extensions`, connected to `deck` over a pipe.
async fn connect(
    deck: Spacedeck,
    protocol: ProtocolVersion,
    extensions: &[&str],
) -> rmcp::service::RunningService<rmcp::RoleClient, ClientInfo> {
    let (client_side, server_side) = tokio::io::duplex(1 << 16);
    let (server_read, server_write) = tokio::io::split(server_side);
    tokio::spawn(async move {
        let running = deck.serve((server_read, server_write)).await.unwrap();
        let _ = running.waiting().await;
    });

    let mut capabilities = ClientCapabilities::default();
    if !extensions.is_empty() {
        capabilities.extensions = Some(
            extensions
                .iter()
                .map(|id| ((*id).to_owned(), serde_json::Map::new()))
                .collect::<BTreeMap<_, _>>(),
        );
    }
    let mut info = ClientInfo::new(capabilities, Implementation::new("test-client", "0.0.1"));
    info.protocol_version = protocol;
    let (client_read, client_write) = tokio::io::split(client_side);
    info.serve((client_read, client_write)).await.unwrap()
}

/// The records the audit log holds, oldest first.
fn records(path: &std::path::Path) -> Vec<serde_json::Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// A `run` over the six-host group, which the gate answers with a plan.
fn planned_run() -> CallToolRequestParams {
    let mut arguments = serde_json::Map::new();
    arguments.insert("hosts".to_owned(), serde_json::json!("@work"));
    arguments.insert("command".to_owned(), serde_json::json!(["true"]));
    CallToolRequestParams::new("run").with_arguments(arguments)
}

#[tokio::test]
async fn a_client_that_declares_the_tasks_extension_is_recorded_declaring_it() {
    let (deck, audit) = deck("declares");
    let client = connect(deck, ProtocolVersion::V_2026_07_28, &[TASKS_EXTENSION_ID]).await;
    let answer = client.call_tool(planned_run()).await.unwrap();
    assert!(!answer.is_error.unwrap_or(false), "{answer:?}");

    let records = records(&audit);
    assert_eq!(records.len(), 1, "{records:?}");
    let record = &records[0];
    assert_eq!(record["face"], "mcp");
    assert_eq!(record["action"], "run");
    assert_eq!(record["plan_only"], true);
    assert_eq!(record["client"]["name"], "test-client");
    assert_eq!(record["client"]["version"], "0.0.1");
    assert_eq!(record["client"]["protocol"], "2026-07-28");
    assert_eq!(
        record["client"]["extensions"],
        serde_json::json!([TASKS_EXTENSION_ID])
    );
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn a_client_that_declares_nothing_is_recorded_declaring_none() {
    let (deck, audit) = deck("declares-none");
    let client = connect(deck, ProtocolVersion::V_2025_11_25, &[]).await;
    client.call_tool(planned_run()).await.unwrap();

    let records = records(&audit);
    assert_eq!(records.len(), 1, "{records:?}");
    let record = &records[0];
    assert_eq!(record["client"]["name"], "test-client");
    assert_eq!(record["client"]["protocol"], "2025-11-25");
    // Absent, not an empty list: the key says "declared none" by not being
    // there, which is what an older reader of the file expects.
    assert!(record["client"].get("extensions").is_none(), "{record}");
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn the_resource_list_names_the_schema() {
    let (deck, _) = deck("resources");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let listed = client.list_resources(None).await.unwrap();
    let uris: Vec<&str> = listed.resources.iter().map(|r| r.uri.as_str()).collect();
    assert_eq!(
        uris,
        vec![
            "spacedeck://schema",
            "spacedeck://fleet/status",
            "spacedeck://jobs"
        ]
    );
    let templates = client.list_resource_templates(None).await.unwrap();
    assert_eq!(
        templates.resource_templates[0].uri_template,
        "spacedeck://jobs/{id}/log"
    );

    let read = client
        .read_resource(rmcp::model::ReadResourceRequestParams::new(
            "spacedeck://schema",
        ))
        .await
        .unwrap();
    let rmcp::model::ResourceContents::TextResourceContents { text, .. } = &read.contents[0] else {
        panic!("the schema is text");
    };
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(text).unwrap()["schema"],
        "spacedeck/v1"
    );
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn the_jobs_resource_reads_as_the_tool_does_and_subscribes_by_name() {
    let (deck, _) = deck("subscribe");
    let client = connect(deck, ProtocolVersion::V_2025_11_25, &[]).await;
    // Six hosts nobody can reach: an empty active index, not an error.
    let read = client
        .read_resource(rmcp::model::ReadResourceRequestParams::new(
            "spacedeck://jobs",
        ))
        .await
        .unwrap();
    let rmcp::model::ResourceContents::TextResourceContents {
        text, mime_type, ..
    } = &read.contents[0]
    else {
        panic!("json text");
    };
    assert_eq!(mime_type.as_deref(), Some("application/json"));
    let body: serde_json::Value = serde_json::from_str(text).unwrap();
    assert_eq!(body["active"], serde_json::json!([]));

    // The legacy pair: a known URI is watched, an unknown one is refused by
    // name, and unsubscribing is idempotent.
    client
        .subscribe(rmcp::model::SubscribeRequestParams::new("spacedeck://jobs"))
        .await
        .unwrap();
    client
        .subscribe(rmcp::model::SubscribeRequestParams::new(
            "spacedeck://jobs/sd-01X/log",
        ))
        .await
        .unwrap();
    let refused = client
        .subscribe(rmcp::model::SubscribeRequestParams::new("spacedeck://nope"))
        .await;
    assert!(refused.is_err());
    client
        .unsubscribe(rmcp::model::UnsubscribeRequestParams::new(
            "spacedeck://jobs",
        ))
        .await
        .unwrap();
    client
        .unsubscribe(rmcp::model::UnsubscribeRequestParams::new(
            "spacedeck://jobs",
        ))
        .await
        .unwrap();
    let missing = client
        .read_resource(rmcp::model::ReadResourceRequestParams::new(
            "spacedeck://nope",
        ))
        .await;
    assert!(missing.is_err());
    client.cancel().await.unwrap();
}
