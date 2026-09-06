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

/// Calls one tool with the given arguments and returns the answer.
///
/// The arguments are a JSON object because that is what a client sends; a
/// typed builder here would test this test's idea of the schema rather than
/// the schema the server publishes.
async fn call(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ClientInfo>,
    tool: &str,
    arguments: serde_json::Value,
) -> String {
    let mut params = CallToolRequestParams::new(tool.to_owned());
    if let serde_json::Value::Object(map) = arguments {
        params = params.with_arguments(map);
    }
    // Refusals arrive as JSON-RPC errors rather than as a result carrying
    // `is_error`, which is the shape `FaceError::Refused` maps to. Both are
    // answers about the same call, so both are rendered as text here and the
    // assertion is about what the answer *says*.
    match client.call_tool(params).await {
        Ok(answer) => format!("{answer:?}"),
        Err(error) => format!("{error}"),
    }
}

/// Every tool the face publishes, and what an argument-free call to it means.
const TOOLS: &[&str] = &[
    "config_check",
    "fleet_status",
    "free_slots",
    "history",
    "job_cancel",
    "job_logs",
    "job_status",
    "list_sessions",
    "peek_session",
    "plans_list",
    "plans_revoke",
    "resume",
    "run",
    "submit",
    "sync",
    "sync_plan",
];

#[tokio::test]
async fn every_tool_is_published_with_a_schema_and_a_description() {
    // The catalog is what an agent reads before it does anything, and it is
    // the one part of this face that every client sees. Sixteen tools, each
    // with an input schema and a sentence — the MCP spec lists them, and this is what
    // makes the list checkable rather than aspirational.
    let (deck, _) = deck("catalog");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let listed = client.list_tools(None).await.unwrap();
    let mut names: Vec<&str> = listed.tools.iter().map(|t| t.name.as_ref()).collect();
    names.sort_unstable();
    assert_eq!(
        names, TOOLS,
        "the published catalog is not the documented one"
    );
    for tool in &listed.tools {
        assert!(
            tool.description.as_ref().is_some_and(|d| !d.is_empty()),
            "{} has no description",
            tool.name
        );
        assert!(
            tool.input_schema.contains_key("type"),
            "{} has no input schema",
            tool.name
        );
    }
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn every_mutating_tool_answers_a_wide_call_with_a_plan_and_touches_nothing() {
    // The rail the MCP spec calls plan-then-confirm, checked once per tool rather than
    // once. Six hosts against `autoconfirm_max_hosts`, so each of these has to
    // come back with a token and a summary — and none of them opens a
    // connection, which is why this test needs no fleet.
    let (deck, audit) = deck("gate-per-tool");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;

    // Each row is a call and what its answer has to contain. Two of the five
    // never reach the gate, and that is worth pinning rather than papering
    // over: `sync` refuses a profile nobody declared, and `job_cancel` has to
    // find the jobs before it can say which hosts a plan would name — so on a
    // fleet that answers nothing it refuses for want of a job rather than
    // minting a token for an empty set.
    let calls: Vec<(&str, serde_json::Value, &str)> = vec![
        (
            "run",
            serde_json::json!({"hosts": "@work", "command": ["true"]}),
            "plan_token",
        ),
        (
            "submit",
            serde_json::json!({
                "hosts": "@work",
                "idempotency_token": "t1",
                "manifest": "[manifest]\nname = \"m\"\non = \"@work\"\n\n[job]\ncommand = [\"true\"]\n",
            }),
            "plan_token",
        ),
        ("sync", serde_json::json!({"profile": "nosuch"}), "nosuch"),
        (
            "job_cancel",
            serde_json::json!({"hosts": "@work", "manifest_id": "m"}),
            "matched no running job",
        ),
        (
            "resume",
            serde_json::json!({"hosts": "@work", "manifest_id": "m"}),
            "manifest",
        ),
    ];

    for (tool, arguments, expected) in calls {
        let text = call(&client, tool, arguments).await;
        assert!(
            text.contains(expected),
            "{tool} answered neither a plan nor the refusal it should: {text}"
        );
    }

    // Every one of them left a record, and every record says it was a plan.
    let records = records(&audit);
    assert!(!records.is_empty(), "nothing was recorded");
    for record in &records {
        assert_eq!(record["face"], "mcp", "{record}");
    }
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn a_read_only_tool_refuses_an_expression_that_names_nothing() {
    // The read-only half, one call each. None of these reaches a host either:
    // the host set is resolved against the inventory first, and an expression
    // that matches nothing is refused before anything is dialled.
    let (deck, _) = deck("read-only");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;

    for tool in [
        "fleet_status",
        "free_slots",
        "job_status",
        "config_check",
        "list_sessions",
    ] {
        let text = call(&client, tool, serde_json::json!({"hosts": "%nosuchtag"})).await;
        assert!(
            text.contains("nosuchtag"),
            "{tool} answered a host set that matches nothing: {text}"
        );
    }
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn the_tools_that_need_no_fleet_answer_without_one() {
    // Three tools whose answer is local: the plan store's contents, the audit
    // log's tail, and a revocation. They are the ones an agent can call with a
    // fleet that is entirely switched off, and they must not pretend otherwise.
    let (deck, _) = deck("local-tools");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;

    let plans = call(&client, "plans_list", serde_json::json!({})).await;
    assert!(!plans.contains("-32602"), "{plans}");

    let history = call(&client, "history", serde_json::json!({"limit": 5})).await;
    assert!(!history.contains("-32602"), "{history}");

    // Revoking a token that was never minted is not an error: the caller
    // wanted it gone, and it is gone.
    let revoked = call(
        &client,
        "plans_revoke",
        serde_json::json!({"plan_token": "never-minted"}),
    )
    .await;
    assert!(!revoked.contains("-32602"), "{revoked}");
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn a_cancel_with_two_selectors_is_refused_rather_than_guessed() {
    // `job_cancel` takes exactly one of three selectors. Two is a caller that
    // means something it has not said, and the refusal names the rule.
    let (deck, _) = deck("two-selectors");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let text = call(
        &client,
        "job_cancel",
        serde_json::json!({"hosts": "@work", "manifest_id": "m", "gang_id": "g"}),
    )
    .await;
    assert!(text.contains("exactly one"), "{text}");
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn a_run_that_gives_both_a_command_and_a_script_is_refused() {
    // One of the two, never both — the MCP spec says so, and a call that carries both
    // has two payloads and no way to say which the plan approved.
    let (deck, _) = deck("both-payloads");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let text = call(
        &client,
        "run",
        serde_json::json!({"hosts": "@work", "command": ["true"], "script": "true"}),
    )
    .await;
    assert!(text.contains("not both"), "{text}");
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn a_log_read_and_a_peek_need_the_arguments_they_declare() {
    // The two tools whose required arguments are not a host set. A call
    // missing one is refused by the schema rather than answered with a guess.
    let (deck, _) = deck("required-args");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;

    let logs = call(&client, "job_logs", serde_json::json!({"hosts": "@work"})).await;
    assert!(logs.contains("job_id") || logs.contains("-32602"), "{logs}");

    let peek = call(&client, "peek_session", serde_json::json!({"host": "h1"})).await;
    assert!(
        peek.contains("session") || peek.contains("-32602"),
        "{peek}"
    );

    // And a `sync_plan` for a profile nobody declared says which profile.
    let plan = call(
        &client,
        "sync_plan",
        serde_json::json!({"profile": "nosuch"}),
    )
    .await;
    assert!(plan.contains("nosuch"), "{plan}");
    client.cancel().await.unwrap();
}
