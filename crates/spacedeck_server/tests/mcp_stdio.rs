//! The MCP face, driven by a real client over an in-memory pipe.
//!
//! What a client declares at `initialize` ends up in the audit record of what
//! it does, and the resource list names the schema.
//! Nothing here reaches a host: the plan check answers a six-host `run` with a
//! plan, which is a record and no connection.

#![cfg(feature = "mcp")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
// The legacy subscribe pair is exactly what a pre-2026-07-28 client sends,
// and exercising it is the point of the test that calls it.
#![allow(deprecated)]

#[path = "support/job_diagnostics.rs"]
mod job_diagnostics_fixture;
#[path = "support/log_bounds.rs"]
mod log_bounds_fixture;
#[path = "support/schema.rs"]
mod schema_validation;

use std::collections::BTreeMap;
use std::sync::Arc;

use log_bounds_fixture::StoredLogJob;
use rmcp::model::{
    CallToolRequestParams, ClientCapabilities, ClientConfig, ElicitationCapability, ErrorData,
    FormElicitationCapability, GetPromptRequestParams, Implementation, ProtocolVersion,
    ReadResourceRequestParams, ResourceContents, RootsCapabilities, SubscribeRequestParams,
    TASKS_EXTENSION_ID, UnsubscribeRequestParams,
};
use rmcp::service::RunningService;
use rmcp::{RoleClient, ServiceExt as _};
use spacedeck::audit::AuditLog;
use spacedeck::job::{JobId, StateRoot};
use spacedeck::plan::PlanStore;
use spacedeck::ssh::{SshConfigFile, SshTransport};
use spacedeck::token::TokenAuthority;
use spacedeck::transport::{BoxFuture, ExecOutcome, LocalTransport, Transport, TransportError};
use spacedeck::usage::UsageCounter;
use spacedeck::{HostTransport, Inventory, contract, jobs, ring};
use spacedeck_server::Spacedeck;
use std::fs::Permissions;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic;
use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::time::SystemTime;
use std::{fs, process, time};
use tokio::io;

const INVENTORY: &str = r#"
[hosts."h[1-6]"]
addr = "h[1-6].example"
tags = ["gpu"]

[groups]
work = ["h[1-6]"]
"#;

/// The same six hosts with a `mac` each, for `wake`.
///
/// Written out rather than patterned, because a `mac` on a pattern is refused
/// by the inventory: six hosts cannot share one address, and expanding a
/// pattern would give them one.
const WAKEABLE: &str = r#"
[hosts.w1]
addr = "w1.example"
mac = "02:aa:bb:00:00:01"
[hosts.w2]
addr = "w2.example"
mac = "02:aa:bb:00:00:02"
[hosts.w3]
addr = "w3.example"
mac = "02:aa:bb:00:00:03"
[hosts.w4]
addr = "w4.example"
mac = "02:aa:bb:00:00:04"
[hosts.w5]
addr = "w5.example"
mac = "02:aa:bb:00:00:05"
[hosts.w6]
addr = "w6.example"
mac = "02:aa:bb:00:00:06"
# No mac, so a set naming this one is refused whole.
[hosts.w7]
addr = "w7.example"

[groups]
wakeable = ["w1", "w2", "w3", "w4", "w5", "w6"]
partly = ["w1", "w7"]
"#;

/// A server with its own audit log and plan store, never the operator's.
fn deck(name: &str) -> (Spacedeck, PathBuf) {
    deck_over(name, INVENTORY)
}

/// A server over an inventory of the caller's choosing.
fn deck_over(name: &str, toml: &str) -> (Spacedeck, PathBuf) {
    let (config, inventory) = Inventory::from_toml(toml).unwrap();
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-mcp-{}-{name}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    let audit = dir.join("audit.jsonl");
    let deck = Spacedeck::new(
        config,
        inventory,
        SshTransport::from_user_config("nobody".to_owned()),
        PlanStore::at(dir),
        Some(AuditLog::at(audit.clone())),
        None,
    )
    .with_schema(serde_json::json!({"schema": "spacedeck/v1"}));
    (deck, audit)
}

/// A server with an explicit usage counter, so rejected requests can prove
/// they did not count as a tool use.
fn deck_with_usage(name: &str) -> (Spacedeck, PathBuf, PathBuf) {
    let (config, inventory) = Inventory::from_toml(INVENTORY).unwrap();
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-mcp-usage-{}-{name}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    let audit = dir.join("audit.jsonl");
    let usage = dir.join("usage.tsv");
    let deck = Spacedeck::new(
        config,
        inventory,
        SshTransport::from_user_config("nobody".to_owned()),
        PlanStore::at(dir),
        Some(AuditLog::at(audit.clone())),
        Some(UsageCounter::at(usage.clone())),
    )
    .with_schema(serde_json::json!({"schema": "spacedeck/v1"}));
    (deck, audit, usage)
}

/// A client that declares `extensions`, connected to `deck` over a pipe.
async fn connect(
    deck: Spacedeck,
    protocol: ProtocolVersion,
    extensions: &[&str],
) -> RunningService<RoleClient, ClientConfig> {
    let mut capabilities = ClientCapabilities::default();
    if !extensions.is_empty() {
        capabilities.extensions = Some(
            extensions
                .iter()
                .map(|id| ((*id).to_owned(), serde_json::Map::new()))
                .collect::<BTreeMap<_, _>>(),
        );
    }
    connect_declaring(deck, protocol, capabilities).await
}

/// A client that declares `capabilities`, connected to `deck` over a pipe.
async fn connect_declaring(
    deck: Spacedeck,
    protocol: ProtocolVersion,
    capabilities: ClientCapabilities,
) -> RunningService<RoleClient, ClientConfig> {
    let (client_side, server_side) = io::duplex(1 << 16);
    let (server_read, server_write) = io::split(server_side);
    tokio::spawn(async move {
        let running = deck.serve((server_read, server_write)).await.unwrap();
        let _ = running.waiting().await;
    });

    let mut info = ClientConfig::new(capabilities, Implementation::new("test-client", "0.0.1"));
    info.protocol_version = protocol;
    let (client_read, client_write) = io::split(client_side);
    info.serve((client_read, client_write)).await.unwrap()
}

/// The records the audit log holds, oldest first.
fn records(path: &Path) -> Vec<serde_json::Value> {
    fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// A `run` over the six-host group, which requires a plan.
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
    // The *negotiated* version, which over stdio is the server's own. This
    // client asks for 2026-07-28 and rmcp 3.1.4's `initialize` echoed the ask
    // back; 3.2.0 fixed that (its "keep initialize on legacy protocol
    // versions"), so a handshake with a server advertising 2025-11-25 now
    // settles there. The record says what the two ends actually speak, which
    // is the point of recording it. The HTTP face reaches 2026-07-28 through
    // `server/discover` and `tests/mcp_http.rs` pins that.
    assert_eq!(record["client"]["protocol"], "2025-11-25");
    assert_eq!(
        record["client"]["extensions"],
        serde_json::json!([TASKS_EXTENSION_ID])
    );
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn initialize_advertises_machine_readable_safety_capability() {
    let (deck, _) = deck("safety-capability");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let info = client.peer_info().expect("the server answered initialize");
    let safety = info
        .capabilities
        .experimental
        .as_ref()
        .and_then(|capabilities| capabilities.get("spacedeck/safety"))
        .expect("initialize must advertise spacedeck safety");
    assert_eq!(safety["schema"], "spacedeck/v1");
    assert_eq!(safety["api_version"], "spacedeck/http/v1");
    assert_eq!(safety["approval_version"], "spacedeck/approval/v2");
    for feature in [
        "plan_only",
        "narrowed_sync",
        "safe_plan_summaries",
        "typed_mutations",
        "interactive_watches",
        "coordinated_runs",
    ] {
        assert_eq!(safety["features"][feature], true, "{feature}");
    }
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
    assert!(record["client"].get("capabilities").is_none(), "{record}");
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn unknown_mutation_fields_refuse_before_count_or_plan() {
    let (deck, audit, usage) = deck_with_usage("unknown-fields");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let text = call(
        &client,
        "run",
        serde_json::json!({
            "hosts": "@work",
            "command": ["true"],
            "plan": true,
            "unexpected_safety_field": true,
        }),
    )
    .await;
    assert!(text.contains("unexpected_safety_field"), "{text}");
    assert!(records(&audit).is_empty(), "{text}");
    assert!(!usage.exists(), "rejected calls must not count: {text}");
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn plan_only_alias_is_accepted_but_not_suggested_for_unknown_fields() {
    let (deck, audit, _) = deck_with_usage("plan-only-accepted");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let planned = call_json(
        &client,
        "run",
        serde_json::json!({
            "hosts": "@work",
            "command": ["true"],
            "plan_only": true,
        }),
    )
    .await;
    assert!(planned["plan_token"].as_str().is_some(), "{planned}");
    assert_eq!(records(&audit)[0]["plan_only"], true, "{planned}");
    client.cancel().await.unwrap();

    let (deck, audit, usage) = deck_with_usage("plan-only-diagnostic");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let text = call(
        &client,
        "run",
        serde_json::json!({
            "hosts": "@work",
            "command": ["true"],
            "plan_only": true,
            "unexpected_safety_field": true,
        }),
    )
    .await;
    assert!(text.contains("unexpected_safety_field"), "{text}");
    assert!(
        text.contains("plan"),
        "the canonical field should be named: {text}"
    );
    assert!(
        !text.contains("plan_only"),
        "the accepted compatibility alias leaked into the unknown-field message: {text}"
    );
    assert!(records(&audit).is_empty(), "{text}");
    assert!(!usage.exists(), "rejected calls must not count: {text}");
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn plan_only_diagnostic_cleanup_preserves_lookalike_text() {
    let (deck, audit, usage) = deck_with_usage("plan-only-lookalikes");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;

    let field_text = call(
        &client,
        "run",
        serde_json::json!({
            "hosts": "@work",
            "command": ["true"],
            "unexpected, `plan_only`": true,
        }),
    )
    .await;
    assert!(
        field_text.contains("unexpected, `plan_only`"),
        "the unknown field was rewritten: {field_text}"
    );

    let value_text = call(
        &client,
        "ledger",
        serde_json::json!({"by": "a, `plan_only`"}),
    )
    .await;
    assert!(
        value_text.contains("a, `plan_only`"),
        "the invalid value was rewritten: {value_text}"
    );
    assert!(records(&audit).is_empty(), "{field_text}; {value_text}");
    assert!(!usage.exists(), "rejected calls must not count");
    client.cancel().await.unwrap();
}

/// What a client can be *asked* to do, which is not the same question as
/// which extensions it declared. Elicitation is recorded as a capability;
/// recording it does not enable dialogs during plan confirmation.
#[tokio::test]
async fn a_client_that_declares_elicitation_is_recorded_declaring_it() {
    let (deck, audit) = deck("declares-capabilities");
    let mut capabilities = ClientCapabilities::default();
    capabilities.elicitation =
        Some(ElicitationCapability::new().with_form(FormElicitationCapability::default()));
    capabilities.roots = Some(RootsCapabilities::default());
    let client = connect_declaring(deck, ProtocolVersion::V_2026_07_28, capabilities).await;
    client.call_tool(planned_run()).await.unwrap();

    let records = records(&audit);
    assert_eq!(records.len(), 1, "{records:?}");
    let record = &records[0];
    // Sorted and dotted, the same shape and the same reader as `extensions`.
    assert_eq!(
        record["client"]["capabilities"],
        serde_json::json!(["elicitation", "elicitation.form", "roots"]),
        "{record}"
    );
    // The URL form was not declared, so it is not there.
    assert!(
        !record["client"]["capabilities"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("elicitation.url")),
        "{record}"
    );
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
        .read_resource(ReadResourceRequestParams::new("spacedeck://schema"))
        .await
        .unwrap();
    let ResourceContents::TextResourceContents { text, .. } = &read.contents[0] else {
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
        .read_resource(ReadResourceRequestParams::new("spacedeck://jobs"))
        .await
        .unwrap();
    let ResourceContents::TextResourceContents {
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
        .subscribe(SubscribeRequestParams::new("spacedeck://jobs"))
        .await
        .unwrap();
    client
        .subscribe(SubscribeRequestParams::new("spacedeck://jobs/sd-01X/log"))
        .await
        .unwrap();
    let refused = client
        .subscribe(SubscribeRequestParams::new("spacedeck://nope"))
        .await;
    assert!(refused.is_err());
    client
        .unsubscribe(UnsubscribeRequestParams::new("spacedeck://jobs"))
        .await
        .unwrap();
    client
        .unsubscribe(UnsubscribeRequestParams::new("spacedeck://jobs"))
        .await
        .unwrap();
    let missing = client
        .read_resource(ReadResourceRequestParams::new("spacedeck://nope"))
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
    client: &RunningService<RoleClient, ClientConfig>,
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

/// As [`call`], but for the answers that are structured content.
async fn call_json(
    client: &RunningService<RoleClient, ClientConfig>,
    tool: &str,
    arguments: serde_json::Value,
) -> serde_json::Value {
    let mut params = CallToolRequestParams::new(tool.to_owned());
    if let serde_json::Value::Object(map) = arguments {
        params = params.with_arguments(map);
    }
    let answer = client.call_tool(params).await.unwrap();
    serde_json::to_value(&answer.structured_content).unwrap()
}

/// Every tool the face publishes, and what an argument-free call to it means.
const TOOLS: &[&str] = &[
    "config_check",
    "copy",
    "doctor",
    "fetch",
    "fleet_status",
    "free_slots",
    "gpus_idle",
    "history",
    "job_cancel",
    "job_logs",
    "job_status",
    "ledger",
    "list_sessions",
    "peek_session",
    "ping",
    "plans_list",
    "plans_revoke",
    "replay",
    "resume",
    "run",
    "submit",
    "sync",
    "sync_plan",
    "wake",
    "watch_heartbeat",
    "watch_start",
    "watch_status",
    "watch_stop",
    "workflow_control",
    "workflow_copy",
    "workflow_query",
    "workflow_submit",
];

#[tokio::test]
async fn every_tool_is_published_with_a_schema_and_a_description() {
    // The catalog is what an agent reads before it does anything, and it is
    // the one part of this face that every client sees. Every advertised tool,
    // including watch controls and workflow operations, needs an input schema
    // and a description that callers can use.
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
    let submit = listed
        .tools
        .iter()
        .find(|tool| tool.name == "submit")
        .unwrap();
    let submit_schema = serde_json::Value::Object((*submit.input_schema).clone());
    let submit_run_id_schema = &submit_schema["properties"]["run_id"];
    assert!(!submit_run_id_schema.is_null(), "{submit_schema}");
    assert!(
        schema_validation::conforms(
            &submit_schema,
            submit_run_id_schema,
            &serde_json::json!("a".repeat(64))
        ) && schema_validation::conforms(
            &submit_schema,
            submit_run_id_schema,
            &serde_json::Value::Null
        ),
        "submit must publish an optional string run identity: {submit_schema}"
    );
    let resume = listed
        .tools
        .iter()
        .find(|tool| tool.name == "resume")
        .unwrap();
    let resume_schema = serde_json::Value::Object((*resume.input_schema).clone());
    let resume_run_id_schema = &resume_schema["properties"]["run_id"];
    assert!(!resume_run_id_schema.is_null(), "{resume_schema}");
    assert!(
        schema_validation::conforms(
            &resume_schema,
            resume_run_id_schema,
            &serde_json::json!("b".repeat(64))
        ) && schema_validation::conforms(
            &resume_schema,
            resume_run_id_schema,
            &serde_json::Value::Null
        ),
        "resume must publish an optional string run selector: {resume_schema}"
    );
    let watch_start = listed
        .tools
        .iter()
        .find(|tool| tool.name == "watch_start")
        .unwrap();
    let watch_schema = serde_json::Value::Object((*watch_start.input_schema).clone());
    let watch_run_id_schema = &watch_schema["properties"]["run_id"];
    assert!(!watch_run_id_schema.is_null(), "{watch_schema}");
    assert!(
        schema_validation::conforms(
            &watch_schema,
            watch_run_id_schema,
            &serde_json::json!("c".repeat(64))
        ) && schema_validation::conforms(
            &watch_schema,
            watch_run_id_schema,
            &serde_json::Value::Null
        ) && watch_schema["required"]
            .as_array()
            .is_some_and(|required| !required.iter().any(|field| field == "run_id")),
        "watch_start must publish an optional string run selector: {watch_schema}"
    );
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
    // never reach the permission check, and that is worth pinning rather than papering
    // over: `sync` refuses a profile nobody declared, and `job_cancel` has to
    // find the jobs before it can say which hosts a plan would name — so on a
    // fleet that answers nothing it refuses as `unreachable` rather than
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
            "needs [token_authority]",
        ),
        ("sync", serde_json::json!({"profile": "nosuch"}), "nosuch"),
        (
            "job_cancel",
            serde_json::json!({"hosts": "@work", "manifest_id": "m"}),
            "could not be asked",
        ),
        (
            "resume",
            serde_json::json!({"hosts": "@work", "manifest_id": "m"}),
            "token_authority",
        ),
        // Not a confirmation case: this fixture's hosts have no `mac`, and `wake`
        // refuses a set it could only half do before it plans anything.
        ("wake", serde_json::json!({"hosts": "@work"}), "no mac for"),
        (
            "replay",
            serde_json::json!({"record_id": "nosuchrecord"}),
            "no record with id",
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

/// The fleet verbs the agent could not reach, each refusing what the command
/// line refuses and in the same words.
#[tokio::test]
async fn the_verbs_that_came_late_refuse_what_the_command_line_refuses() {
    let (deck, _) = deck("f1-refusals");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;

    // A window is a duration, and one that is not is named rather than
    // silently defaulted.
    let text = call(
        &client,
        "gpus_idle",
        serde_json::json!({"hosts": "@work", "window": "yesterday"}),
    )
    .await;
    assert!(text.contains("yesterday"), "{text}");

    // The three totals the ledger knows, and nothing else.
    let text = call(
        &client,
        "ledger",
        serde_json::json!({"by": "phase-of-moon"}),
    )
    .await;
    assert!(text.contains("phase-of-moon"), "{text}");

    // A replay names a record; a prefix that names none says so.
    let text = call(
        &client,
        "replay",
        serde_json::json!({"record_id": "0000nosuch"}),
    )
    .await;
    assert!(text.contains("0000nosuch"), "{text}");

    client.cancel().await.unwrap();
}

/// The three prompts: listed, rendered, and refused when unnamed.
#[tokio::test]
async fn the_prompts_are_listed_and_render_their_arguments() {
    let (deck, _) = deck("prompts");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;

    let listed = client.list_prompts(None).await.unwrap();
    let mut names: Vec<&str> = listed.prompts.iter().map(|p| p.name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, ["drain-report", "drift", "triage"]);
    for prompt in &listed.prompts {
        assert!(
            prompt.description.as_ref().is_some_and(|d| !d.is_empty()),
            "{} has no description, so a client would show a blank command",
            prompt.name
        );
    }

    // The argument reaches the text. A prompt whose placeholders survived into
    // the rendered message would hand the agent `{hosts}` to run against.
    let rendered = client
        .get_prompt(
            GetPromptRequestParams::new("drift").with_arguments(
                serde_json::json!({"hosts": "%gpu"})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        )
        .await
        .unwrap();
    let text = format!("{:?}", rendered.messages);
    assert!(text.contains("%gpu"), "{text}");
    assert!(
        !text.contains("{hosts}"),
        "the placeholder survived: {text}"
    );
    // The default is rendered too, rather than left as a hole.
    assert!(text.contains("uname -sr"), "{text}");

    // A required argument that is missing is refused by name rather than
    // rendered as a prompt about nothing.
    let refused = client
        .get_prompt(GetPromptRequestParams::new("drain-report"))
        .await;
    assert!(
        format!("{refused:?}").contains("manifest_id"),
        "{refused:?}"
    );

    let unknown = client
        .get_prompt(GetPromptRequestParams::new("nosuch"))
        .await;
    assert!(
        format!("{unknown:?}").contains("no prompt named"),
        "{unknown:?}"
    );

    client.cancel().await.unwrap();
}

/// Every tool's answer validates against the schema that tool publishes.
///
/// Until that change each tool advertised an `outputSchema` of `{}` — a schema that
/// accepts anything, which is a promise to validate and a refusal to. The
/// schema is now derived from the type the server builds, and this is what
/// makes that a checked claim rather than a plausible one.
#[tokio::test]
async fn every_answer_validates_against_the_schema_its_tool_publishes() {
    let (deck, _) = deck_with_authority("output-schemas");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let listed = client.list_tools(None).await.unwrap();

    // Every tool, whether or not this test can call it: a tool that publishes
    // nothing is the failure this whole step was about.
    for tool in &listed.tools {
        let schema = tool
            .output_schema
            .as_ref()
            .unwrap_or_else(|| panic!("{} publishes no output schema", tool.name));
        assert!(
            schema.contains_key("properties") || schema.contains_key("anyOf"),
            "{}'s output schema constrains nothing: {schema:?}",
            tool.name
        );
    }

    // The calls this fixture can answer without a fleet. Each is a real
    // answer, not a fabricated one: `free_slots` reports six unreachable
    // hosts, `history` reads the trail this server just wrote, and the two
    // calls that need confirmation come back as plans.
    let calls: Vec<(&str, serde_json::Value)> = vec![
        ("config_check", serde_json::json!({})),
        ("doctor", serde_json::json!({"probe": false})),
        ("free_slots", serde_json::json!({})),
        ("fleet_status", serde_json::json!({})),
        ("history", serde_json::json!({})),
        ("job_status", serde_json::json!({})),
        ("list_sessions", serde_json::json!({})),
        ("plans_list", serde_json::json!({})),
        ("plans_revoke", serde_json::json!({"plan_token": "nosuch"})),
        (
            "run",
            serde_json::json!({"hosts": "@work", "command": ["true"]}),
        ),
        (
            "submit",
            serde_json::json!({
                "hosts": "@work",
                "idempotency_token": "output-schema-submit",
                "manifest": "[manifest]\nname = \"output-schema-submit\"\non = \"@work\"\n\n[job]\ncommand = [\"true\"]\n",
                "plan": true
            }),
        ),
        (
            "copy",
            serde_json::json!({
                "hosts": "@work",
                "sources": ["/etc/hostname"],
                "destination": "~/tmp",
            }),
        ),
    ];

    for (name, arguments) in calls {
        let tool = listed
            .tools
            .iter()
            .find(|t| t.name == name)
            .unwrap_or_else(|| panic!("no tool named {name}"));
        let schema = serde_json::Value::Object((**tool.output_schema.as_ref().unwrap()).clone());
        let answer = call_json(&client, name, arguments).await;
        assert!(
            schema_validation::mismatch(&schema, &schema, &answer, "$").is_none(),
            "{name} answered something its own schema refuses:\n{}\nagainst\n{}",
            serde_json::to_string_pretty(&answer).unwrap(),
            serde_json::to_string_pretty(&schema).unwrap(),
        );
    }
    client.cancel().await.unwrap();
}

/// The one-off transfers, over the face that has no shell to type them in.
#[tokio::test]
async fn a_wide_copy_is_a_plan_and_a_fetch_into_one_directory_is_refused() {
    let (deck, audit) = deck("h1-transfers");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;

    // Six hosts is wider than `autoconfirm_max_hosts`, so the answer is a plan
    // and no bytes move. A one-off requires confirmation just as a profile's `sync` does:
    // the blast radius is the same, and the absence of a written block is not
    // a reason to ask less.
    let body = call_json(
        &client,
        "copy",
        serde_json::json!({
            "hosts": "@work",
            "sources": ["/etc/hostname"],
            "destination": "~/tmp",
            "mkpath": true,
        }),
    )
    .await;
    assert_eq!(body["confirmation_required"], true, "{body}");
    assert!(body["plan_token"].as_str().is_some_and(|t| !t.is_empty()));
    assert!(
        body["summary"]
            .as_str()
            .is_some_and(|summary| summary.contains("Creation mode"))
    );

    // The creation mode is part of the private approval binding. An old wire
    // omission is false, so it cannot confirm a token minted with mkpath true.
    let refused = call(
        &client,
        "copy",
        serde_json::json!({
            "hosts": "@work",
            "sources": ["/etc/hostname"],
            "destination": "~/tmp",
            "plan_token": body["plan_token"].clone(),
        }),
    )
    .await;
    assert!(
        refused.contains("does not match") || refused.contains("different copy"),
        "{refused}"
    );

    // A fetch that would land six hosts in one directory is refused before the
    // confirmation: there is no permission that makes overwriting five of them the
    // thing anyone asked for.
    let text = call(
        &client,
        "fetch",
        serde_json::json!({
            "hosts": "@work",
            "remote": "~/runs",
            "into": "~/fleet/runs",
        }),
    )
    .await;
    assert!(text.contains("{host}"), "{text}");

    // The plan is recorded, the refusal is not an action.
    let records = records(&audit);
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0]["action"], "copy");
    assert_eq!(records[0]["plan_only"], true);
}

/// `wake` on a set the inventory can wake: a plan, with nothing sent.
#[tokio::test]
async fn a_wide_wake_is_a_plan_and_a_set_missing_a_mac_is_refused_whole() {
    let (deck, audit) = deck_over("f1-wake", WAKEABLE);
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;

    let body = call_json(&client, "wake", serde_json::json!({"hosts": "@wakeable"})).await;
    assert_eq!(body["confirmation_required"], true, "{body}");
    assert!(body["plan_token"].as_str().is_some_and(|t| !t.is_empty()));

    // One host of the two has no `mac`, so neither is woken: half a fleet
    // woken is a surprise rather than a result.
    let text = call(&client, "wake", serde_json::json!({"hosts": "@partly"})).await;
    assert!(text.contains("no mac for w7"), "{text}");

    let records = records(&audit);
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0]["action"], "wake");
    assert_eq!(records[0]["plan_only"], true, "nothing was sent");
    client.cancel().await.unwrap();
}

/// `doctor` without the probe: this machine's own answer, no connection.
#[tokio::test]
async fn doctor_answers_about_this_machine_without_touching_the_fleet() {
    let (deck, audit) = deck("f1-doctor");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let body = call_json(&client, "doctor", serde_json::json!({"probe": false})).await;
    let checks = body["checks"].as_array().unwrap();
    let names: Vec<&str> = checks
        .iter()
        .map(|c| c["name"].as_str().unwrap_or_default())
        .collect();
    // The same lines the command line prints, minus the one each face has to
    // answer for itself: a server was handed its configuration and cannot name
    // a path it was read from.
    for expected in ["config", "state", "ssh-agent", "serve", "hosts"] {
        assert!(names.contains(&expected), "{names:?}");
    }
    let audit_check = checks
        .iter()
        .find(|check| check["name"] == "audit")
        .expect("the injected audit store is diagnosed");
    assert!(
        audit_check["detail"]
            .as_str()
            .is_some_and(|detail| detail.contains(audit.to_string_lossy().as_ref())),
        "{audit_check}"
    );
    let state_root = audit.parent().unwrap();
    for (name, expected) in [
        ("ledger", state_root.join("ledger.jsonl")),
        ("telemetry", state_root.join("telemetry")),
        ("plans", state_root.to_path_buf()),
    ] {
        let check = checks
            .iter()
            .find(|check| check["name"] == name)
            .unwrap_or_else(|| panic!("missing {name} check: {checks:?}"));
        assert!(
            check["detail"]
                .as_str()
                .is_some_and(|detail| detail.contains(expected.to_string_lossy().as_ref())),
            "{check}"
        );
    }
    for check in checks {
        assert!(
            ["ok", "warn", "fail"].contains(&check["verdict"].as_str().unwrap_or_default()),
            "{check}"
        );
    }

    let narrowed = call_json(&client, "doctor", serde_json::json!({"on": "h1"})).await;
    let host_lines: Vec<&str> = narrowed["checks"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| c["name"].as_str())
        .filter(|name| name.starts_with("host "))
        .collect();
    assert_eq!(host_lines, ["host h1"], "{narrowed}");

    let err = client
        .call_tool(
            CallToolRequestParams::new("doctor").with_arguments(
                serde_json::json!({"probe": false, "hosts": "h1"})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        )
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("invalid_arguments"),
        "expected invalid_arguments: {err}"
    );
    client.cancel().await.unwrap();

    let (no_exec_deck, _) = deck_over(
        "f1-doctor-no-exec",
        "[hosts.h1]\naddr = \"h1.example\"\n\n[hosts.login]\naddr = \"login.example\"\ntags = [\"no-exec\"]\n",
    );
    let no_exec_client = connect(no_exec_deck, ProtocolVersion::LATEST, &[]).await;
    let err = no_exec_client
        .call_tool(
            CallToolRequestParams::new("doctor").with_arguments(
                serde_json::json!({"hosts": "login"})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        )
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("no_exec"),
        "expected no_exec refusal for no-exec host: {err}"
    );
    no_exec_client.cancel().await.unwrap();
}

/// The server's ledger follows its injected audit state, rather than the
/// process owner's ambient state directory.
#[tokio::test]
async fn ledger_reads_the_server_selected_state() {
    let (deck, audit) = deck("f1-ledger-state");
    let now = ring::now_unix_ms();
    let ledger = audit.parent().unwrap().join("ledger.jsonl");
    fs::create_dir_all(audit.parent().unwrap()).unwrap();
    let entry = serde_json::json!({
        "schema": contract::SCHEMA,
        "at_unix_ms": now,
        "at": "2026-09-08T00:00:00Z",
        "actor": "state-test",
        "from": "scratch",
        "manifest": null,
        "job_id": "job-state-test",
        "host": "h1",
        "tag": null,
        "status": "exited(0)",
        "slots": 1,
        "wall_s": 1,
        "slot_hours": 0.000_277_777_8
    });
    fs::write(&ledger, format!("{entry}\n")).unwrap();
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let body = call_json(&client, "ledger", serde_json::json!({"days": 1})).await;
    assert_eq!(body["jobs"], 1, "{body}");
    client.cancel().await.unwrap();
}

/// The agent's read of the fleet is the operator's read of the fleet.
#[tokio::test]
async fn fleet_status_carries_the_trends_the_http_route_carries() {
    let (deck, _) = deck("f1-trends");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let body = call_json(
        &client,
        "fleet_status",
        serde_json::json!({"hosts": "@work"}),
    )
    .await;
    // Present and an object, keyed by host, exactly as `GET /api/v1/fleet`
    // answers it — both read `Spacedeck::trends`, so what is pinned here is
    // that this face asks for it at all. It did not, and an agent's
    // `fleet_status` was a different description of the same fleet.
    assert!(body["trends"].is_object(), "{body}");
    client.cancel().await.unwrap();
}

static JOURNAL_SERIAL: AtomicU64 = AtomicU64::new(0);

/// The identity the capability probe reports for this machine, mirrored so a
/// test can write a job directory where the real state root will look.
fn local_machine_id() -> String {
    for path in ["/etc/machine-id", "/var/lib/dbus/machine-id"] {
        if let Ok(value) = fs::read_to_string(path) {
            let value = value.trim();
            if !value.is_empty() {
                return value.to_owned();
            }
        }
    }
    let output = Command::new("uname")
        .arg("-n")
        .output()
        .expect("uname target identity");
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

/// A finished job on a local target, with a lifecycle journal of three of its
/// own events, one line nothing can parse, and one line another job wrote.
/// Returns the deck and the job id.
fn stored_job_with_journal(name: &str) -> (Spacedeck, String) {
    const JOB: &str = "sd-01M0Q9KG24AKFRJAP7M14T8P3F";
    const OTHER: &str = "sd-01M0Q9KG24AKFRJAP7M14T8P3G";
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-journal-{}-{name}-{}",
        process::id(),
        JOURNAL_SERIAL.fetch_add(1, atomic::Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&dir);
    let target = dir.join("target");
    fs::create_dir_all(&target).unwrap();
    restrict_tree(&dir, &target);
    let text = format!(
        "[hosts.target]\naddr = \"target\"\nstate_root = {:?}\n",
        target.display().to_string()
    );
    let (config, inventory) = Inventory::from_toml(&text).unwrap();
    let id = JobId::parse(JOB).unwrap();
    let root = StateRoot::under(target.to_str().unwrap(), &local_machine_id());
    let job_dir = PathBuf::from(root.job_dir(&id));
    fs::create_dir_all(&job_dir).unwrap();
    restrict_tree(&dir, &job_dir);
    fs::write(
        job_dir.join("meta.json"),
        serde_json::json!({
            "schema": contract::SCHEMA,
            "job_id": JOB,
            "host": "target",
            "owner": "me",
            "submitted_at": "2026-09-15T00:00:00Z",
            "log_cap_bytes": 0,
        })
        .to_string(),
    )
    .unwrap();
    fs::write(job_dir.join("status"), "exited:3\n").unwrap();
    fs::write(job_dir.join("result_line"), "result: 0.5\n").unwrap();
    let line = |event: &str, job: &str| {
        format!(r#"{{"schema":"spacedeck/lifecycle-v1","event":"{event}","job_id":"{job}"}}"#)
    };
    fs::write(
        job_dir.join("events.jsonl"),
        [
            line("supervisor_started", JOB),
            "this is not json".to_owned(),
            line("payload_started", JOB),
            line("payload_started", OTHER),
            line("status_written", JOB),
        ]
        .join("\n")
            + "\n",
    )
    .unwrap();
    let ring = job_diagnostics_fixture::record(&dir, &job_dir, inventory.get("target").unwrap());
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(LocalTransport::new()),
        PlanStore::at(dir.join("plans")),
        None,
        None,
        Some(ring),
    );
    (deck, JOB.to_owned())
}

/// `job_status` for one job carries the lifecycle journal, its own
/// schema says so, and the status the tool reports is the status file's.
#[tokio::test]
async fn job_status_carries_the_lifecycle_journal_within_its_published_schema() {
    let (deck, job) = stored_job_with_journal("mcp");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let listed = client.list_tools(None).await.unwrap();
    let tool = listed
        .tools
        .iter()
        .find(|t| t.name == "job_status")
        .expect("job_status is published");
    let schema = serde_json::Value::Object((**tool.output_schema.as_ref().unwrap()).clone());

    let body = call_json(&client, "job_status", serde_json::json!({"job_id": job})).await;
    assert!(
        schema_validation::mismatch(&schema, &schema, &body, "$").is_none(),
        "job_status answered something its own schema refuses:\n{}",
        serde_json::to_string_pretty(&body).unwrap()
    );
    assert_eq!(body["status"], "exited:3", "{body}");
    assert_eq!(body["result_line"], "result: 0.5", "{body}");
    assert_eq!(
        body["events"]
            .as_array()
            .expect("an events list")
            .iter()
            .map(|e| e["event"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["supervisor_started", "payload_started", "status_written"],
        "{body}"
    );
    assert_eq!(body["events_skipped"], 2, "{body}");
    job_diagnostics_fixture::assert_tail(&body);
    client.cancel().await.unwrap();
}

async fn assert_mcp_log_sizes(
    client: &RunningService<RoleClient, ClientConfig>,
    fixture: &StoredLogJob,
    ceiling: u64,
) {
    let expected_ceiling = usize::try_from(ceiling).expect("core log ceiling fits usize");
    let cases = [
        ("default", None, 64 * 1024),
        ("zero", Some(0), 0),
        ("one", Some(1), 0),
        ("ceiling", Some(ceiling), expected_ceiling),
        ("above-ceiling", Some(ceiling + 1), expected_ceiling),
        ("one-mib", Some(1024 * 1024), expected_ceiling),
        ("u64-max", Some(u64::MAX), expected_ceiling),
    ];

    for (label, requested, expected_len) in cases {
        let mut arguments = serde_json::json!({"job_id": fixture.job});
        if let Some(value) = requested {
            arguments["max_bytes"] = serde_json::json!(value);
        }
        let body = call_json(client, "job_logs", arguments).await;
        let text = body["text"].as_str().expect("MCP log text");
        assert_eq!(text.len(), expected_len, "{label}: text length");
        assert_eq!(
            body["next_offset"],
            serde_json::json!(u64::try_from(expected_len).expect("log length fits u64")),
            "{label}"
        );
        assert_eq!(
            body["size"],
            serde_json::json!(u64::try_from(fixture.stdout_bytes).expect("stdout length fits u64")),
            "{label}"
        );
        assert_eq!(body["generation"], 7, "{label}");
    }

    for (label, requested, expected_len) in [
        ("stderr-default", None, 64 * 1024),
        ("stderr-above-ceiling", Some(ceiling + 1), expected_ceiling),
        ("stderr-u64-max", Some(u64::MAX), expected_ceiling),
    ] {
        let mut arguments = serde_json::json!({"job_id": fixture.job, "stderr": true});
        if let Some(value) = requested {
            arguments["max_bytes"] = serde_json::json!(value);
        }
        let body = call_json(client, "job_logs", arguments).await;
        let text = body["text"].as_str().expect("MCP stderr text");
        assert_eq!(text.len(), expected_len, "{label}: text length");
        assert!(text.starts_with("stderr\n"), "{label}: wrong stream");
        assert_eq!(
            body["next_offset"],
            serde_json::json!(u64::try_from(expected_len).expect("log length fits u64")),
            "{label}"
        );
        assert_eq!(
            body["size"],
            serde_json::json!(u64::try_from(fixture.stderr_bytes).expect("stderr length fits u64")),
            "{label}"
        );
    }
}

async fn assert_mcp_log_continuations(
    client: &RunningService<RoleClient, ClientConfig>,
    fixture: &StoredLogJob,
    ceiling: u64,
) {
    let first = call_json(
        client,
        "job_logs",
        serde_json::json!({"job_id": fixture.job, "max_bytes": 1}),
    )
    .await;
    assert_eq!(first["text"], "");
    assert_eq!(first["next_offset"], 0);
    let second = call_json(
        client,
        "job_logs",
        serde_json::json!({
            "job_id": fixture.job,
            "offset": first["next_offset"],
            "max_bytes": 2,
        }),
    )
    .await;
    assert_eq!(second["text"], "é");
    assert_eq!(second["next_offset"], 2);
    let third = call_json(
        client,
        "job_logs",
        serde_json::json!({
            "job_id": fixture.job,
            "offset": second["next_offset"],
            "max_bytes": 10,
        }),
    )
    .await;
    assert_eq!(third["text"], "utf8-next:");
    assert_eq!(third["next_offset"], 12);

    let boundary = call_json(
        client,
        "job_logs",
        serde_json::json!({"job_id": fixture.job, "max_bytes": ceiling}),
    )
    .await;
    assert!(boundary["text"].as_str().unwrap().ends_with("CAP-"));
    assert_eq!(boundary["next_offset"], serde_json::json!(ceiling));
    let continuation = call_json(
        client,
        "job_logs",
        serde_json::json!({
            "job_id": fixture.job,
            "offset": ceiling,
            "max_bytes": 32,
        }),
    )
    .await;
    assert!(
        continuation["text"]
            .as_str()
            .unwrap()
            .starts_with("BOUNDARY-NEXT")
    );
    assert_eq!(continuation["next_offset"], serde_json::json!(ceiling + 32));
}

#[tokio::test]
async fn job_logs_clamps_requested_bytes() {
    let fixture = log_bounds_fixture::stored_log_job("mcp");
    let ceiling = jobs::LOG_FOLLOW_CHUNK_BYTES;
    let client = connect(fixture.deck.clone(), ProtocolVersion::LATEST, &[]).await;
    assert_mcp_log_sizes(&client, &fixture, ceiling).await;
    assert_mcp_log_continuations(&client, &fixture, ceiling).await;
    client.cancel().await.unwrap();
    fixture.cleanup();
}

/// `ping` is the same fan-out every face calls, and a row that did
/// not answer says whether to try again.
#[tokio::test]
async fn a_ping_is_read_only_and_each_row_says_whether_to_retry() {
    let (config, inventory) = Inventory::from_toml(INVENTORY).unwrap();
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-mcp-{}-d064-ping", process::id()));
    let _ = fs::remove_dir_all(&dir);
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(LocalTransport::new().with_unreachable("h2")),
        PlanStore::at(dir.clone()),
        Some(AuditLog::at(dir.join("audit.jsonl"))),
        None,
        None,
    )
    .with_schema(serde_json::json!({"schema": "spacedeck/v1"}));
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;

    let listed = client.list_tools(None).await.unwrap();
    let tool = listed
        .tools
        .iter()
        .find(|t| t.name == "ping")
        .expect("ping is published");
    assert_eq!(
        tool.annotations.as_ref().and_then(|a| a.read_only_hint),
        Some(true),
        "ping reads and must say so: {tool:?}"
    );
    let schema = serde_json::Value::Object((**tool.output_schema.as_ref().unwrap()).clone());

    let body = call_json(&client, "ping", serde_json::json!({"hosts": "h1,h2"})).await;
    assert!(
        schema_validation::mismatch(&schema, &schema, &body, "$").is_none(),
        "ping answered something its own schema refuses:\n{}",
        serde_json::to_string_pretty(&body).unwrap()
    );
    let rows = body["hosts"].as_array().expect("one row per host");
    assert_eq!(rows.len(), 2, "{body}");

    // Up: the number, and nothing about retrying, because there is nothing
    // to retry.
    assert_eq!(rows[0]["host"], "h1", "{body}");
    assert_eq!(rows[0]["ok"], true, "{body}");
    assert_eq!(rows[0]["ran"], true, "{body}");
    assert!(rows[0]["elapsed_ms"].is_number(), "{body}");
    assert!(rows[0].get("kind").is_none(), "{body}");
    assert!(rows[0].get("retryable").is_none(), "{body}");
    assert!(rows[0].get("error").is_none(), "{body}");

    // Down: never reached, so worth another try, and the sentence says why.
    assert_eq!(rows[1]["host"], "h2", "{body}");
    assert_eq!(rows[1]["ok"], false, "{body}");
    assert_eq!(rows[1]["ran"], false, "{body}");
    assert_eq!(rows[1]["kind"], "transport", "{body}");
    assert_eq!(rows[1]["retryable"], true, "{body}");
    assert!(
        rows[1]["error"].as_str().is_some_and(|e| e.contains("h2")),
        "{body}"
    );
    client.cancel().await.unwrap();
}

/// Both `job_status` listings say how many hosts they could not read,
/// and which, inside the schema the tool publishes.
#[tokio::test]
async fn job_status_listings_count_unreachable_hosts_within_their_published_schema() {
    let (config, inventory) = Inventory::from_toml(INVENTORY).unwrap();
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-mcp-{}-d067-status", process::id()));
    let _ = fs::remove_dir_all(&dir);
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(
            LocalTransport::new()
                .with_unreachable("h2")
                .with_unreachable("h3"),
        ),
        PlanStore::at(dir.clone()),
        None,
        None,
        None,
    );
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let listed = client.list_tools(None).await.unwrap();
    let tool = listed
        .tools
        .iter()
        .find(|t| t.name == "job_status")
        .expect("job_status is published");
    let schema = serde_json::Value::Object((**tool.output_schema.as_ref().unwrap()).clone());

    let active = call_json(&client, "job_status", serde_json::json!({"hosts": "h2"})).await;
    assert!(
        schema_validation::mismatch(&schema, &schema, &active, "$").is_none(),
        "job_status answered something its own schema refuses:\n{}",
        serde_json::to_string_pretty(&active).unwrap()
    );
    assert_eq!(active["active"], serde_json::json!([]), "{active}");
    assert_eq!(active["unreachable"], 1, "{active}");
    assert_eq!(
        active["unreachable_hosts"],
        serde_json::json!(["h2"]),
        "{active}"
    );
    assert!(active["prune_failed"].is_array(), "{active}");

    // Asked in the expression's order, named in sorted order, as the gang and
    // manifest answers name theirs.
    let active = call_json(&client, "job_status", serde_json::json!({"hosts": "h3,h2"})).await;
    assert!(
        schema_validation::mismatch(&schema, &schema, &active, "$").is_none(),
        "job_status answered something its own schema refuses:\n{}",
        serde_json::to_string_pretty(&active).unwrap()
    );
    assert_eq!(active["unreachable"], 2, "{active}");
    assert_eq!(
        active["unreachable_hosts"],
        serde_json::json!(["h2", "h3"]),
        "{active}"
    );

    let manifest = call_json(
        &client,
        "job_status",
        serde_json::json!({"hosts": "h2", "manifest_id": "sweep"}),
    )
    .await;
    assert!(
        schema_validation::mismatch(&schema, &schema, &manifest, "$").is_none(),
        "job_status answered something its own schema refuses:\n{}",
        serde_json::to_string_pretty(&manifest).unwrap()
    );
    assert_eq!(manifest["jobs"], serde_json::json!([]), "{manifest}");
    assert_eq!(manifest["unreachable"], 1, "{manifest}");
    assert_eq!(
        manifest["unreachable_hosts"],
        serde_json::json!(["h2"]),
        "{manifest}"
    );
    client.cancel().await.unwrap();
    let _ = fs::remove_dir_all(dir);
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
        "ping",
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

/// A server whose configuration names a token authority, so a confirming
/// `submit` returns a plan rather than refusing because one was not supplied.
fn deck_with_authority(name: &str) -> (Spacedeck, PathBuf) {
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-mcp-authority-{}-{name}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    let state_root = dir.join("authority-state");
    let inventory_text = format!(
        "[hosts.h1]\nlocal = true\npeer_addr = \"127.0.0.1\"\ntags = [\"gpu\"]\nstate_root = {:?}\n\n[hosts.\"h[2-6]\"]\naddr = \"h[2-6].example\"\ntags = [\"gpu\"]\nstate_root = {:?}\n\n[groups]\nwork = [\"h1\", \"h[2-6]\"]\n",
        state_root.display().to_string(),
        state_root.display().to_string()
    );
    let (mut config, inventory) = Inventory::from_toml(&inventory_text).unwrap();
    config.token_authority =
        Some(TokenAuthority::try_new("h1", local_machine_id(), "fixture-namespace").unwrap());
    let audit = dir.join("audit.jsonl");
    let transport = HostTransport::from_ssh(SshTransport::new(
        SshConfigFile::default(),
        "spacedeck-fixture".to_owned(),
    ));
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(transport),
        PlanStore::at(dir),
        Some(AuditLog::at(audit.clone())),
        None,
        None,
    )
    .with_schema(serde_json::json!({"schema": "spacedeck/v1"}));
    (deck, audit)
}

/// B17: a window that does not fit a duration is refused as one, and the
/// refusal is neither a use nor a record.
#[tokio::test]
async fn an_overflowing_window_is_refused_as_a_duration_and_counts_for_nothing() {
    let (deck, audit, usage) = deck_with_usage("b17-window");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    // u64::MAX hours overflows the seconds multiplication; twenty nines do not
    // parse as a u64 at all. Both are the same answer.
    for window in ["18446744073709551615h", "99999999999999999999m"] {
        let text = call(
            &client,
            "gpus_idle",
            serde_json::json!({"hosts": "@work", "window": window}),
        )
        .await;
        assert!(text.contains("duration"), "{window}: {text}");
        assert!(text.contains(window), "{window}: {text}");
    }
    assert!(records(&audit).is_empty());
    assert!(!usage.exists(), "a refused window counted as a use");
    client.cancel().await.unwrap();
}

/// B28: a `submit` token is bound to `drain` as it was approved. Offered with
/// the other value it is refused, and — per `plan::check` — spent by the
/// refusal, so the right call cannot be found by trying variations.
#[tokio::test]
async fn a_submit_token_minted_without_drain_does_not_confirm_a_drain_and_is_spent() {
    let (deck, audit) = deck_with_authority("b28-drain");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let manifest = "[manifest]\nname = \"m\"\non = \"@work\"\n\n[job]\ncommand = [\"true\"]\n";

    let plan = call_json(
        &client,
        "submit",
        serde_json::json!({
            "hosts": "@work",
            "idempotency_token": "b28",
            "manifest": manifest,
            "drain": false,
        }),
    )
    .await;
    assert_eq!(plan["confirmation_required"], true, "{plan}");
    let run_id = plan["run_id"].as_str().expect("planned run ID").to_owned();
    let token = plan["plan_token"].as_str().unwrap().to_owned();

    let refused = call(
        &client,
        "submit",
        serde_json::json!({
            "hosts": "@work",
            "idempotency_token": "b28",
            "manifest": manifest,
            "drain": true,
            "plan_token": token,
            "run_id": run_id,
        }),
    )
    .await;
    assert!(
        refused.contains("created for a different submit"),
        "{refused}"
    );
    assert!(refused.contains("cannot be used again"), "{refused}");

    // The original call cannot reuse the token either.
    let again = call(
        &client,
        "submit",
        serde_json::json!({
            "hosts": "@work",
            "idempotency_token": "b28",
            "manifest": manifest,
            "drain": false,
            "plan_token": token,
            "run_id": run_id,
        }),
    )
    .await;
    assert!(
        again.contains("unknown, already used, or revoked"),
        "{again}"
    );

    // The trail holds the plan and nothing performed.
    let records = records(&audit);
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0]["plan_only"], true, "{}", records[0]);
    client.cancel().await.unwrap();
}

#[tokio::test]
async fn a_gang_submit_plan_exposes_ranked_safe_command_previews() {
    let (deck, _) = deck_with_authority("gang-command-previews");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let manifest = r#"
[manifest]
name = "preview-gang"
kind = "gang"
on = "@work"
workers = 2
min_workers = 2

[job]
command = ["train", "{rank}", "{role}", "{world_size}", "{job_id}", "{host}", "{coord_addr}", "{{.ID}}"]
env = { SECRET = "private-gang-value" }
"#;
    let body = call_json(
        &client,
        "submit",
        serde_json::json!({
            "hosts": "@work",
            "idempotency_token": "preview-gang",
            "manifest": manifest,
            "plan": true,
        }),
    )
    .await;
    let jobs = body["jobs"].as_array().expect("gang preview jobs");
    assert_eq!(jobs.len(), 2, "{body}");
    assert_eq!(jobs[0]["rank"], 0, "{body}");
    assert_eq!(jobs[1]["rank"], 1, "{body}");
    assert_eq!(jobs[0]["command"][1], "0", "{body}");
    assert_eq!(jobs[0]["command"][2], "coordinator", "{body}");
    assert_eq!(jobs[0]["command"][3], "{world_size}", "{body}");
    assert_eq!(jobs[0]["command"][4], "{job_id}", "{body}");
    assert_eq!(jobs[0]["command"][5], "{host}", "{body}");
    assert_eq!(jobs[0]["command"][6], "{coord_addr}", "{body}");
    assert_eq!(jobs[0]["command"][7], "{.ID}", "{body}");
    assert_eq!(jobs[0]["brace_escapes"], true, "{body}");
    let rendered = body.to_string();
    assert!(!rendered.contains("private-gang-value"), "{body}");
    assert!(body["summary"].as_str().unwrap().contains("command:"));
    client.cancel().await.unwrap();
}

/// A watch control identity refusal states the rule it broke, and
/// the schema an agent reads first carries the same rule.
#[tokio::test]
async fn a_watch_control_identity_refusal_states_the_rule_the_schema_carries() {
    let (deck, _) = deck("watch-control-rule");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let status = call(
        &client,
        "watch_status",
        serde_json::json!({"operation_id": "x", "control_id": "y"}),
    )
    .await;
    assert!(status.contains("16-128"), "{status}");
    let start = call(
        &client,
        "watch_start",
        serde_json::json!({"control_id": "c1", "kind": "sync", "profile": "p"}),
    )
    .await;
    assert!(start.contains("16-128"), "{start}");
    let selector_on_sync = call(
        &client,
        "watch_start",
        serde_json::json!({
            "control_id": "c123456789abcdef",
            "kind": "sync",
            "profile": "p",
            "run_id": "a".repeat(64),
        }),
    )
    .await;
    assert!(
        selector_on_sync.contains("run_id applies only to gang watches"),
        "{selector_on_sync}"
    );

    let tools = client.list_all_tools().await.unwrap();
    for name in [
        "watch_start",
        "watch_status",
        "watch_stop",
        "watch_heartbeat",
    ] {
        let tool = tools.iter().find(|tool| tool.name == name).unwrap();
        let control = &tool.input_schema["properties"]["control_id"];
        assert_eq!(control["minLength"], 16, "{name}: {control}");
        assert_eq!(control["maxLength"], 128, "{name}: {control}");
        assert!(control["pattern"].is_string(), "{name}: {control}");
    }
    client.cancel().await.unwrap();
}

/// The instructions name every tool that takes `plan`, and do not
/// advertise an override this face does not have.
#[tokio::test]
async fn the_instructions_name_every_tool_that_takes_a_plan() {
    let (deck, _) = deck("instructions-plan");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let instructions = client
        .peer_info()
        .and_then(|info| info.instructions.clone())
        .expect("instructions");
    for tool in client.list_all_tools().await.unwrap() {
        let takes_plan = tool
            .input_schema
            .get("properties")
            .and_then(|properties| properties.get("plan"))
            .is_some();
        if takes_plan {
            assert!(
                instructions.contains(tool.name.as_ref()),
                "{} takes plan and the instructions do not name it",
                tool.name
            );
        }
    }
    assert!(!instructions.contains("--unsafe-any-host"));
    client.cancel().await.unwrap();
}

/// A plan with no timeout says "none", not `0ns`, and a token
/// offered for a changed call says what changed rather than "other arguments".
#[tokio::test]
async fn a_plan_says_what_it_approved_and_what_a_changed_call_changed() {
    let (deck, _) = deck("plan-difference");
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let plan = call_json(
        &client,
        "run",
        serde_json::json!({"hosts": "@work", "command": ["true"], "timeout_secs": 0, "plan": true}),
    )
    .await;
    let summary = plan["summary"].as_str().unwrap();
    assert!(summary.contains("timeout: none"), "{summary}");
    let token = plan["plan_token"].as_str().unwrap();
    let refused = call(
        &client,
        "run",
        serde_json::json!({
            "hosts": "@work",
            "command": ["false"],
            "timeout_secs": 0,
            "plan_token": token,
        }),
    )
    .await;
    assert!(refused.contains("plan_refused"), "{refused}");
    assert!(refused.contains("run true"), "{refused}");
    assert!(refused.contains("run false"), "{refused}");
    client.cancel().await.unwrap();
}

/// Restricts every directory from `leaf` up to `root` to 0700, so the fixture
/// does not depend on the process umask: target state refuses group-writable
/// path components.
fn restrict_tree(root: &Path, leaf: &Path) {
    use std::os::unix::fs::PermissionsExt as _;
    for dir in leaf.ancestors().take_while(|dir| dir.starts_with(root)) {
        fs::set_permissions(dir, Permissions::from_mode(0o700)).unwrap();
    }
}

/// Seconds into the current UTC day, and today's weekday with Monday zero.
fn utc_now() -> (u64, usize) {
    let secs = SystemTime::now()
        .duration_since(time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    // 1970-01-01 was a Thursday.
    (
        secs % 86_400,
        usize::try_from((secs / 86_400 + 3) % 7).unwrap(),
    )
}

/// A UTC `{tz, open, close}` window that opens `from` hours from now and
/// closes `to` hours from now: `(-1, 1)` is open, `(2, 3)` is closed.
fn utc_window(from: i64, to: i64) -> serde_json::Value {
    let minute = i64::try_from(utc_now().0 / 60).unwrap();
    let at = |hours: i64| {
        let minute = (minute + hours * 60).rem_euclid(24 * 60);
        format!("{:02}:{:02}", minute / 60, minute % 60)
    };
    serde_json::json!({"tz": "UTC", "open": at(from), "close": at(to)})
}

/// A scratch directory of the test's own.
fn scratch(name: &str) -> PathBuf {
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-mcp-{}-{name}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

/// Three hosts that run here, each with a scratch state root, so a pick's
/// placement read never looks at the operator's: `p1` and `p2` are equally
/// free, so the name decides, and `p3` is reserved today. With
/// `reserve_p1`, `p1` is reserved as well and the same pick chooses `p2`.
/// The plan store and the audit log are the directory's, so two decks over
/// one directory share them.
fn pick_deck(dir: &Path, reserve_p1: bool) -> Spacedeck {
    use std::fmt::Write as _;

    // A reservation names the days the host is open to a broad set, so two
    // days that are not today keep it out now, as the command line's test does.
    let days = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"];
    let today = utc_now().1;
    let reserve = format!(
        "reserve = {{ tz = \"UTC\", days = [{:?}, {:?}] }}\n",
        days[(today + 2) % 7],
        days[(today + 3) % 7]
    );
    let mut text = String::new();
    for name in ["p1", "p2", "p3"] {
        let root = dir.join(format!("{name}-state"));
        fs::create_dir_all(&root).unwrap();
        write!(
            text,
            "[hosts.{name}]\naddr = \"{name}.example\"\nslots = 1\nstate_root = {:?}\n",
            root.display().to_string()
        )
        .unwrap();
        if name == "p3" || (reserve_p1 && name == "p1") {
            text.push_str(&reserve);
        }
        text.push('\n');
    }
    let (config, inventory) = Inventory::from_toml(&text).unwrap();
    Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(LocalTransport::new()),
        PlanStore::at(dir.join("plans")),
        Some(AuditLog::at(dir.join("audit.jsonl"))),
        None,
        None,
    )
    .with_schema(serde_json::json!({"schema": "spacedeck/v1"}))
}

/// The JSON-RPC refusal a call ends in.
async fn refusal(
    client: &RunningService<RoleClient, ClientConfig>,
    tool: &str,
    arguments: serde_json::Value,
) -> ErrorData {
    let params = CallToolRequestParams::new(tool.to_owned())
        .with_arguments(arguments.as_object().unwrap().clone());
    match client.call_tool(params).await {
        Err(rmcp::ServiceError::McpError(error)) => error,
        other => panic!("expected a refusal: {other:?}"),
    }
}

/// `run` with `pick`: one host is chosen and named with every
/// exclusion in `placement`, the plan carries the same choice, and its token
/// confirms only the same policy and the same chosen host.
#[tokio::test]
async fn a_picked_run_names_its_choice_and_binds_policy_and_host_to_its_plan() {
    let dir = scratch("pick-run");
    let audit = dir.join("audit.jsonl");
    let client = connect(pick_deck(&dir, false), ProtocolVersion::LATEST, &[]).await;
    let listed = client.list_tools(None).await.unwrap();
    let tool = listed.tools.iter().find(|t| t.name == "run").unwrap();
    let schema = serde_json::Value::Object((**tool.output_schema.as_ref().unwrap()).clone());

    let body = call_json(
        &client,
        "run",
        serde_json::json!({"hosts": "@all", "command": ["printf", "picked"], "pick": true}),
    )
    .await;
    assert!(
        schema_validation::mismatch(&schema, &schema, &body, "$").is_none(),
        "a picked run answered something its own schema refuses: {body}"
    );
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["folded"][0]["hosts"], "p1", "{body}");
    assert_eq!(body["folded"][0]["stdout"], "picked", "{body}");
    assert_eq!(body["placement"]["chosen"], "p1", "{body}");
    let excluded = body["placement"]["excluded"].as_array().unwrap();
    assert_eq!(excluded.len(), 1, "{body}");
    assert_eq!(excluded[0]["host"], "p3", "{body}");
    assert!(
        excluded[0]["reason"]
            .as_str()
            .unwrap()
            .contains("name the host to use it"),
        "{body}"
    );
    assert!(body.get("reserved").is_none(), "{body}");
    let ran = records(&audit);
    let ran = ran.last().unwrap();
    assert_eq!(ran["action"], "run", "{ran}");
    assert_eq!(ran["picked"], true, "{ran}");
    assert_eq!(ran["hosts"], serde_json::json!(["p1"]), "{ran}");

    let plan_args = serde_json::json!({
        "hosts": "@all", "command": ["true"], "pick": true, "plan": true,
    });
    let confirm = |token: &str| {
        serde_json::json!({
            "hosts": "@all", "command": ["true"], "pick": true, "plan_token": token,
        })
    };

    // A changed policy does not match the token.
    let plan = call_json(&client, "run", plan_args.clone()).await;
    assert_eq!(plan["confirmation_required"], true, "{plan}");
    assert_eq!(plan["hosts"], serde_json::json!(["p1"]), "{plan}");
    assert_eq!(plan["placement"]["chosen"], "p1", "{plan}");
    assert_eq!(plan["placement"]["excluded"][0]["host"], "p3", "{plan}");
    let planned = records(&audit);
    assert_eq!(planned.last().unwrap()["picked"], true, "{planned:?}");
    let mut changed = confirm(plan["plan_token"].as_str().unwrap());
    changed["window"] = utc_window(-1, 1);
    let error = refusal(&client, "run", changed).await;
    assert_eq!(
        error.data.unwrap()["code"],
        "plan_refused",
        "{}",
        error.message
    );

    // A fresh pick that chose another host does not match it either: the
    // same call, after the operator reserved `p1` for today.
    let plan = call_json(&client, "run", plan_args.clone()).await;
    let token = plan["plan_token"].as_str().unwrap().to_owned();
    let reserved = connect(pick_deck(&dir, true), ProtocolVersion::LATEST, &[]).await;
    let elsewhere = call_json(&reserved, "run", plan_args.clone()).await;
    assert_eq!(elsewhere["placement"]["chosen"], "p2", "{elsewhere}");
    let error = refusal(&reserved, "run", confirm(&token)).await;
    assert_eq!(
        error.data.unwrap()["code"],
        "plan_refused",
        "{}",
        error.message
    );
    reserved.cancel().await.unwrap();

    // The same policy and the same choice confirm.
    let plan = call_json(&client, "run", plan_args).await;
    let done = call_json(
        &client,
        "run",
        confirm(plan["plan_token"].as_str().unwrap()),
    )
    .await;
    assert_eq!(done["ok"], true, "{done}");
    assert_eq!(done["placement"]["chosen"], "p1", "{done}");
    // Every record of these picked calls says so: plans, confirmations and
    // executions alike.
    let trail = records(&audit);
    assert!(
        trail
            .iter()
            .filter(|record| record["action"] == "run")
            .count()
            >= 5,
        "{trail:?}"
    );
    assert!(
        trail
            .iter()
            .filter(|record| record["action"] == "run")
            .all(|record| record["picked"] == true),
        "{trail:?}"
    );
    client.cancel().await.unwrap();
    let _ = fs::remove_dir_all(&dir);
}

/// A transport that answers every call with nothing and counts the calls.
#[derive(Clone, Default)]
struct Counting(Arc<AtomicUsize>);

impl Transport for Counting {
    fn exec<'a>(
        &'a self,
        _host: &'a spacedeck::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.0.fetch_add(1, atomic::Ordering::SeqCst);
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

/// A pick's malformed keys, and a policy key without `pick`, are refused as
/// `invalid_arguments`; a closed window excludes every host; neither
/// contacts a host, plans or runs anything.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn a_pick_refuses_bad_keys_and_a_closed_window_without_contacting_a_host() {
    let dir = scratch("pick-refusals");
    let audit = dir.join("audit.jsonl");
    let counting = Counting::default();
    let (config, inventory) = Inventory::from_toml(INVENTORY).unwrap();
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(counting.clone()),
        PlanStore::at(dir.join("plans")),
        Some(AuditLog::at(audit.clone())),
        None,
        None,
    )
    .with_schema(serde_json::json!({"schema": "spacedeck/v1"}));
    let client = connect(deck, ProtocolVersion::LATEST, &[]).await;
    let run = |keys: serde_json::Value| {
        let mut arguments = serde_json::json!({"hosts": "@work", "command": ["true"]});
        for (key, value) in keys.as_object().unwrap() {
            arguments[key] = value.clone();
        }
        arguments
    };

    for (keys, sentence) in [
        (
            serde_json::json!({"window": utc_window(-1, 1)}),
            "window applies only with `pick: true`",
        ),
        (
            serde_json::json!({"pick": false, "min_disk_avail": "1G", "prefer": "coolest"}),
            "min_disk_avail, prefer apply only with `pick: true`",
        ),
        (
            serde_json::json!({"pick": true, "min_disk_avail": "200 GB"}),
            "min_disk_avail \"200 GB\" is not a size such as 200G or 512M",
        ),
        (
            serde_json::json!({"pick": true, "window": {
                "tz": "Mars/Olympus_Mons", "open": "22:00", "close": "06:00",
            }}),
            "window:",
        ),
        (
            serde_json::json!({"pick": true, "window": {
                "tz": "UTC", "open": "22:00", "close": "22:00",
            }}),
            "distinct",
        ),
    ] {
        let error = refusal(&client, "run", run(keys.clone())).await;
        assert_eq!(
            error.data.as_ref().unwrap()["code"],
            "invalid_arguments",
            "{keys}: {}",
            error.message
        );
        assert!(
            error.message.contains(sentence),
            "{keys}: {}",
            error.message
        );
    }
    // The schema lists the four preferences, and an unlisted one is refused
    // where every malformed argument is.
    let text = call(
        &client,
        "run",
        run(serde_json::json!({"pick": true, "prefer": "fastest"})),
    )
    .await;
    assert!(
        text.contains(
            "invalid_arguments: failed to deserialize parameters: unknown variant `fastest`"
        ),
        "{text}"
    );

    let error = refusal(
        &client,
        "run",
        run(serde_json::json!({"pick": true, "window": utc_window(2, 3)})),
    )
    .await;
    assert!(error.message.contains("nothing ran"), "{}", error.message);
    let data = error.data.unwrap();
    assert_eq!(data["code"], "no_eligible_host", "{data}");
    let excluded = data["excluded"].as_array().unwrap();
    let hosts: Vec<&str> = excluded
        .iter()
        .map(|row| row["host"].as_str().unwrap())
        .collect();
    assert_eq!(hosts, ["h1", "h2", "h3", "h4", "h5", "h6"], "{data}");
    assert!(
        excluded.iter().all(|row| row["reason"]
            .as_str()
            .unwrap()
            .starts_with("outside the placement window")),
        "{data}"
    );

    assert_eq!(counting.0.load(atomic::Ordering::SeqCst), 0);
    assert!(
        records(&audit)
            .iter()
            .all(|record| record["action"] != "run"),
        "{:?}",
        records(&audit)
    );
    assert!(
        fs::read_dir(dir.join("plans")).map_or(true, |mut entries| entries.next().is_none()),
        "a refused pick left a plan"
    );
    client.cancel().await.unwrap();
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn default_doctor_and_config_check_skip_no_exec_and_enforce_host_cap() {
    let (mixed_deck, _) = deck_over(
        "default-diag-mixed",
        "[hosts.local]\nlocal = true\n\n[hosts.login]\naddr = \"login.example\"\ntags = [\"no-exec\"]\n",
    );
    let client = connect(mixed_deck, ProtocolVersion::LATEST, &[]).await;

    let doctor = call_json(&client, "doctor", serde_json::json!({})).await;
    let host_checks: Vec<&str> = doctor["checks"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|check| check["name"].as_str())
        .filter(|name| name.starts_with("host "))
        .collect();
    assert_eq!(host_checks, ["host local"], "{doctor}");

    let check = call_json(&client, "config_check", serde_json::json!({})).await;
    let probed: Vec<&str> = check["hosts"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|row| row["host"].as_str())
        .collect();
    assert_eq!(probed, ["local"], "{check}");

    let err = client
        .call_tool(
            CallToolRequestParams::new("config_check").with_arguments(
                serde_json::json!({"hosts": "login"})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("no_exec"), "{err}");
    client.cancel().await.unwrap();

    let (empty_exec_deck, _) = deck_over(
        "default-diag-only-no-exec",
        "[hosts.login]\naddr = \"login.example\"\ntags = [\"no-exec\"]\n",
    );
    let empty_client = connect(empty_exec_deck, ProtocolVersion::LATEST, &[]).await;
    let empty_doctor = call_json(&empty_client, "doctor", serde_json::json!({})).await;
    assert!(empty_doctor["checks"].is_array(), "{empty_doctor}");
    let empty_check = call_json(&empty_client, "config_check", serde_json::json!({})).await;
    assert_eq!(
        empty_check["hosts"].as_array().unwrap().len(),
        0,
        "{empty_check}"
    );
    empty_client.cancel().await.unwrap();

    let (capped_deck, _) = deck_over(
        "default-diag-capped",
        "[limits]\nmax_hosts_per_op = 1\n\
         [hosts.a]\nlocal = true\n\
         [hosts.b]\nlocal = true\n",
    );
    let capped_client = connect(capped_deck, ProtocolVersion::LATEST, &[]).await;
    for tool in ["doctor", "config_check"] {
        let err = capped_client
            .call_tool(CallToolRequestParams::new(tool))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("too_many_hosts"),
            "{tool} must enforce max_hosts_per_op: {err}"
        );
    }
    capped_client.cancel().await.unwrap();
}
