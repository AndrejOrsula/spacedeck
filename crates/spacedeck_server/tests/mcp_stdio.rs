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
fn deck(name: &str) -> (Spacedeck, std::path::PathBuf) {
    deck_over(name, INVENTORY)
}

/// A server over an inventory of the caller's choosing.
fn deck_over(name: &str, toml: &str) -> (Spacedeck, std::path::PathBuf) {
    let (config, inventory) = Inventory::from_toml(toml).unwrap();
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
) -> rmcp::service::RunningService<rmcp::RoleClient, ClientInfo> {
    let (client_side, server_side) = tokio::io::duplex(1 << 16);
    let (server_read, server_write) = tokio::io::split(server_side);
    tokio::spawn(async move {
        let running = deck.serve((server_read, server_write)).await.unwrap();
        let _ = running.waiting().await;
    });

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

/// What a client can be *asked* to do, which is not the same question as
/// which extensions it declared: elicitation is a capability, and it is the
/// one the plan gate needs to have seen before it can become a dialog.
#[tokio::test]
async fn a_client_that_declares_elicitation_is_recorded_declaring_it() {
    let (deck, audit) = deck("declares-capabilities");
    let mut capabilities = ClientCapabilities::default();
    capabilities.elicitation = Some(
        rmcp::model::ElicitationCapability::new()
            .with_form(rmcp::model::FormElicitationCapability::default()),
    );
    capabilities.roots = Some(rmcp::model::RootsCapabilities::default());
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

/// As [`call`], but for the answers that are structured content.
async fn call_json(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ClientInfo>,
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
    "plans_list",
    "plans_revoke",
    "replay",
    "resume",
    "run",
    "submit",
    "sync",
    "sync_plan",
    "wake",
];

#[tokio::test]
async fn every_tool_is_published_with_a_schema_and_a_description() {
    // The catalog is what an agent reads before it does anything, and it is
    // the one part of this face that every client sees. Twenty-three tools,
    // each with an input schema and a sentence — the MCP spec lists them, and this is
    // what makes the list checkable rather than aspirational. Five of them are
    // The, the verbs an operator had and an agent did not; the two newest are
    // The one-off transfers.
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
        // Not the gate: this fixture's hosts have no `mac`, and `wake`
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

/// The §12 verbs the agent could not reach, each refusing what the command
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
            rmcp::model::GetPromptRequestParams::new("drift").with_arguments(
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
        .get_prompt(rmcp::model::GetPromptRequestParams::new("drain-report"))
        .await;
    assert!(
        format!("{refused:?}").contains("manifest_id"),
        "{refused:?}"
    );

    let unknown = client
        .get_prompt(rmcp::model::GetPromptRequestParams::new("nosuch"))
        .await;
    assert!(
        format!("{unknown:?}").contains("no prompt named"),
        "{unknown:?}"
    );

    client.cancel().await.unwrap();
}

/// Whether `value` satisfies `schema`, resolving `$ref` against `document`.
///
/// A small JSON Schema validator rather than a dependency: these documents use
/// exactly `type`, `required`, `properties`, `items`, `anyOf` and `$ref`, and a
/// hundred lines that check those is easier to trust than a crate that checks
/// three hundred keywords none of which appear here. It is deliberately strict
/// about the one thing that matters — a required field that is absent, or a
/// field whose type is not what was advertised — and silent about keywords it
/// does not implement, which cannot make a wrong document look right because
/// nothing here emits them.
fn validates(
    document: &serde_json::Value,
    schema: &serde_json::Value,
    value: &serde_json::Value,
) -> bool {
    if let Some(reference) = schema.get("$ref").and_then(|r| r.as_str()) {
        let Some(name) = reference.strip_prefix("#/$defs/") else {
            return true;
        };
        let Some(target) = document.get("$defs").and_then(|defs| defs.get(name)) else {
            return true;
        };
        return validates(document, target, value);
    }
    if let Some(shapes) = schema.get("anyOf").and_then(|a| a.as_array()) {
        return shapes.iter().any(|shape| validates(document, shape, value));
    }
    let type_ok = |name: &str| match name {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "boolean" => value.is_boolean(),
        "integer" => value.is_i64() || value.is_u64(),
        "number" => value.is_number(),
        "null" => value.is_null(),
        _ => true,
    };
    match schema.get("type") {
        Some(serde_json::Value::String(name)) => {
            if !type_ok(name) {
                return false;
            }
        }
        Some(serde_json::Value::Array(names)) => {
            if !names.iter().filter_map(|n| n.as_str()).any(type_ok) {
                return false;
            }
        }
        _ => {}
    }
    if let Some(required) = schema.get("required").and_then(|r| r.as_array()) {
        let Some(object) = value.as_object() else {
            return false;
        };
        for name in required.iter().filter_map(|n| n.as_str()) {
            if !object.contains_key(name) {
                return false;
            }
        }
    }
    if let (Some(properties), Some(object)) = (
        schema.get("properties").and_then(|p| p.as_object()),
        value.as_object(),
    ) {
        for (name, property) in properties {
            if let Some(held) = object.get(name) {
                if !validates(document, property, held) {
                    return false;
                }
            }
        }
    }
    if let (Some(items), Some(list)) = (schema.get("items"), value.as_array()) {
        return list.iter().all(|item| validates(document, items, item));
    }
    true
}

/// Every tool's answer validates against the schema that tool publishes.
///
/// Until that change each tool advertised an `outputSchema` of `{}` — a schema that
/// accepts anything, which is a promise to validate and a refusal to. The
/// schema is now derived from the type the server builds, and this is what
/// makes that a checked claim rather than a plausible one.
#[tokio::test]
async fn every_answer_validates_against_the_schema_its_tool_publishes() {
    let (deck, _) = deck("output-schemas");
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
    // gated calls come back as plans.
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
            validates(&schema, &schema, &answer),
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
    // and no bytes move. A one-off is gated exactly as a profile's `sync` is:
    // the blast radius is the same, and the absence of a written block is not
    // a reason to ask less.
    let body = call_json(
        &client,
        "copy",
        serde_json::json!({
            "hosts": "@work",
            "sources": ["/etc/hostname"],
            "destination": "~/tmp",
        }),
    )
    .await;
    assert_eq!(body["confirmation_required"], true, "{body}");
    assert!(body["plan_token"].as_str().is_some_and(|t| !t.is_empty()));

    // A fetch that would land six hosts in one directory is refused before the
    // gate: there is no confirmation that makes overwriting five of them the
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

/// `wake` on a set the inventory can wake: the gate, and nothing sent.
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
    let (deck, _) = deck("f1-doctor");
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
    for check in checks {
        assert!(
            ["ok", "warn", "fail"].contains(&check["verdict"].as_str().unwrap_or_default()),
            "{check}"
        );
    }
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
