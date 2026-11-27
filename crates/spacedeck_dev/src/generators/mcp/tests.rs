#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::McpReference;
use crate::generated_doc::GeneratedDoc;
use rmcp::model::Tool;
use spacedeck::manifest::Prefer;
use spacedeck_server::mcp;
use std::sync::Arc;

#[test]
fn a_named_string_enum_answer_field_is_a_string() {
    let document = serde_json::json!({
        "$defs": {"ErrorCode": {"type": "string", "enum": ["unreachable"]},
                  "Status": {"oneOf": [{"const": "ok"}, {"const": "failed"}]}},
    });
    let document = document.as_object().expect("schema document is an object");
    let optional = serde_json::json!({"anyOf": [{"$ref": "#/$defs/ErrorCode"}, {"type": "null"}]});
    assert_eq!(super::named_type_of(document, &optional), "string");
    let bare = serde_json::json!({"$ref": "#/$defs/Status"});
    assert_eq!(super::named_type_of(document, &bare), "string");
}

#[test]
fn every_tool_and_argument_is_documented() {
    // The generator fails closed on a tool or argument without prose, so
    // rendering at all is the assertion. The names are checked too: this
    // page exists because the MCP spec's hand-written table had drifted from them.
    let page = McpReference.render().unwrap();
    for tool in [
        "fleet_status",
        "free_slots",
        "job_cancel",
        "job_logs",
        "job_status",
        "list_sessions",
        "peek_session",
        "run",
        "submit",
        "sync",
        "sync_plan",
    ] {
        assert!(page.contains(&format!("### `{tool}`")), "{tool} is missing");
    }
}

#[test]
fn confirmation_preview_table_is_shared_by_every_plan_tool() {
    let page = McpReference.render().unwrap();
    assert_eq!(page.matches("## Confirmation preview\n").count(), 1);
    assert_eq!(page.matches("\n| `confirmation_required` |").count(), 1);
    let mut linked = 0;
    for tool in mcp::tool_manifest() {
        let preview = tool
            .output_schema
            .as_deref()
            .and_then(|schema| schema.get("anyOf"))
            .and_then(serde_json::Value::as_array)
            .is_some_and(|shapes| {
                shapes.iter().any(|shape| {
                    shape.get("$ref").and_then(serde_json::Value::as_str)
                        == Some("#/$defs/PlanRequired")
                })
            });
        let (_, rest) = page.split_once(&format!("### `{}`\n", tool.name)).unwrap();
        let section = rest.split("\n##").next().unwrap();
        assert_eq!(
            section.contains("[Confirmation preview](#confirmation-preview)"),
            preview,
            "{}",
            tool.name
        );
        linked += usize::from(preview);
    }
    assert!(linked > 1, "the same preview applies to multiple tools");
}

#[test]
fn the_schema_resource_is_on_the_page() {
    let page = McpReference.render().unwrap();
    assert!(
        page.contains("| `spacedeck://schema` | `application/json` |"),
        "{page}"
    );
    assert!(page.contains("| `spacedeck://jobs` |"), "{page}");
    assert!(
        page.contains("| `spacedeck://jobs/{id}/log` | `text/plain` |"),
        "{page}"
    );
}

#[test]
fn an_argument_the_schema_requires_is_marked_required() {
    let page = McpReference.render().unwrap();
    // `submit` requires an idempotency token by design: a retry has
    // to be able to say it is the same submission.
    assert!(
        page.contains("| `idempotency_token` | `string` | yes |"),
        "{page}"
    );
    // And `run` takes its timeout as `timeout_secs`, which is the name 05
    // did not have.
    assert!(page.contains("| `timeout_secs` |"), "{page}");
}

#[test]
fn a_named_string_enum_argument_is_a_string() {
    // `run`'s `prefer` is an `Option` of a named enum. Its row said
    // `object`, so a client following the page would send a nested shape
    // and be refused; the named structs beside it stay `object`.
    let page = McpReference.render().unwrap();
    let run = page
        .split("### `run`")
        .nth(1)
        .and_then(|rest| rest.split("\n### ").next())
        .expect("run is on the page");
    let prefer = run
        .lines()
        .find(|line| line.starts_with("| `prefer` |"))
        .expect("prefer is a run argument");
    assert!(
        prefer.starts_with("| `prefer` | `string` | no |"),
        "{prefer}"
    );
    // Every value `Prefer` accepts, each named on the row.
    for value in ["most-disk", "least-loaded", "coolest", "fewest-jobs"] {
        serde_json::from_value::<Prefer>(serde_json::json!(value)).unwrap();
        assert!(prefer.contains(&format!("`{value}`")), "{value}: {prefer}");
    }
    assert!(run.contains("| `window` | `object` | no |"), "{run}");
    assert!(run.contains("| `unattended` | `object` | no |"), "{run}");
}

#[test]
fn a_mutating_tool_is_not_advertised_as_read_only() {
    let page = McpReference.render().unwrap();
    for line in page.lines() {
        if line.starts_with("| [`run`]") || line.starts_with("| [`submit`]") {
            assert!(line.contains("mutating"), "{line}");
        }
        if line.starts_with("| [`watch_heartbeat`]") || line.starts_with("| [`watch_stop`]") {
            assert!(line.contains("mutating"), "{line}");
            assert!(!line.contains("plan then confirm"), "{line}");
        }
        if line.starts_with("| [`fleet_status`]") {
            assert!(line.contains("read-only"), "{line}");
        }
    }
}

#[test]
fn an_explicit_resume_run_id_is_documented_as_always_selecting_that_run() {
    // `run_id`, when given, selects exactly that run whatever else the
    // manifest name matches; it is *required* only when the name is
    // ambiguous. "Selects ... when the manifest name has multiple runs"
    // read as if it were ignored otherwise.
    let page = McpReference.render().unwrap();
    let resume = page
        .split("### `resume`")
        .nth(1)
        .and_then(|rest| rest.split("\n### ").next())
        .expect("resume is on the page");
    assert!(
        !resume.contains("when the manifest name has multiple runs"),
        "{resume}"
    );
    assert!(resume.contains("selects exactly that run"), "{resume}");
}

#[test]
fn the_index_links_each_tool_and_shows_its_access() {
    let page = McpReference.render().unwrap();
    let rows: Vec<_> = page
        .lines()
        .filter(|line| line.starts_with("| [`"))
        .collect();
    let tools = mcp::tool_manifest();
    assert_eq!(rows.len(), tools.len());
    for tool in tools {
        let access = if super::read_only(&tool) {
            "read-only"
        } else {
            "mutating"
        };
        let row = format!("| [`{name}`](#{name}) | {access} |", name = tool.name);
        assert!(rows.contains(&row.as_str()), "missing row: {row}");
        assert!(page.contains(&format!("### `{}`", tool.name)));
    }
}

#[test]
fn an_optional_argument_is_typed_by_what_it_holds() {
    // `schemars` renders `Option<u32>` as a union with null. Printing
    // `integer or null` in the type column would answer the Required
    // column's question a second time, in different words.
    let optional = serde_json::json!({"type": ["integer", "null"]});
    assert_eq!(super::type_of(&optional), "integer");
    let list = serde_json::json!({"type": "array", "items": {"type": "string"}});
    assert_eq!(super::type_of(&list), "array of string");
}

#[test]
fn answer_fields_without_descriptions_stop_generation() {
    let mut tool = mcp::tool_manifest()
        .into_iter()
        .find(|tool| tool.name == "run")
        .unwrap();
    for description in [None, Some(""), Some("   ")] {
        let mut property = serde_json::json!({"type": "string"});
        if let Some(description) = description {
            property["description"] = serde_json::json!(description);
        }
        tool.output_schema = Some(Arc::new(
            serde_json::json!({
                "type": "object", "properties": {"answer": property}
            })
            .as_object()
            .unwrap()
            .clone(),
        ));
        let error = super::render_tool(&mut String::new(), &tool, &mut None)
            .expect_err("an undescribed answer field must stop generation");
        let message = error.to_string();
        assert!(
            message.contains("run")
                && message.contains("answer")
                && message.contains("description"),
            "{message}"
        );
    }
    tool.output_schema = Some(Arc::new(
        serde_json::json!({
            "type": "object", "properties": {"answer": {
                "type": "string", "description": "The operation result."
            }}
        })
        .as_object()
        .unwrap()
        .clone(),
    ));
    let mut page = String::new();
    super::render_tool(&mut page, &tool, &mut None).unwrap();
    assert!(page.contains("| `answer` | `string` | The operation result. |"));
}

/// The `run` tool, answering with `schema`.
fn run_tool_answering(schema: Option<serde_json::Value>) -> Tool {
    let mut tool = mcp::tool_manifest()
        .into_iter()
        .find(|tool| tool.name == "run")
        .unwrap();
    tool.output_schema = schema.map(|schema| Arc::new(schema.as_object().unwrap().clone()));
    tool
}

#[test]
fn a_tool_whose_answer_constrains_nothing_stops_generation() {
    let cases = [
        (None, "publishes no output schema"),
        (
            Some(serde_json::json!({"type": "object", "properties": {}})),
            "output schema names no fields",
        ),
        (
            Some(serde_json::json!({"anyOf": [{"type": "null"}]})),
            "output schema names no fields",
        ),
    ];
    for (schema, expected) in cases {
        let error = super::render_tool(&mut String::new(), &run_tool_answering(schema), &mut None)
            .expect_err("an answer without fields must stop generation");
        assert!(error.to_string().contains(expected), "{error}");
    }
}

#[test]
fn answer_shapes_are_followed_through_their_definitions() {
    let defs = serde_json::json!({
        "Plan": {"properties": {"token": {"type": "string", "description": "The plan token."}}},
        "Done": {"properties": {"ok": {"type": "boolean", "description": "Whether it ran."}}},
    });
    let single = run_tool_answering(Some(serde_json::json!({
        "$ref": "#/$defs/Plan", "$defs": defs.clone()
    })));
    let mut page = String::new();
    super::render_tool(&mut page, &single, &mut None).unwrap();
    assert!(page.contains("**Response**\n"), "{page}");
    assert!(
        page.contains("| `token` | `string` | The plan token. |"),
        "{page}"
    );

    let either = run_tool_answering(Some(serde_json::json!({
        "anyOf": [{"$ref": "#/$defs/Plan"}, {"type": "null"}, {"$ref": "#/$defs/Done"}],
        "$defs": defs,
    })));
    let mut page = String::new();
    super::render_tool(&mut page, &either, &mut None).unwrap();
    assert!(page.contains("**Possible responses**\n"), "{page}");
    assert!(
        page.contains("| `token` | `string` | The plan token. |"),
        "{page}"
    );
    assert!(
        page.contains("| `ok` | `boolean` | Whether it ran. |"),
        "{page}"
    );
}

fn preview_tool(description: Option<&str>) -> Tool {
    run_tool_answering(Some(serde_json::json!({
        "anyOf": [{"$ref": "#/$defs/PlanRequired"}, {"properties": {
            "ok": {"type": "boolean", "description": "Whether it ran."}
        }}],
        "$defs": {"PlanRequired": {"properties": {
            "confirmation_required": {"type": "boolean", "description": description}
        }}}
    })))
}

#[test]
fn a_changed_plan_required_definition_keeps_each_answer_table() {
    let mut shared = None;
    let mut page = String::new();
    super::render_tool(
        &mut page,
        &preview_tool(Some("Original rule.")),
        &mut shared,
    )
    .unwrap();
    assert!(page.contains("[Confirmation preview](#confirmation-preview)"));

    let mut changed = String::new();
    super::render_tool(
        &mut changed,
        &preview_tool(Some("Updated rule.")),
        &mut shared,
    )
    .unwrap();
    assert!(changed.contains("| `confirmation_required` | `boolean` | Updated rule. |"));
    assert!(changed.contains("| `ok` | `boolean` | Whether it ran. |"));
    assert!(!changed.contains("#confirmation-preview"));
    assert!(
        shared
            .unwrap()
            .contains("| `confirmation_required` | `boolean` | Original rule. |")
    );
}

#[test]
fn repeated_plan_previews_still_require_field_descriptions() {
    let mut shared = None;
    super::render_tool(
        &mut String::new(),
        &preview_tool(Some("Required.")),
        &mut shared,
    )
    .unwrap();
    for missing in [None, Some(""), Some("   ")] {
        let error = super::render_tool(&mut String::new(), &preview_tool(missing), &mut shared)
            .expect_err("a preview field needs a description");
        assert!(
            error.to_string().contains("confirmation_required")
                && error.to_string().contains("description")
        );
    }
}
