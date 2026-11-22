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
fn an_index_row_is_one_line() {
    // A doc comment is wrapped for source width, and a table row that kept
    // those breaks would end the table at the first one.
    let page = McpReference.render().unwrap();
    let rows = page.lines().filter(|line| line.starts_with("| [`")).count();
    // The original 23 tools, four watch controls, four workflow tools,
    // and the read-only `ping`. Each catalog addition must remain
    // a complete row rather than being hidden by a multiline description.
    assert_eq!(rows, 32, "one row per tool, each on its own line:\n{page}");
    assert_eq!(
        super::first_sentence("Placement candidates.\nNamed for capacity. Because."),
        "Placement candidates."
    );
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
        let error = super::render_tool(&mut String::new(), &tool)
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
    super::render_tool(&mut page, &tool).unwrap();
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
        let error = super::render_tool(&mut String::new(), &run_tool_answering(schema))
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
    super::render_tool(&mut page, &single).unwrap();
    assert!(page.contains("Answers:\n"), "{page}");
    assert!(
        page.contains("| `token` | `string` | The plan token. |"),
        "{page}"
    );

    let either = run_tool_answering(Some(serde_json::json!({
        "anyOf": [{"$ref": "#/$defs/Plan"}, {"type": "null"}, {"$ref": "#/$defs/Done"}],
        "$defs": defs,
    })));
    let mut page = String::new();
    super::render_tool(&mut page, &either).unwrap();
    assert!(page.contains("Answers one of these shapes:\n"), "{page}");
    assert!(
        page.contains("| `token` | `string` | The plan token. |"),
        "{page}"
    );
    assert!(
        page.contains("| `ok` | `boolean` | Whether it ran. |"),
        "{page}"
    );
}
