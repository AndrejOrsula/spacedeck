//! `docs/reference/mcp.md`: every MCP tool, from the router that serves them.
//!
//! 05 carries a table of tools and their arguments, and it had drifted in the
//! ordinary way a hand-written list does: `run` was documented as taking
//! `timeout` where the schema says `timeout_secs`, `list_sessions` as taking
//! `host` where it takes `hosts`, `sync` as taking a `watch` argument it does
//! not have, and `peek_session`'s `session` as optional where the schema
//! requires it. None of those is dramatic on its own; together they are a page
//! an agent cannot call from.
//!
//! This page is rendered from `tool_manifest()`, which is
//! `Spacedeck::tool_router().list_all()` — the same list the server answers
//! `tools/list` from, so the two cannot disagree. The descriptions are the
//! tools' own doc comments and the arguments are the `schemars`-derived JSON
//! Schema, which is what a client actually validates against.

use std::fmt::Write as _;

use crate::error::{Error, Result};
use crate::generated_doc::GeneratedDoc;

/// This generator's name, for fail-closed messages.
const GENERATOR: &str = "mcp";

/// The generated MCP tool reference.
pub struct McpReference;

impl GeneratedDoc for McpReference {
    fn path(&self) -> &'static str {
        "docs/reference/mcp.md"
    }

    fn label(&self) -> &'static str {
        "mcp"
    }

    fn render(&self) -> Result<String> {
        let mut tools = spacedeck_server::mcp::tool_manifest();
        if tools.is_empty() {
            return Err(Error::unclassifiable(
                GENERATOR,
                "the tool router advertises nothing, which cannot be right".to_owned(),
            ));
        }
        // The router's order is whatever the macro produced. Sorting makes the
        // page stable, so `--mode check` fails on a real change and not on a
        // reordering.
        tools.sort_by(|a, b| a.name.cmp(&b.name));

        let mut out = String::new();
        render_index(&mut out, &tools);
        for tool in &tools {
            render_tool(&mut out, tool)?;
        }
        render_prompts(&mut out)?;
        render_resources(&mut out)?;
        Ok(out)
    }
}

/// The prompts, from the same function `prompts/list` answers from.
///
/// A client that turns prompts into typed commands shows the description, so a
/// prompt without one is a command with a blank label: fail closed on it, as
/// this page does for a tool.
fn render_prompts(out: &mut String) -> Result<()> {
    let prompts = spacedeck_server::mcp::prompt_manifest();
    if prompts.is_empty() {
        return Err(Error::unclassifiable(
            GENERATOR,
            "the face advertises no prompts, which cannot be right".to_owned(),
        ));
    }
    let _ = writeln!(out, "## The prompts\n");
    let _ = writeln!(
        out,
        "Read with `prompts/get`; listed by `prompts/list` from the same table. Each is a \
         paragraph of instructions naming tools and rails — a client that turns prompts into \
         commands shows these as the fleet's own verbs.\n"
    );
    let _ = writeln!(out, "| Prompt | Arguments | What it asks for |");
    let _ = writeln!(out, "|--------|-----------|------------------|");
    for prompt in &prompts {
        let description = prompt.description.as_deref().unwrap_or_default();
        if description.is_empty() {
            return Err(Error::unclassifiable(
                GENERATOR,
                format!("prompt {} has no description", prompt.name),
            ));
        }
        let arguments = prompt.arguments.as_ref().map_or_else(
            || "—".to_owned(),
            |list| {
                list.iter()
                    .map(|argument| {
                        if argument.required.unwrap_or(false) {
                            format!("`{}`", argument.name)
                        } else {
                            format!("`{}?`", argument.name)
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            },
        );
        let _ = writeln!(
            out,
            "| `{}` | {arguments} | {} |",
            prompt.name,
            escape(&description.split_whitespace().collect::<Vec<_>>().join(" ")),
        );
    }
    out.push('\n');
    Ok(())
}

/// The resources, from the same function `resources/list` answers from.
fn render_resources(out: &mut String) -> Result<()> {
    let resources = spacedeck_server::mcp::resource_manifest();
    if resources.is_empty() {
        return Err(Error::unclassifiable(
            GENERATOR,
            "the face advertises no resources, which cannot be right".to_owned(),
        ));
    }
    let _ = writeln!(out, "## The resources\n");
    let _ = writeln!(
        out,
        "Read with `resources/read`; listed by `resources/list` from the same table.\n"
    );
    let _ = writeln!(out, "| URI | Type | What it holds |");
    let _ = writeln!(out, "|-----|------|---------------|");
    for resource in &resources {
        let description = resource.description.as_deref().unwrap_or_default();
        if description.is_empty() {
            return Err(Error::unclassifiable(
                GENERATOR,
                format!("resource {} has no description", resource.uri),
            ));
        }
        let _ = writeln!(
            out,
            "| `{}` | `{}` | {} |",
            resource.uri,
            resource.mime_type.as_deref().unwrap_or("text/plain"),
            escape(&description.split_whitespace().collect::<Vec<_>>().join(" ")),
        );
    }
    out.push('\n');

    let templates = spacedeck_server::mcp::template_manifest();
    if !templates.is_empty() {
        let _ = writeln!(out, "Templates, read by filling the placeholder:\n");
        let _ = writeln!(out, "| URI template | Type | What it holds |");
        let _ = writeln!(out, "|--------------|------|---------------|");
        for template in &templates {
            let description = template.description.as_deref().unwrap_or_default();
            if description.is_empty() {
                return Err(Error::unclassifiable(
                    GENERATOR,
                    format!("template {} has no description", template.uri_template),
                ));
            }
            let _ = writeln!(
                out,
                "| `{}` | `{}` | {} |",
                template.uri_template,
                template.mime_type.as_deref().unwrap_or("text/plain"),
                escape(&description.split_whitespace().collect::<Vec<_>>().join(" ")),
            );
        }
        out.push('\n');
    }
    let _ = writeln!(
        out,
        "Subscribe to `spacedeck://jobs`, `spacedeck://fleet/status` or a job's log — \
         `subscriptions/listen` under 2026-07-28, `resources/subscribe` before it — and \
         `notifications/resources/updated` arrives when a job reaches a terminal state, a \
         host changes reachability, or the log grows. The watching is done by this \
         connection, on a fixed cadence, and ends with it.\n"
    );
    Ok(())
}

/// How a refused tool call reaches a client.
///
/// In the generated block because the page's hand-written half is not edited,
/// and this is a contract the server's `call_tool` enforces for every tool.
const REFUSALS: &str = "## Refusals\n\n\
Every refusal carries a `code` from `errors.md`. An argument that does not deserialize — a \
missing field, a misspelled one, a value of the wrong type — is a tool result with \
`isError: true`, the channel the MCP specification gives input validation so a model can correct \
its call; its text begins `invalid_arguments: ` and names the problem, and it carries no \
`structuredContent`, which would have to match the tool's `outputSchema`. Every other refusal is \
a JSON-RPC error whose \
`data.code` names it (`not_found`, `unknown_host`, `plan_refused`, `unreachable` with `host` and \
`retryable`, ...). A `job_status` or `list_sessions` listing that reached no host is an `isError` \
result carrying its own listing with `ok: false` and `code: \"unreachable\"`; a partial answer is \
`ok: false` without a `code` and is not an error.\n";

/// The table of contents, which is also the answer to "what can this thing do".
fn render_index(out: &mut String, tools: &[rmcp::model::Tool]) {
    let _ = writeln!(out, "{REFUSALS}");
    let _ = writeln!(out, "## The tools\n");
    let _ = writeln!(out, "| Tool | Reads or writes | What it does |");
    let _ = writeln!(out, "|------|-----------------|--------------|");
    for tool in tools {
        let _ = writeln!(
            out,
            "| [`{name}`](#{name}) | {} | {} |",
            if read_only(tool) {
                "read-only"
            } else {
                "mutating"
            },
            escape(&first_sentence(description(tool))),
            name = tool.name,
        );
    }
    out.push('\n');
}

/// One tool: its prose, then a row per argument.
fn render_tool(out: &mut String, tool: &rmcp::model::Tool) -> Result<()> {
    let _ = writeln!(out, "### `{}`\n", tool.name);
    let doc = description(tool);
    if doc.is_empty() {
        return Err(Error::unclassifiable(
            GENERATOR,
            format!(
                "tool {} has no description, so this page cannot describe it",
                tool.name
            ),
        ));
    }
    // Prose outside a table keeps its line breaks; Markdown soft-wraps them.
    let _ = writeln!(out, "{}\n", escape(doc));

    let required: Vec<&str> = tool
        .input_schema
        .get("required")
        .and_then(serde_json::Value::as_array)
        .map(|list| list.iter().filter_map(serde_json::Value::as_str).collect())
        .unwrap_or_default();

    let Some(properties) = tool
        .input_schema
        .get("properties")
        .and_then(serde_json::Value::as_object)
    else {
        let _ = writeln!(out, "Takes no arguments.\n");
        render_answer(out, tool)?;
        return Ok(());
    };

    let _ = writeln!(out, "| Argument | Type | Required | What it does |");
    let _ = writeln!(out, "|----------|------|----------|--------------|");
    for (name, schema) in properties {
        let doc = schema
            .get("description")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        if doc.is_empty() {
            // Fail closed: an argument nobody described is one an agent has to
            // guess at, and guessing at `hosts` is how a command reaches the
            // wrong machine.
            return Err(Error::unclassifiable(
                GENERATOR,
                format!("{}.{name} has no description", tool.name),
            ));
        }
        let _ = writeln!(
            out,
            "| `{name}` | `{}` | {} | {} |",
            escape(&type_of(schema)),
            if required.contains(&name.as_str()) {
                "yes"
            } else {
                "no"
            },
            escape(&doc.replace('\n', " ")),
        );
    }
    out.push('\n');
    render_answer(out, tool)?;
    Ok(())
}

/// The shape of what comes back, from the tool's own `outputSchema`.
///
/// Every tool published an `outputSchema` of `{}` until that change — a schema that
/// accepts anything, which is a promise to validate and a refusal to. Now the
/// schema is derived from the type the server actually builds, and this is that
/// schema read back: rename a field in `answers.rs` and this table renames with
/// it, because there is no second document.
///
/// A mutating tool's answer is `anyOf` — the plan-then-confirm envelope, or the
/// result — so its fields are listed per shape. Fails closed on a tool with no
/// output schema, which is how this stops being true again.
fn render_answer(out: &mut String, tool: &rmcp::model::Tool) -> Result<()> {
    let Some(schema) = tool.output_schema.as_deref() else {
        return Err(Error::unclassifiable(
            GENERATOR,
            format!(
                "tool {} publishes no output schema, so a client cannot know what it answers",
                tool.name
            ),
        ));
    };
    let schema = serde_json::Value::Object(schema.clone());
    let shapes: Vec<&serde_json::Value> = schema
        .get("anyOf")
        .and_then(serde_json::Value::as_array)
        .map_or_else(|| vec![&schema], |list| list.iter().collect());

    let mut rendered = 0usize;
    let mut body = String::new();
    for shape in shapes {
        // An `anyOf` variant is a `$ref` into `$defs`, because that is how
        // `schemars` renders a named type inside an untagged enum. Following it
        // is the difference between "one of two shapes" and naming them.
        let resolved = resolve(&schema, shape);
        let Some(properties) = resolved
            .get("properties")
            .and_then(serde_json::Value::as_object)
        else {
            continue;
        };
        if properties.is_empty() {
            continue;
        }
        rendered += 1;
        let _ = writeln!(body, "| Field | Type | What it holds |");
        let _ = writeln!(body, "|-------|------|---------------|");
        for (name, property) in properties {
            let doc = property
                .get("description")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            let _ = writeln!(
                body,
                "| `{name}` | `{}` | {} |",
                escape(&answer_type_of(&schema, property)),
                escape(&doc.split_whitespace().collect::<Vec<_>>().join(" ")),
            );
        }
        body.push('\n');
    }
    if rendered == 0 {
        return Err(Error::unclassifiable(
            GENERATOR,
            format!(
                "tool {}'s output schema names no fields, so it constrains nothing",
                tool.name
            ),
        ));
    }
    if rendered > 1 {
        let _ = writeln!(out, "Answers one of these shapes:\n");
    } else {
        let _ = writeln!(out, "Answers:\n");
    }
    out.push_str(&body);
    Ok(())
}

/// Whether the tool declares itself read-only.
///
/// Absent annotations mean mutating: an unannotated tool is one nobody has
/// classified, and calling that read-only is the wrong way to be wrong.
fn read_only(tool: &rmcp::model::Tool) -> bool {
    tool.annotations
        .as_ref()
        .and_then(|a| a.read_only_hint)
        .unwrap_or(false)
}

fn description(tool: &rmcp::model::Tool) -> &str {
    tool.description.as_deref().unwrap_or_default().trim()
}

/// The first sentence, for the index row.
///
/// Flattened first, because a doc comment is wrapped for source width: a row
/// that kept those line breaks would end the Markdown table at the first one.
fn first_sentence(text: &str) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    match flat.find(". ") {
        Some(end) => flat.get(..=end).unwrap_or(&flat).trim().to_owned(),
        None => flat,
    }
}

/// A JSON Schema fragment as a type a reader can recognise.
///
/// `schemars` renders an `Option<T>` as a union with `null`, so the union is
/// unwrapped: whether an argument may be omitted is the `Required` column's
/// question and answering it twice in different words helps nobody.
fn type_of(schema: &serde_json::Value) -> String {
    if let Some(list) = schema.get("type").and_then(serde_json::Value::as_array) {
        let named: Vec<String> = list
            .iter()
            .filter_map(serde_json::Value::as_str)
            .filter(|t| *t != "null")
            .map(str::to_owned)
            .collect();
        if named.len() == 1 {
            return with_items(schema, named.first().map_or("object", String::as_str));
        }
        if !named.is_empty() {
            return named.join(" or ");
        }
    }
    match schema.get("type").and_then(serde_json::Value::as_str) {
        Some(name) => with_items(schema, name),
        // A `$ref` to a named definition, or an untyped `anyOf`. Both mean the
        // shape is worth reading in the schema itself rather than guessed at.
        None => "object".to_owned(),
    }
}

/// [`type_of`] for an answer field, which may name a definition.
///
/// An `Option` of a named enum is `anyOf: [{$ref}, {type: null}]`, and a
/// plain named enum is a bare `$ref`; both rendered as `object`, so a string
/// code read as a nested shape. The reference is followed one level into the
/// document's `$defs`, and a definition that is a set of string constants is
/// a `string`.
fn answer_type_of(document: &serde_json::Value, property: &serde_json::Value) -> String {
    let target = property
        .get("anyOf")
        .and_then(serde_json::Value::as_array)
        .and_then(|choices| {
            let named: Vec<&serde_json::Value> = choices
                .iter()
                .filter(|choice| choice.get("type") != Some(&serde_json::json!("null")))
                .collect();
            (named.len() == 1).then(|| named[0])
        })
        .unwrap_or(property);
    if target.get("$ref").is_none() {
        return type_of(property);
    }
    let resolved = resolve(document, target);
    let constants = |key: &str| {
        resolved
            .get(key)
            .and_then(serde_json::Value::as_array)
            .is_some_and(|choices| {
                choices.iter().all(|choice| {
                    choice.is_string()
                        || choice
                            .get("const")
                            .is_some_and(serde_json::Value::is_string)
                        || choice.get("enum").is_some()
                })
            })
    };
    if resolved.get("type").is_some() {
        type_of(resolved)
    } else if constants("enum") || constants("oneOf") {
        "string".to_owned()
    } else {
        "object".to_owned()
    }
}

/// Renders `array` as `array of <item>`, which is the part a caller needs.
fn with_items(schema: &serde_json::Value, name: &str) -> String {
    if name != "array" {
        return name.to_owned();
    }
    schema.get("items").map_or_else(
        || "array".to_owned(),
        |items| format!("array of {}", type_of(items)),
    )
}

/// Follows a `$ref` into the document's own `$defs`.
///
/// One level, which is all `schemars` produces for a named type in an untagged
/// enum. A reference that names nothing resolves to itself, so the caller sees
/// a shape with no fields rather than a panic.
fn resolve<'a>(
    document: &'a serde_json::Value,
    shape: &'a serde_json::Value,
) -> &'a serde_json::Value {
    let Some(reference) = shape.get("$ref").and_then(serde_json::Value::as_str) else {
        return shape;
    };
    let Some(name) = reference.strip_prefix("#/$defs/") else {
        return shape;
    };
    document
        .get("$defs")
        .and_then(|defs| defs.get(name))
        .unwrap_or(shape)
}

/// Escapes what a Markdown table cell cannot hold literally.
fn escape(text: &str) -> String {
    text.replace('|', "\\|")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn a_named_string_enum_answer_field_is_a_string() {
        let document = serde_json::json!({
            "$defs": {"ErrorCode": {"type": "string", "enum": ["unreachable"]},
                      "Status": {"oneOf": [{"const": "ok"}, {"const": "failed"}]}},
        });
        let optional =
            serde_json::json!({"anyOf": [{"$ref": "#/$defs/ErrorCode"}, {"type": "null"}]});
        assert_eq!(answer_type_of(&document, &optional), "string");
        let bare = serde_json::json!({"$ref": "#/$defs/Status"});
        assert_eq!(answer_type_of(&document, &bare), "string");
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
            first_sentence("Placement candidates.\nNamed for capacity. Because."),
            "Placement candidates."
        );
    }

    #[test]
    fn an_optional_argument_is_typed_by_what_it_holds() {
        // `schemars` renders `Option<u32>` as a union with null. Printing
        // `integer or null` in the type column would answer the Required
        // column's question a second time, in different words.
        let optional = serde_json::json!({"type": ["integer", "null"]});
        assert_eq!(type_of(&optional), "integer");
        let list = serde_json::json!({"type": "array", "items": {"type": "string"}});
        assert_eq!(type_of(&list), "array of string");
    }
}
