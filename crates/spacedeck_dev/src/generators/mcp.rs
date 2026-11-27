//! Generate `docs/reference/mcp.md` from the server's `tools/list` manifest.
//! Tool descriptions come from their doc comments and argument shapes from
//! `schemars`, so the reference follows the contract clients validate.

use std::fmt::Write as _;

use crate::error::{Error, Result};
use crate::generated_doc::GeneratedDoc;
use rmcp::model::Tool;
use spacedeck_server::mcp;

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
        let mut tools = mcp::tool_manifest();
        if tools.is_empty() {
            return Err(Error::unclassifiable(
                GENERATOR,
                "the tool router advertises nothing, which cannot be right".to_owned(),
            ));
        }
        // Keep the index stable across router reorderings.
        tools.sort_by(|a, b| a.name.cmp(&b.name));
        let mut out = String::new();
        let mut shared_preview = None;
        render_index(&mut out, &tools);
        for tool in &tools {
            render_tool(&mut out, tool, &mut shared_preview)?;
        }
        render_shared_preview(&mut out, shared_preview.as_deref());
        render_prompts(&mut out)?;
        render_resources(&mut out)?;
        Ok(out)
    }
}

/// List the prompts clients discover via `prompts/list`.
fn render_prompts(out: &mut String) -> Result<()> {
    let prompts = mcp::prompt_manifest();
    if prompts.is_empty() {
        return Err(Error::unclassifiable(
            GENERATOR,
            "the face advertises no prompts, which cannot be right".to_owned(),
        ));
    }
    let _ = writeln!(out, "## The prompts\n");
    let _ = writeln!(
        out,
        "List prompts with `prompts/list`. Read their instructions with `prompts/get`.\n"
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
    let resources = mcp::resource_manifest();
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

    let templates = mcp::template_manifest();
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
Every refusal has a code from `errors.md`. Invalid arguments (missing, misspelled or wrong-type \
fields) return a tool result with `isError: true`, text beginning `invalid_arguments: ` and no \
`structuredContent`, since an invalid call cannot produce a valid result under the tool's \
`outputSchema`. Other refusals are JSON-RPC errors; `data.code` names the cause. Host failures \
include `host` and `retryable`. If `job_status` or `list_sessions` reaches no host, \
its `isError` result carries the listing with `ok: false` and `code: \"unreachable\"`. Partial \
listings have `ok: false` without a code and are not errors.\n\n\
## Large answers\n\n\
A result over 15 MiB of serialized JSON keeps its `structuredContent` and replaces the duplicate \
text with `{\"notice\":\"text_omitted\",\"read\":\"structuredContent\",\"result_bytes\":N,\"limit_bytes\":15728640}`. \
If the message still exceeds the SDK's 16 MiB limit, narrow the host set or submit a job and \
read its log by offset. Text-only results keep their text.\n\n\
## Browser origins over HTTP\n\n\
The `/mcp` mount checks `Origin` before the token. Requests without `Origin` are admitted. \
A browser page is admitted when its origin matches the request address (`Origin: \
https://deck.example` with `Host: deck.example`); behind a proxy that rewrites `Host`, declare \
the page's origin with `serve --mcp-origin <ORIGIN>`. Other origins, including `null`, get 403 \
`refused` with the origin in the message. Every request still needs the bearer token.\n";

/// The table of contents, which is also the answer to "what can this thing do".
fn render_index(out: &mut String, tools: &[Tool]) {
    let _ = writeln!(out, "{REFUSALS}");
    let _ = writeln!(out, "## The tools\n");
    let _ = writeln!(out, "| Tool | Access |");
    let _ = writeln!(out, "|------|--------|");
    for tool in tools {
        let _ = writeln!(
            out,
            "| [`{name}`](#{name}) | {} |",
            if read_only(tool) {
                "read-only"
            } else {
                "mutating"
            },
            name = tool.name,
        );
    }
    out.push('\n');
}

/// One tool: its prose, then a row per argument.
fn render_tool(out: &mut String, tool: &Tool, shared_preview: &mut Option<String>) -> Result<()> {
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
        render_answer(out, tool, shared_preview)?;
        return Ok(());
    };

    // An argument may name a definition in the schema's own `$defs`.
    let document = tool.input_schema.as_ref();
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
            escape(&named_type_of(document, schema)),
            if required.contains(&name.as_str()) {
                "yes"
            } else {
                "no"
            },
            escape(&doc.replace('\n', " ")),
        );
    }
    out.push('\n');
    render_answer(out, tool, shared_preview)?;
    Ok(())
}

/// Document the preview fields shared by the listed tools.
fn render_shared_preview(out: &mut String, table: Option<&str>) {
    if let Some(table) = table {
        let _ = writeln!(out, "## Confirmation preview\n");
        let _ = writeln!(
            out,
            "Confirm by resending the same request with its `plan_token`.\n"
        );
        out.push_str(table);
    }
}

/// Document each response listed in the tool's output schema.
fn render_answer(out: &mut String, tool: &Tool, shared_preview: &mut Option<String>) -> Result<()> {
    let Some(schema) = tool.output_schema.as_deref() else {
        return Err(Error::unclassifiable(
            GENERATOR,
            format!(
                "tool {} publishes no output schema, so a client cannot know what it answers",
                tool.name
            ),
        ));
    };
    let shapes = schema.get("anyOf").and_then(serde_json::Value::as_array);

    let mut rendered = 0usize;
    let mut body = String::new();
    if let Some(shapes) = shapes {
        for shape in shapes {
            rendered += render_variant(&mut body, schema, shape, &tool.name, shared_preview)?;
        }
    } else {
        let referenced = schema
            .get("$ref")
            .and_then(serde_json::Value::as_str)
            .and_then(|reference| resolve_reference(schema, reference));
        let properties = if let Some(resolved) = referenced {
            resolved
                .get("properties")
                .and_then(serde_json::Value::as_object)
        } else {
            schema
                .get("properties")
                .and_then(serde_json::Value::as_object)
        };
        if let Some(properties) = properties {
            rendered += render_answer_fields(&mut body, schema, properties, &tool.name)?;
        }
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
        let _ = writeln!(out, "**Possible responses**\n");
    } else {
        let _ = writeln!(out, "**Response**\n");
    }
    out.push_str(&body);
    Ok(())
}

/// Link to the first preview table when this tool documents the same fields.
fn render_variant(
    out: &mut String,
    document: &serde_json::Map<String, serde_json::Value>,
    shape: &serde_json::Value,
    tool: &str,
    shared_preview: &mut Option<String>,
) -> Result<usize> {
    let Some(fields) = resolve(document, shape)
        .get("properties")
        .and_then(serde_json::Value::as_object)
    else {
        return Ok(0);
    };
    let reference = shape.get("$ref").and_then(serde_json::Value::as_str);
    if reference != Some("#/$defs/PlanRequired") || fields.is_empty() {
        return render_answer_fields(out, document, fields, tool);
    }

    let mut table = String::new();
    let count = render_answer_fields(&mut table, document, fields, tool)?;
    if *shared_preview.get_or_insert_with(|| table.clone()) == table {
        out.push_str("[Confirmation preview](#confirmation-preview)\n\n");
    } else {
        out.push_str(&table);
    }
    Ok(count)
}

/// Writes one answer shape's documented fields and returns whether it rendered.
fn render_answer_fields(
    out: &mut String,
    document: &serde_json::Map<String, serde_json::Value>,
    properties: &serde_json::Map<String, serde_json::Value>,
    tool: &str,
) -> Result<usize> {
    if properties.is_empty() {
        return Ok(0);
    }
    let _ = writeln!(out, "| Field | Type | What it holds |");
    let _ = writeln!(out, "|-------|------|---------------|");
    for (name, property) in properties {
        let doc = property
            .get("description")
            .and_then(serde_json::Value::as_str)
            .filter(|description| !description.trim().is_empty())
            .ok_or_else(|| {
                Error::unclassifiable(
                    GENERATOR,
                    format!("tool {tool}'s answer field {name} has no description"),
                )
            })?;
        let _ = writeln!(
            out,
            "| `{name}` | `{}` | {} |",
            escape(&named_type_of(document, property)),
            escape(&doc.split_whitespace().collect::<Vec<_>>().join(" ")),
        );
    }
    out.push('\n');
    Ok(1)
}

/// Whether the tool declares itself read-only.
///
/// Absent annotations mean mutating: an unannotated tool is one nobody has
/// classified, and calling that read-only is the wrong way to be wrong.
fn read_only(tool: &Tool) -> bool {
    tool.annotations
        .as_ref()
        .and_then(|a| a.read_only_hint)
        .unwrap_or(false)
}

fn description(tool: &Tool) -> &str {
    tool.description.as_deref().unwrap_or_default().trim()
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

/// [`type_of`] for an argument or an answer field, which may name a
/// definition.
///
/// An `Option` of a named enum is `anyOf: [{$ref}, {type: null}]`, and a
/// plain named enum is a bare `$ref`; both rendered as `object`, so a string
/// code read as a nested shape. The reference is followed one level into the
/// document's `$defs`, and a definition that is a set of string constants is
/// a `string`.
fn named_type_of(
    document: &serde_json::Map<String, serde_json::Value>,
    property: &serde_json::Value,
) -> String {
    let target = property
        .get("anyOf")
        .and_then(serde_json::Value::as_array)
        .and_then(|choices| {
            let named: Vec<&serde_json::Value> = choices
                .iter()
                .filter(|choice| choice.get("type") != Some(&serde_json::json!("null")))
                .collect();
            let [only] = named.as_slice() else {
                return None;
            };
            Some(*only)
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
    document: &'a serde_json::Map<String, serde_json::Value>,
    shape: &'a serde_json::Value,
) -> &'a serde_json::Value {
    let Some(reference) = shape.get("$ref").and_then(serde_json::Value::as_str) else {
        return shape;
    };
    resolve_reference(document, reference).unwrap_or(shape)
}

/// Resolves a `$defs` reference without constructing an owned schema document.
fn resolve_reference<'a>(
    document: &'a serde_json::Map<String, serde_json::Value>,
    reference: &str,
) -> Option<&'a serde_json::Value> {
    let name = reference.strip_prefix("#/$defs/")?;
    document.get("$defs").and_then(|defs| defs.get(name))
}

/// Escapes what a Markdown table cell cannot hold literally.
fn escape(text: &str) -> String {
    text.replace('|', "\\|")
}

#[cfg(test)]
mod tests;
