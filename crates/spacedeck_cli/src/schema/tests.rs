//! Tests for the CLI schema contract.

use super::{
    ErrorOutputKind, HumanStreamRole, HumanStreams, LEAVES, OutputException, OutputKind, SCHEMA,
    Schema,
};
use clap::{CommandFactory, Parser as _};
use spacedeck::ops::{FleetErrorKind, JobLookupEvidence, JobLookupFailure};
use std::collections::BTreeSet;

#[test]
fn there_is_one_verb_per_line_of_help() {
    let schema = super::current();
    let mut command = crate::Cli::command();
    command.build();
    let in_help = command
        .get_subcommands()
        .filter(|sub| super::is_documented(sub))
        .count();
    assert_eq!(schema.verbs.len(), in_help);
    assert!(schema.verbs.iter().any(|v| v.name == "schema"));
}

#[test]
fn every_leaf_says_what_it_prints_and_how_to_call_it() {
    // Fail closed: a verb added without a row in `LEAVES` is a verb an
    // agent would have to guess the output of.
    let schema = super::current();
    for verb in schema.leaves() {
        assert!(verb.output.is_some(), "{} has no output kind", verb.name);
        assert!(verb.example.is_some(), "{} has no example", verb.name);
        assert!(
            verb.output
                .as_ref()
                .and_then(|output| output.human)
                .is_some(),
            "{} has no human stream metadata",
            verb.name
        );
    }
    // And no row names a verb that does not exist, which is how a renamed
    // verb keeps a stale example.
    let names: Vec<&str> = schema.leaves().iter().map(|v| v.name.as_str()).collect();
    for (name, _, _, _) in LEAVES {
        assert!(
            names.contains(name),
            "`{name}` is in the table and not the tree"
        );
    }
}

#[test]
fn output_kind_table_is_exhaustive_and_agrees_with_each_verb() {
    let schema = super::current();
    let expected = ["either", "envelope", "json", "ndjson", "none", "text"];
    assert_eq!(
        schema
            .output_kinds
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        expected
    );
    assert!(
        schema
            .output_kinds
            .values()
            .all(|description| !description.meaning.is_empty())
    );
    let mut used = BTreeSet::new();
    for verb in schema.leaves() {
        let output = verb.output.as_ref().unwrap();
        used.insert(output.kind.description().0);
        // What the table says about a kind holds for every verb of it:
        // enveloped and NDJSON verbs name a published shape, the others
        // publish none.
        match output.kind {
            OutputKind::Envelope | OutputKind::Ndjson => {
                let shape = output
                    .shape
                    .as_deref()
                    .unwrap_or_else(|| panic!("{} publishes no shape", verb.name));
                assert!(schema.shapes.contains_key(shape), "{}: {shape}", verb.name);
            }
            OutputKind::Either | OutputKind::Json | OutputKind::Text | OutputKind::None => {
                assert_eq!(output.shape, None, "{}", verb.name);
            }
        }
    }
    assert_eq!(used.into_iter().collect::<Vec<_>>(), expected);
    assert!(schema.shapes.contains_key("stream_event"));
    for kind in ["either", "json"] {
        assert!(
            schema.output_kinds[kind]
                .meaning
                .contains("not published as JSON Schema"),
            "{kind}"
        );
    }
}

#[test]
fn a_schema_document_without_the_output_kind_table_still_reads() {
    let mut value = serde_json::to_value(super::current()).unwrap();
    value.as_object_mut().unwrap().remove("output_kinds");
    let old: Schema = serde_json::from_value(value).unwrap();
    assert!(old.output_kinds.is_empty());
}

#[test]
fn run_plan_documents_visible_argv_and_env_names() {
    let run = super::current()
        .verbs
        .into_iter()
        .find(|verb| verb.name == "run")
        .unwrap();
    let plan = run.arguments.iter().find(|arg| arg.name == "plan").unwrap();
    assert!(plan.help.contains("argv verbatim"));
    assert!(plan.help.contains("visible in the plan and process list"));
    assert!(plan.help.contains("--env NAME"));
    let env = run.arguments.iter().find(|arg| arg.name == "env").unwrap();
    assert_eq!(env.value_names, ["NAME"]);
}

#[test]
fn human_stream_roles_cover_the_non_answer_leaves() {
    let schema = super::current();
    let output = |name: &str| {
        schema
            .leaves()
            .into_iter()
            .find(|verb| verb.name == name)
            .and_then(|verb| verb.output.as_ref())
            .and_then(|output| output.human)
            .unwrap_or_else(|| panic!("{name} has no human stream metadata"))
    };

    assert_eq!(
        output("serve"),
        HumanStreams {
            stdout: HumanStreamRole::None,
            stderr: HumanStreamRole::Narration,
            terminal_on_exec: false,
        }
    );
    assert_eq!(
        output("mcp"),
        HumanStreams {
            stdout: HumanStreamRole::Protocol,
            stderr: HumanStreamRole::Narration,
            terminal_on_exec: false,
        }
    );
    assert_eq!(
        output("tui"),
        HumanStreams {
            stdout: HumanStreamRole::Terminal,
            stderr: HumanStreamRole::Terminal,
            terminal_on_exec: false,
        }
    );
    assert_eq!(
        output("shell"),
        HumanStreams {
            stdout: HumanStreamRole::Terminal,
            stderr: HumanStreamRole::Terminal,
            terminal_on_exec: false,
        }
    );
    assert_eq!(
        output("attach"),
        HumanStreams {
            stdout: HumanStreamRole::Answer,
            stderr: HumanStreamRole::Narration,
            terminal_on_exec: true,
        }
    );
}

#[test]
fn terminal_handoff_condition_is_serialized_from_source_metadata() {
    let schema = super::current();
    let output = |name: &str| {
        schema
            .leaves()
            .into_iter()
            .find(|verb| verb.name == name)
            .and_then(|verb| verb.output.as_ref())
            .and_then(|output| output.human)
            .unwrap_or_else(|| panic!("{name} has no human stream metadata"))
    };

    assert_eq!(
        serde_json::to_value(output("attach")).unwrap()["terminal_on_exec"],
        true
    );
    assert_eq!(
        serde_json::to_value(output("run")).unwrap()["terminal_on_exec"],
        false
    );
    assert_eq!(output("shell").stdout, HumanStreamRole::Terminal);
    assert!(!output("shell").terminal_on_exec);
}

#[test]
fn human_stream_metadata_is_additive_for_older_documents() {
    let mut value = serde_json::to_value(super::current()).unwrap();
    value["verbs"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|verb| verb["name"] == "run")
        .and_then(|verb| verb["output"].as_object_mut())
        .unwrap()
        .remove("human");

    let old: Schema = serde_json::from_value(value).unwrap();
    let run = old
        .leaves()
        .into_iter()
        .find(|verb| verb.name == "run")
        .unwrap();
    assert_eq!(run.output.as_ref().unwrap().human, None);

    let old_streams: HumanStreams = serde_json::from_value(serde_json::json!({
        "stdout": "answer",
        "stderr": "narration"
    }))
    .unwrap();
    assert!(!old_streams.terminal_on_exec);
}

#[test]
fn a_group_has_neither() {
    let schema = super::current();
    let config = schema.verbs.iter().find(|v| v.name == "config").unwrap();
    assert!(config.output.is_none());
    assert!(config.example.is_none());
    assert!(!config.subcommands.is_empty());
    assert_eq!(config.subcommands[0].name, "config check");
}

#[test]
fn every_example_parses() {
    // Same rule `tests/documented_examples.rs` applies to the prose pages:
    // an example is a promise that the line runs.
    for verb in super::current().leaves() {
        let line = verb.example.as_deref().unwrap();
        let words: Vec<&str> = line.split_whitespace().collect();
        crate::Cli::try_parse_from(&words)
            .unwrap_or_else(|e| panic!("{}: `{line}` does not parse: {e}", verb.name));
    }
}

#[test]
fn a_shape_is_named_only_when_it_exists() {
    let schema = super::current();
    for verb in schema.leaves() {
        if let Some(shape) = verb.output.as_ref().and_then(|o| o.shape.as_deref()) {
            assert!(schema.shapes.contains_key(shape), "{}: {shape}", verb.name);
        }
    }
    assert!(schema.shapes["envelope"]["properties"]["results"].is_object());
    assert!(schema.shapes["stream_event"]["oneOf"].is_array());
    assert!(schema.shapes["log_event"]["oneOf"].is_array());
}

#[test]
fn logs_and_tail_name_their_offset_stream_shape() {
    let schema = super::current();
    for name in ["logs", "tail"] {
        let verb = schema
            .leaves()
            .into_iter()
            .find(|v| v.name == name)
            .unwrap();
        let output = verb.output.as_ref().unwrap();
        assert_eq!(output.kind, OutputKind::Ndjson, "{name}");
        assert_eq!(output.shape.as_deref(), Some("log_event"), "{name}");
    }
    let log = &schema.shapes["log_event"];
    let line = log["oneOf"]
        .as_array()
        .unwrap()
        .iter()
        .find(|shape| shape["properties"]["type"]["const"] == "line")
        .unwrap();
    for field in [
        "schema",
        "job_id",
        "host",
        "stream",
        "text",
        "next_offset",
        "generation",
    ] {
        assert!(
            line["required"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v == field),
            "{field}"
        );
    }
    let mode = log["oneOf"]
        .as_array()
        .unwrap()
        .iter()
        .find(|shape| shape["properties"]["type"]["const"] == "log_mode")
        .expect("log follow mode must be declared in the log event shape");
    for field in ["schema", "job_id", "host", "mode"] {
        assert!(
            mode["properties"].get(field).is_some(),
            "log_mode is missing {field}"
        );
    }
}

#[test]
fn gang_watch_schema_describes_its_worker_and_summary_records() {
    let schema = super::current();
    let watch = schema
        .leaves()
        .into_iter()
        .find(|v| v.name == "watch")
        .unwrap();
    assert_eq!(
        watch.output.as_ref().unwrap().shape.as_deref(),
        Some("gang_watch_event")
    );
    let records = schema.shapes["gang_watch_event"]["oneOf"]
        .as_array()
        .unwrap();
    let worker = records
        .iter()
        .find(|record| record["properties"]["type"]["const"] == "worker_exited")
        .unwrap();
    for field in ["gang_id", "job_id", "host", "rank", "status", "policy"] {
        assert!(worker["properties"].get(field).is_some(), "{field}");
    }
    assert!(records.iter().any(|record| {
        record["properties"]["type"]["const"] == "summary"
            && record["properties"].get("outcome").is_some()
    }));
}

#[test]
fn session_peek_and_watch_schema_describe_pane_snapshots() {
    let schema = super::current();
    for name in ["peek", "watch-session"] {
        let command = schema
            .leaves()
            .into_iter()
            .find(|v| v.name == name)
            .unwrap();
        let output = command.output.as_ref().unwrap();
        assert_eq!(output.kind, OutputKind::Ndjson, "{name}");
        assert_eq!(
            output.shape.as_deref(),
            Some("watch_session_event"),
            "{name}"
        );
    }
    let records = schema.shapes["watch_session_event"]["oneOf"]
        .as_array()
        .unwrap();
    let pane = records
        .iter()
        .find(|record| record["properties"]["type"]["const"] == "pane")
        .unwrap();
    for field in ["host", "session", "backend", "text"] {
        assert!(pane["properties"].get(field).is_some(), "{field}");
    }
    assert!(
        records
            .iter()
            .any(|record| { record["properties"]["type"]["const"] == "summary" })
    );
}

#[test]
fn session_summary_schema_exposes_optional_typed_close_metadata() {
    let schema = super::current();
    let shape = &schema.shapes["watch_session_event"];
    let summary = shape["oneOf"]
        .as_array()
        .unwrap()
        .iter()
        .find(|record| record["properties"]["type"]["const"] == "summary")
        .unwrap();
    let properties = summary["properties"].as_object().unwrap();

    for (name, kind) in [("host", "string"), ("retryable", "boolean")] {
        let types = properties[name]["type"].as_array().unwrap();
        assert!(
            types.iter().any(|value| value.as_str() == Some(kind)),
            "{name} must include {kind}"
        );
        assert!(
            types.iter().any(|value| value.as_str() == Some("null")),
            "{name} must remain optional"
        );
    }

    let code = &properties["code"];
    let choices = code["anyOf"].as_array().unwrap();
    assert!(
        choices
            .iter()
            .any(|choice| choice["type"].as_str() == Some("null")),
        "code must remain optional"
    );
    let reference = choices
        .iter()
        .find_map(|choice| choice["$ref"].as_str())
        .unwrap();
    let definition_name = reference.strip_prefix("#/$defs/").unwrap();
    let definition = &shape["$defs"][definition_name];
    assert!(
        definition["type"] == "string"
            || definition["oneOf"].as_array().is_some_and(|choices| {
                choices.iter().all(|choice| {
                    choice["const"].as_str().is_some() && choice["type"].as_str() == Some("string")
                })
            }),
        "code must reference a string enum"
    );

    let required = summary["required"].as_array().unwrap();
    assert_eq!(required.len(), 3);
    for name in ["type", "schema", "ok"] {
        assert!(required.iter().any(|value| value == name), "{name}");
    }
}

/// A failed stream's closing `summary` carries the failure's class:
/// the run stream and the gang watch declare the same optional
/// `error`, `code`, `host` and `retryable` the session watch does, and
/// a run stream's `host_done` declares the row's `retryable`.
#[test]
fn failed_stream_summaries_declare_the_optional_failure_class() {
    let schema = super::current();
    let record = |shape: &str, kind: &str| {
        schema.shapes[shape]["oneOf"]
            .as_array()
            .unwrap()
            .iter()
            .find(|record| record["properties"]["type"]["const"] == kind)
            .unwrap_or_else(|| panic!("{shape} has no {kind} record"))
            .clone()
    };
    let optional = |record: &serde_json::Value, name: &str| {
        let property = &record["properties"][name];
        let spelled = property.to_string();
        assert!(
            spelled.contains("null"),
            "{name} must stay optional: {spelled}"
        );
        let required = record["required"].as_array().unwrap();
        assert!(
            !required.iter().any(|value| value == name),
            "{name} is required"
        );
    };
    for shape in ["stream_event", "gang_watch_event"] {
        let summary = record(shape, "summary");
        for name in ["error", "code", "host", "retryable"] {
            optional(&summary, name);
        }
        let code = summary["properties"]["code"].to_string();
        assert!(code.contains("#/$defs/ErrorCode"), "{shape}: {code}");
    }
    optional(&record("stream_event", "host_done"), "retryable");
}

#[test]
fn raw_schema_and_parse_error_exceptions_are_declared() {
    let schema = super::current();
    let schema_verb = schema
        .leaves()
        .into_iter()
        .find(|v| v.name == "schema")
        .unwrap();
    assert_eq!(
        schema_verb.output.as_ref().unwrap().exception,
        Some(OutputException::RawSchema)
    );
    assert_eq!(schema.errors.before_dispatch, ErrorOutputKind::TextStderr);
    assert_eq!(schema.errors.text, ErrorOutputKind::TextStderr);
    assert_eq!(schema.errors.json, ErrorOutputKind::JsonEnvelope);
}

#[test]
fn the_exit_table_matches_the_contract() {
    let schema = super::current();
    let codes: Vec<i32> = schema.exit_codes.iter().map(|e| e.code).collect();
    assert_eq!(codes, vec![0, 1, 2, 3, 4]);
}

#[test]
fn a_positional_and_a_flag_are_told_apart() {
    let schema = super::current();
    let run = schema.verbs.iter().find(|v| v.name == "run").unwrap();
    let argv = run.arguments.iter().find(|a| a.name == "argv").unwrap();
    assert!(argv.positional && argv.variadic && argv.takes_value);
    let stream = run.arguments.iter().find(|a| a.name == "stream").unwrap();
    assert!(!stream.positional && !stream.takes_value);
    assert_eq!(stream.long.as_deref(), Some("stream"));
    let status = schema.verbs.iter().find(|v| v.name == "status").unwrap();
    let on = status
        .arguments
        .iter()
        .find(|a| a.name == "on_flag")
        .unwrap();
    assert_eq!(on.defaults, vec!["@all".to_owned()]);
}

#[test]
fn the_error_shape_names_every_optional_field_a_failure_can_carry() {
    // A failed `--json` verb adds the class (`code`, `host`,
    // `retryable`), and a failed drain's closing record adds its
    // lineage and placement facts. A reader validating against the
    // published shape met all of them as undocumented keys.
    let schema = super::current();
    let shape = &schema.shapes["error"];
    let properties = shape["properties"].as_object().unwrap();
    for (name, kind) in [
        ("host", "string"),
        ("retryable", "boolean"),
        ("type", "string"),
        ("placed_before_failure", "boolean"),
        ("indeterminate", "boolean"),
        ("run_id", "string"),
        ("kind", "string"),
        ("lookup", "object"),
    ] {
        let property = properties
            .get(name)
            .unwrap_or_else(|| panic!("error shape is missing {name}: {shape}"));
        assert_eq!(property["type"], kind, "{name}: {property}");
    }
    // `code` is the closed `ErrorCode` set, every wire value of it.
    let codes: Vec<&str> = properties["code"]["oneOf"]
        .as_array()
        .unwrap_or_else(|| panic!("code is an enumeration: {shape}"))
        .iter()
        .filter_map(|choice| choice["const"].as_str())
        .collect();
    for code in ["unknown_host", "plan_required", "unreachable", "internal"] {
        assert!(codes.contains(&code), "{code} missing from {codes:?}");
    }
    // Additive: none of them became required, and the shape stays open.
    assert_eq!(
        shape["required"],
        serde_json::json!(["schema", "ok", "command", "error"])
    );
    assert!(shape.get("additionalProperties").is_none(), "{shape}");
}

#[test]
fn lookup_error_schema_properties_match_serialized_evidence() {
    let evidence = JobLookupEvidence {
        queried: 1,
        answered: 0,
        failed: 1,
        failures: vec![JobLookupFailure {
            host: "builder".to_owned(),
            kind: FleetErrorKind::Transport,
            retryable: true,
            message: "connection timed out".to_owned(),
            truncated: false,
        }],
        omitted_failures: 0,
    };
    let serialized = serde_json::to_value(evidence).unwrap();
    let schema = super::current();
    let lookup = &schema.shapes["error"]["properties"]["lookup"];
    let evidence_properties = serialized.as_object().unwrap();
    let schema_properties = lookup["properties"].as_object().unwrap();
    let mut evidence_names: Vec<_> = evidence_properties.keys().collect();
    let mut schema_names: Vec<_> = schema_properties.keys().collect();
    evidence_names.sort();
    schema_names.sort();
    assert_eq!(schema_names, evidence_names);

    let serialized_failure = &serialized["failures"][0];
    let failure_properties = lookup["properties"]["failures"]["items"]["properties"]
        .as_object()
        .unwrap();
    let mut failure_names: Vec<_> = serialized_failure.as_object().unwrap().keys().collect();
    let mut failure_schema_names: Vec<_> = failure_properties.keys().collect();
    failure_names.sort();
    failure_schema_names.sort();
    assert_eq!(failure_schema_names, failure_names);
}

#[test]
fn the_document_is_deterministic() {
    let a = serde_json::to_string(&super::current()).unwrap();
    let b = serde_json::to_string(&super::current()).unwrap();
    assert_eq!(a, b);
    assert!(a.starts_with(&format!("{{\"schema\":\"{SCHEMA}\"")));
}
