//! `spacedeck schema`: the command line, described by the command line.
//!
//! One JSON document that says what the binary accepts and what it answers:
//! every verb with its arguments, flags, defaults and possible values; which of
//! the two machine-readable shapes each verb emits and the JSON Schema of
//! those shapes; the exit-code contract; and one example per verb. Everything
//! structural comes from the same [`clap::Command`] the binary parses with, and
//! the shapes come from the contract types through `schemars`, so the document
//! cannot drift from the tool — the two things an agent would otherwise learn
//! by reading `--help` and guessing.
//!
//! The document is also what `docs/reference/cli.md` is rendered from, which
//! is what makes it one source rather than a second: the page is a view of
//! this, and `cargo dev generate-all --mode check` fails when the page and the
//! code disagree.
//!
//! Two curated tables live here, and both are fail-closed by test: the output
//! kind of every leaf verb and its example. Neither can be read out of clap,
//! because what a verb prints is a property of its implementation and not of
//! its arguments; a verb that is added without a row in each stops the build
//! rather than appearing on the page with a blank.

use std::collections::BTreeMap;

use clap::{Arg, Command, CommandFactory as _};
use serde::{Deserialize, Serialize};
use spacedeck::contract::{Envelope, ExitCode, StreamEvent, SCHEMA};

/// The synthesised subcommand clap adds, which is not one of spacedeck's.
const SYNTHETIC_SUBCOMMAND: &str = "help";

/// The whole document.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Schema {
    /// Schema identifier; always [`SCHEMA`] within v1.
    pub schema: String,
    /// The binary's version.
    pub version: String,
    /// The binary's name.
    pub binary: String,
    /// The options every verb accepts.
    pub global_options: Vec<Argument>,
    /// Every top-level verb, in `--help` order.
    pub verbs: Vec<Verb>,
    /// The process exit codes, which classify spacedeck's outcome and never
    /// the payload's.
    pub exit_codes: Vec<ExitCodeEntry>,
    /// JSON Schema for each shape a verb's `output.shape` names.
    pub shapes: BTreeMap<String, serde_json::Value>,
}

/// One verb, or one subcommand of one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Verb {
    /// The verb's name on the line, such as `run` or `config check`.
    pub name: String,
    /// What it does, in one line.
    pub summary: String,
    /// What it does, at length.
    pub about: String,
    /// The usage line, as `--help` prints it.
    pub usage: String,
    /// Other spellings `--help` shows.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    /// Its arguments and flags.
    pub arguments: Vec<Argument>,
    /// Its subcommands, for a verb that is a group.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subcommands: Vec<Verb>,
    /// What it prints on stdout. Absent on a group, which prints nothing itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Output>,
    /// One line a reader could type. Absent on a group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub example: Option<String>,
}

/// One argument or flag.
// Four bools, each a fact clap reports separately and each one an agent tests
// on its own; two-variant enums would rename the same facts.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Argument {
    /// clap's id for it.
    pub name: String,
    /// The `--long` spelling, without the dashes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub long: Option<String>,
    /// The `-s` spelling, without the dash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub short: Option<char>,
    /// Whether it is positional.
    pub positional: bool,
    /// Whether it takes a value.
    pub takes_value: bool,
    /// Whether it may be repeated, or takes several values.
    pub variadic: bool,
    /// The value names `--help` shows.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub value_names: Vec<String>,
    /// Whether the line is refused without it.
    pub required: bool,
    /// What it means when absent.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub defaults: Vec<String>,
    /// The values it accepts, when the set is closed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub possible_values: Vec<String>,
    /// The help text.
    pub help: String,
}

/// What a verb prints on stdout.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct Output {
    /// Which of the shapes.
    pub kind: OutputKind,
    /// The key in [`Schema::shapes`] that holds the JSON Schema, when one
    /// describes the whole of what is printed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shape: Option<String>,
}

/// The kinds of stdout a verb has.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputKind {
    /// One result envelope under `--json`.
    Envelope,
    /// One NDJSON stream of events, whether or not `--json` was passed.
    Ndjson,
    /// The envelope, or the stream when the verb has something to report while
    /// it works: `run --stream`, `status --watch`, a `submit` that places jobs.
    Either,
    /// A JSON object under `--json` that always carries `schema`, `ok` and
    /// `command` and otherwise has fields of its own; a failure is the same
    /// object with `error` in place of the findings.
    Json,
    /// Text that is not for a machine: a completion script, an attach line.
    Text,
    /// Nothing on stdout: the verb opens a terminal, a protocol channel or a
    /// listener, and `--json` does not apply.
    None,
}

/// One process exit code.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExitCodeEntry {
    /// The number.
    pub code: i32,
    /// Its name.
    pub name: String,
    /// What it classifies.
    pub meaning: String,
}

/// What each leaf verb prints, and one line that runs it.
///
/// The table is keyed by the full verb name. A verb missing from it fails
/// [`current`]'s tests, which is how a new verb is made to say what it prints.
const LEAVES: &[(&str, OutputKind, &str)] = &[
    (
        "status",
        OutputKind::Either,
        "spacedeck status @work --json",
    ),
    ("gpus", OutputKind::Either, "spacedeck gpus --free --json"),
    ("run", OutputKind::Either, "spacedeck run @work uptime"),
    (
        "ping",
        OutputKind::Envelope,
        "spacedeck ping @all --accept-new",
    ),
    (
        "submit",
        OutputKind::Either,
        "spacedeck submit sweep.toml --token my-unique-token",
    ),
    ("jobs", OutputKind::Json, "spacedeck jobs --json"),
    ("job", OutputKind::Json, "spacedeck job <id> --json"),
    (
        "logs",
        OutputKind::Json,
        "spacedeck logs <id> --offset 0 --json",
    ),
    ("tail", OutputKind::Ndjson, "spacedeck tail <id>"),
    ("cancel", OutputKind::Json, "spacedeck cancel <id>"),
    (
        "sync",
        OutputKind::Either,
        "spacedeck sync checkpoints --plan",
    ),
    (
        "copy",
        OutputKind::Either,
        "spacedeck copy @queues ~/models/policy.safetensors ~/models",
    ),
    (
        "fetch",
        OutputKind::Either,
        "spacedeck fetch @work ~/runs ~/fleet/runs/{host}",
    ),
    (
        "resume",
        OutputKind::Either,
        "spacedeck resume <manifest-id>",
    ),
    ("mcp", OutputKind::None, "spacedeck mcp --stdio"),
    ("tui", OutputKind::None, "spacedeck tui"),
    (
        "serve",
        OutputKind::None,
        "spacedeck serve --addr 127.0.0.1:7878",
    ),
    ("watch", OutputKind::Ndjson, "spacedeck watch <gang-id>"),
    (
        "sessions",
        OutputKind::Json,
        "spacedeck sessions @work --json",
    ),
    ("peek", OutputKind::Json, "spacedeck peek <host> --json"),
    (
        "watch-session",
        OutputKind::Ndjson,
        "spacedeck watch-session <host>",
    ),
    ("attach", OutputKind::Text, "spacedeck attach <host>"),
    ("shell", OutputKind::None, "spacedeck shell edge"),
    (
        "history",
        OutputKind::Json,
        "spacedeck history --limit 10 --json",
    ),
    (
        "usage",
        OutputKind::Json,
        "spacedeck usage --days 30 --json",
    ),
    (
        "ledger",
        OutputKind::Json,
        "spacedeck ledger --by host --json",
    ),
    ("doctor", OutputKind::Json, "spacedeck doctor --no-probe"),
    (
        "wake",
        OutputKind::Json,
        "spacedeck wake relay01 --via edge",
    ),
    ("schema", OutputKind::Json, "spacedeck schema"),
    (
        "config check",
        OutputKind::Json,
        "spacedeck config check --no-probe",
    ),
    (
        "config sets",
        OutputKind::Json,
        "spacedeck config sets --json",
    ),
    (
        "config profiles",
        OutputKind::Text,
        "spacedeck config profiles",
    ),
    (
        "config hosts",
        OutputKind::Json,
        "spacedeck config hosts @work --json",
    ),
    (
        "config print",
        OutputKind::Json,
        "spacedeck config print --json",
    ),
    (
        "config init",
        OutputKind::Json,
        "spacedeck config init --write",
    ),
    (
        "plans list",
        OutputKind::Json,
        "spacedeck plans list --json",
    ),
    (
        "plans revoke",
        OutputKind::Json,
        "spacedeck plans revoke <token>",
    ),
    (
        "completions",
        OutputKind::Text,
        "spacedeck completions fish",
    ),
];

impl OutputKind {
    /// The key in [`Schema::shapes`] describing the whole of what is printed.
    fn shape(self) -> Option<String> {
        match self {
            Self::Envelope => Some("envelope".to_owned()),
            Self::Ndjson => Some("stream_event".to_owned()),
            Self::Either | Self::Json | Self::Text | Self::None => Option::None,
        }
    }
}

/// The document for the binary as built.
///
/// Walks the real command line, so a flag appears because clap knows it and
/// never because someone remembered it. Deterministic: two calls agree byte for
/// byte, which is what lets a documentation page be a rendering of it.
#[must_use]
pub fn current() -> Schema {
    let mut command = crate::Cli::command();
    // Populates the synthesised `--help`/`--version` arguments, the subcommand
    // display names and the usage strings. Without it the getters describe a
    // half-built command.
    command.build();

    let global_options = command
        .get_arguments()
        .filter(|arg| !arg.is_hide_set())
        .map(argument)
        .collect();
    let verbs = children(&mut command, "");

    let mut shapes = BTreeMap::new();
    shapes.insert(
        "envelope".to_owned(),
        schemars::schema_for!(Envelope).to_value(),
    );
    shapes.insert(
        "stream_event".to_owned(),
        schemars::schema_for!(StreamEvent).to_value(),
    );
    shapes.insert("error".to_owned(), error_shape());

    Schema {
        schema: SCHEMA.to_owned(),
        version: spacedeck::VERSION.to_owned(),
        binary: "spacedeck".to_owned(),
        global_options,
        verbs,
        exit_codes: ExitCode::ALL
            .iter()
            .map(|code| ExitCodeEntry {
                code: i32::from(*code),
                name: code.name().to_owned(),
                meaning: code.meaning().to_owned(),
            })
            .collect(),
        shapes,
    }
}

/// The failure object, which every `--json` verb answers with in place of its
/// findings: the envelope with the results missing, never a bare message.
fn error_shape() -> serde_json::Value {
    serde_json::json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "Error",
        "description": "What a --json verb prints when it could not answer: the same `schema`, `ok` and `command` keys as its envelope, `ok` false, and the reason. The exit code says which class of failure it was.",
        "type": "object",
        "properties": {
            "schema": { "type": "string", "const": SCHEMA },
            "ok": { "type": "boolean", "const": false },
            "command": { "type": "string" },
            "error": { "type": "string" }
        },
        "required": ["schema", "ok", "command", "error"]
    })
}

/// Whether a command is part of spacedeck's surface.
fn is_documented(command: &Command) -> bool {
    !command.is_hide_set() && command.get_name() != SYNTHETIC_SUBCOMMAND
}

/// The documented subcommands of `command`, each fully described.
fn children(command: &mut Command, ancestry: &str) -> Vec<Verb> {
    let names: Vec<String> = command
        .get_subcommands()
        .filter(|sub| is_documented(sub))
        .map(|sub| sub.get_name().to_owned())
        .collect();
    names
        .into_iter()
        .filter_map(|name| {
            let sub = command.find_subcommand_mut(&name)?;
            Some(verb(sub, ancestry))
        })
        .collect()
}

/// One command's description, then its subcommands'.
fn verb(command: &mut Command, ancestry: &str) -> Verb {
    let name = command.get_name().to_owned();
    let full_name = if ancestry.is_empty() {
        name
    } else {
        format!("{ancestry} {name}")
    };
    let summary = command
        .get_about()
        .map(ToString::to_string)
        .unwrap_or_default();
    let about = command
        .get_long_about()
        .or_else(|| command.get_about())
        .map(ToString::to_string)
        .unwrap_or_default();
    let aliases: Vec<String> = command
        .get_visible_aliases()
        .map(ToOwned::to_owned)
        .collect();
    let arguments: Vec<Argument> = command
        .get_arguments()
        .filter(|arg| !arg.is_hide_set())
        .map(argument)
        .collect();
    let usage = command.render_usage().to_string();
    let usage = usage
        .strip_prefix("Usage: ")
        .unwrap_or(&usage)
        .trim()
        .to_owned();
    let subcommands = children(command, &full_name);
    let leaf = LEAVES.iter().find(|(name, _, _)| *name == full_name);
    Verb {
        output: leaf.map(|(_, kind, _)| Output {
            kind: *kind,
            shape: kind.shape(),
        }),
        example: leaf.map(|(_, _, example)| (*example).to_owned()),
        name: full_name,
        summary,
        about,
        usage,
        aliases,
        arguments,
        subcommands,
    }
}

/// One argument, read off clap.
fn argument(arg: &Arg) -> Argument {
    let positional = arg.get_long().is_none() && arg.get_short().is_none();
    let takes_value = arg.get_action().takes_values();
    let variadic = matches!(arg.get_num_args(), Some(range) if range.max_values() > 1)
        || matches!(
            arg.get_action(),
            clap::ArgAction::Append | clap::ArgAction::Count
        );
    Argument {
        name: arg.get_id().to_string(),
        long: arg.get_long().map(ToOwned::to_owned),
        short: arg.get_short(),
        positional,
        takes_value,
        variadic,
        value_names: if takes_value {
            arg.get_value_names()
                .map(|names| names.iter().map(ToString::to_string).collect())
                .unwrap_or_default()
        } else {
            Vec::new()
        },
        required: arg.is_required_set(),
        defaults: arg
            .get_default_values()
            .iter()
            .map(|value| value.to_string_lossy().into_owned())
            .collect(),
        possible_values: arg
            .get_possible_values()
            .iter()
            .filter(|value| !value.is_hide_set())
            .map(|value| value.get_name().to_owned())
            .collect(),
        help: arg
            .get_long_help()
            .or_else(|| arg.get_help())
            .map(ToString::to_string)
            .unwrap_or_default(),
    }
}

impl Schema {
    /// Every leaf verb — one that runs rather than groups — in `--help` order.
    #[must_use]
    pub fn leaves(&self) -> Vec<&Verb> {
        fn walk<'a>(verbs: &'a [Verb], out: &mut Vec<&'a Verb>) {
            for verb in verbs {
                if verb.subcommands.is_empty() {
                    out.push(verb);
                } else {
                    walk(&verb.subcommands, out);
                }
            }
        }
        let mut out = Vec::new();
        walk(&self.verbs, &mut out);
        out
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use clap::Parser as _;

    #[test]
    fn there_is_one_verb_per_line_of_help() {
        let schema = current();
        let mut command = crate::Cli::command();
        command.build();
        let in_help = command
            .get_subcommands()
            .filter(|sub| is_documented(sub))
            .count();
        assert_eq!(schema.verbs.len(), in_help);
        assert!(schema.verbs.iter().any(|v| v.name == "schema"));
    }

    #[test]
    fn every_leaf_says_what_it_prints_and_how_to_call_it() {
        // Fail closed: a verb added without a row in `LEAVES` is a verb an
        // agent would have to guess the output of.
        let schema = current();
        for verb in schema.leaves() {
            assert!(verb.output.is_some(), "{} has no output kind", verb.name);
            assert!(verb.example.is_some(), "{} has no example", verb.name);
        }
        // And no row names a verb that does not exist, which is how a renamed
        // verb keeps a stale example.
        let names: Vec<&str> = schema.leaves().iter().map(|v| v.name.as_str()).collect();
        for (name, _, _) in LEAVES {
            assert!(
                names.contains(name),
                "`{name}` is in the table and not the tree"
            );
        }
    }

    #[test]
    fn a_group_has_neither() {
        let schema = current();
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
        for verb in current().leaves() {
            let line = verb.example.as_deref().unwrap();
            let words: Vec<&str> = line.split_whitespace().collect();
            crate::Cli::try_parse_from(&words)
                .unwrap_or_else(|e| panic!("{}: `{line}` does not parse: {e}", verb.name));
        }
    }

    #[test]
    fn a_shape_is_named_only_when_it_exists() {
        let schema = current();
        for verb in schema.leaves() {
            if let Some(shape) = verb.output.as_ref().and_then(|o| o.shape.as_deref()) {
                assert!(schema.shapes.contains_key(shape), "{}: {shape}", verb.name);
            }
        }
        assert!(schema.shapes["envelope"]["properties"]["results"].is_object());
        assert!(schema.shapes["stream_event"]["oneOf"].is_array());
    }

    #[test]
    fn the_exit_table_matches_the_contract() {
        let schema = current();
        let codes: Vec<i32> = schema.exit_codes.iter().map(|e| e.code).collect();
        assert_eq!(codes, vec![0, 1, 2, 3, 4]);
    }

    #[test]
    fn a_positional_and_a_flag_are_told_apart() {
        let schema = current();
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
    fn the_document_is_deterministic() {
        let a = serde_json::to_string(&current()).unwrap();
        let b = serde_json::to_string(&current()).unwrap();
        assert_eq!(a, b);
        assert!(a.starts_with(&format!("{{\"schema\":\"{SCHEMA}\"")));
    }
}
