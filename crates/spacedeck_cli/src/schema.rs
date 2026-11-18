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
use spacedeck::contract::{Envelope, ExitCode, SCHEMA, StreamEvent};

use crate::job_cmds::GangWatchEvent;
use crate::output::LogEvent;
use crate::session_cmds::WatchSessionEvent;
use clap::ArgAction;
use spacedeck::contract::ErrorCode;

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
    /// What each output kind a verb names means, and its shared shape where
    /// one is published. Added after the first schema version, so a document
    /// without it still reads.
    #[serde(default)]
    pub output_kinds: BTreeMap<String, OutputKindDescription>,
    /// The process exit codes, which classify spacedeck's outcome and never
    /// the payload's.
    pub exit_codes: Vec<ExitCodeEntry>,
    /// How parse-time and dispatch-time failures are written.
    pub errors: ErrorContract,
    /// JSON Schema for each shape a verb's `output.shape` names.
    pub shapes: BTreeMap<String, serde_json::Value>,
}

/// Failure output that applies before a verb can run and after it dispatches.
///
/// Clap owns parse-time failures, so `--json` cannot change them: clap writes
/// its diagnostic to stderr before `run_command` sees a [`crate::Cli`]. Once a
/// command has dispatched, the CLI uses its normal text diagnostic or JSON
/// error object. Keeping both cases here prevents the schema from promising a
/// JSON object for a malformed invocation that can never reach dispatch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorContract {
    /// Output from clap for malformed arguments and unknown commands.
    pub before_dispatch: ErrorOutputKind,
    /// Output for a dispatched error without `--json`.
    pub text: ErrorOutputKind,
    /// Output for a dispatched error with `--json`.
    pub json: ErrorOutputKind,
}

/// The stream on which a failure is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorOutputKind {
    /// Human-readable clap or CLI text on stderr.
    TextStderr,
    /// The v1 error object on stdout.
    JsonEnvelope,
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
    /// A truthful qualification for an otherwise generic output kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exception: Option<OutputException>,
    /// Where the human form writes its two streams. Older schema documents may
    /// omit this additive field; the reference generator rejects that omission
    /// so a published page never has to guess.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub human: Option<HumanStreams>,
}

/// The role a human-facing output stream has.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HumanStreamRole {
    /// A query result or payload a caller asked for.
    Answer,
    /// Progress, waiting messages and diagnostics for a person.
    Narration,
    /// A machine protocol owned by the command.
    Protocol,
    /// An interactive client owns the terminal.
    Terminal,
    /// The command writes nothing to this stream.
    None,
}

/// Human stdout and stderr roles for one leaf command.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct HumanStreams {
    /// The human-facing stdout role.
    pub stdout: HumanStreamRole,
    /// The human-facing stderr role.
    pub stderr: HumanStreamRole,
    /// Whether `--exec` changes this command into an interactive terminal
    /// handoff. Missing in older schema documents means false.
    #[serde(default)]
    pub terminal_on_exec: bool,
}

/// Explicit output exceptions that keep compatibility with existing readers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputException {
    /// `schema` emits the schema document itself, without an envelope.
    RawSchema,
}

/// The kinds of stdout a verb has.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputKind {
    /// One result envelope under `--json`.
    Envelope,
    /// One NDJSON stream under `--json`; human-oriented output otherwise.
    Ndjson,
    /// A JSON result under `--json`, or NDJSON in the command's machine-readable
    /// streaming mode. `run --stream` selects NDJSON without requiring `--json`;
    /// other streaming verbs retain human-oriented output unless it is passed.
    Either,
    /// A JSON object under `--json` that always carries `schema`, `ok` and
    /// `command` and otherwise has fields of its own; a failure is the same
    /// object with `error` in place of the findings.
    Json,
    /// Text that is not for a machine: a completion script.
    Text,
    /// No CLI JSON result mode: the verb owns a terminal, a protocol channel
    /// or a listener. Stream roles are described by [`Output::human`].
    None,
}

/// What an output kind means. The JSON Schema of one verb's output is
/// its own [`Output::shape`], null where none is published.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutputKindDescription {
    /// The output contract in plain language.
    pub meaning: String,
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
const HUMAN_ANSWER: HumanStreams = HumanStreams {
    stdout: HumanStreamRole::Answer,
    stderr: HumanStreamRole::Narration,
    terminal_on_exec: false,
};
const HUMAN_PROTOCOL: HumanStreams = HumanStreams {
    stdout: HumanStreamRole::Protocol,
    stderr: HumanStreamRole::Narration,
    terminal_on_exec: false,
};
const HUMAN_TERMINAL: HumanStreams = HumanStreams {
    stdout: HumanStreamRole::Terminal,
    stderr: HumanStreamRole::Terminal,
    terminal_on_exec: false,
};
const HUMAN_SERVE: HumanStreams = HumanStreams {
    stdout: HumanStreamRole::None,
    stderr: HumanStreamRole::Narration,
    terminal_on_exec: false,
};
const HUMAN_ATTACH: HumanStreams = HumanStreams {
    stdout: HumanStreamRole::Answer,
    stderr: HumanStreamRole::Narration,
    terminal_on_exec: true,
};

const LEAVES: &[(&str, OutputKind, HumanStreams, &str)] = &[
    (
        "config token-migration-plan",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck config token-migration-plan --legacy-authority old-a --legacy-authority old-b --namespace fleet --writers-fenced --json",
    ),
    (
        "status",
        OutputKind::Either,
        HUMAN_ANSWER,
        "spacedeck status @work --json",
    ),
    (
        "gpus",
        OutputKind::Either,
        HUMAN_ANSWER,
        "spacedeck gpus --free --json",
    ),
    (
        "run",
        OutputKind::Either,
        HUMAN_ANSWER,
        "spacedeck run @work uptime",
    ),
    (
        "ping",
        OutputKind::Envelope,
        HUMAN_ANSWER,
        "spacedeck ping @all --accept-new",
    ),
    (
        "submit",
        OutputKind::Either,
        HUMAN_ANSWER,
        "spacedeck submit sweep.toml --token my-unique-token",
    ),
    (
        "jobs",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck jobs --json",
    ),
    (
        "job",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck job <id> --json",
    ),
    (
        "logs",
        OutputKind::Ndjson,
        HUMAN_ANSWER,
        "spacedeck logs <id> --offset 0 --json",
    ),
    (
        "tail",
        OutputKind::Ndjson,
        HUMAN_ANSWER,
        "spacedeck tail <id>",
    ),
    (
        "cancel",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck cancel <id>",
    ),
    (
        "sync",
        OutputKind::Either,
        HUMAN_ANSWER,
        "spacedeck sync checkpoints --plan",
    ),
    (
        "copy",
        OutputKind::Either,
        HUMAN_ANSWER,
        "spacedeck copy @queues ~/models/policy.safetensors ~/models",
    ),
    (
        "fetch",
        OutputKind::Either,
        HUMAN_ANSWER,
        "spacedeck fetch @work ~/runs ~/fleet/runs/{host}",
    ),
    (
        "resume",
        OutputKind::Either,
        HUMAN_ANSWER,
        "spacedeck resume <manifest-id>",
    ),
    (
        "mcp",
        OutputKind::None,
        HUMAN_PROTOCOL,
        "spacedeck mcp --stdio",
    ),
    ("tui", OutputKind::None, HUMAN_TERMINAL, "spacedeck tui"),
    (
        "serve",
        OutputKind::None,
        HUMAN_SERVE,
        "spacedeck serve --addr 127.0.0.1:7878",
    ),
    (
        "watch",
        OutputKind::Ndjson,
        HUMAN_ANSWER,
        "spacedeck watch <gang-id>",
    ),
    (
        "sessions",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck sessions @work --json",
    ),
    (
        "peek",
        OutputKind::Ndjson,
        HUMAN_ANSWER,
        "spacedeck peek <host>/<session> --json",
    ),
    (
        "watch-session",
        OutputKind::Ndjson,
        HUMAN_ANSWER,
        "spacedeck watch-session <host>/<session>",
    ),
    // The attach line is text without `--json` and an object carrying `argv`
    // with it (docs/automation.md); `Text` said `--json` did not apply.
    (
        "attach",
        OutputKind::Json,
        HUMAN_ATTACH,
        "spacedeck attach <host> --json",
    ),
    // On a terminal it hands the terminal to `ssh`; under `--json` it prints
    // an object carrying the `argv` and runs nothing, so `None` ("--json does
    // not apply") was wrong.
    (
        "shell",
        OutputKind::Json,
        HUMAN_TERMINAL,
        "spacedeck shell edge --json",
    ),
    (
        "history",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck history --limit 10 --json",
    ),
    (
        "usage",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck usage --days 30 --json",
    ),
    (
        "ledger",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck ledger --by host --json",
    ),
    (
        "doctor",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck doctor --no-probe",
    ),
    (
        "wake",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck wake relay01 --via edge",
    ),
    ("schema", OutputKind::Json, HUMAN_ANSWER, "spacedeck schema"),
    (
        "config check",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck config check --no-probe",
    ),
    (
        "config sets",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck config sets --json",
    ),
    (
        "config profiles",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck config profiles --json",
    ),
    (
        "config hosts",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck config hosts @work --json",
    ),
    (
        "config print",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck config print --json",
    ),
    (
        "config init",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck config init --write",
    ),
    (
        "plans list",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck plans list --json",
    ),
    (
        "plans revoke",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck plans revoke <token>",
    ),
    (
        "workflow query",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck workflow query --on <host>",
    ),
    (
        "workflow acquire",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck workflow acquire --on <host> --request request.json --plan",
    ),
    (
        "workflow renew",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck workflow renew --on <host> --lease lease.json --plan",
    ),
    (
        "workflow fence",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck workflow fence --on <host> --lease lease.json --plan",
    ),
    (
        "workflow release",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck workflow release --on <host> --lease lease.json --plan",
    ),
    (
        "workflow submit",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck workflow submit --on <host> --lease lease.json --stage verify --plan -- true",
    ),
    (
        "workflow copy",
        OutputKind::Json,
        HUMAN_ANSWER,
        "spacedeck workflow copy --on <host> --lease lease.json --stage source --source ./source --destination /tmp/workflow-source --plan",
    ),
    (
        "completions",
        OutputKind::Text,
        HUMAN_ANSWER,
        "spacedeck completions fish",
    ),
];

impl OutputKind {
    /// Stable JSON key and meaning for this kind. The exhaustive match makes
    /// every new output kind publish what it means.
    fn description(self) -> (&'static str, OutputKindDescription) {
        let (key, meaning) = match self {
            Self::Envelope => (
                "envelope",
                "One result envelope under `--json`, matching the verb's `output.shape`; human-oriented output otherwise.",
            ),
            Self::Ndjson => (
                "ndjson",
                "One JSON object per line under `--json`, each matching the verb's `output.shape`; human-oriented output otherwise.",
            ),
            Self::Either => (
                "either",
                "A JSON result under `--json` whose verb-specific fields are not published as JSON Schema, or NDJSON `stream_event` objects when streaming; `run --stream` selects NDJSON without requiring `--json`.",
            ),
            Self::Json => (
                "json",
                "A JSON object under `--json` carrying `schema`, `ok`, `command` and verb-specific fields, which are not published as JSON Schema.",
            ),
            Self::Text => (
                "text",
                "Text for a person or a shell; `--json` does not apply.",
            ),
            Self::None => (
                "none",
                "No CLI JSON result mode; the command owns a terminal, protocol or listener.",
            ),
        };
        (
            key,
            OutputKindDescription {
                meaning: meaning.to_owned(),
            },
        )
    }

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
    shapes.insert(
        "log_event".to_owned(),
        schemars::schema_for!(LogEvent).to_value(),
    );
    shapes.insert(
        "gang_watch_event".to_owned(),
        schemars::schema_for!(GangWatchEvent).to_value(),
    );
    shapes.insert(
        "watch_session_event".to_owned(),
        schemars::schema_for!(WatchSessionEvent).to_value(),
    );
    shapes.insert("error".to_owned(), error_shape());

    Schema {
        schema: SCHEMA.to_owned(),
        version: spacedeck::VERSION.to_owned(),
        binary: "spacedeck".to_owned(),
        global_options,
        verbs,
        output_kinds: output_kinds(),
        exit_codes: ExitCode::ALL
            .iter()
            .map(|code| ExitCodeEntry {
                code: i32::from(*code),
                name: code.name().to_owned(),
                meaning: code.meaning().to_owned(),
            })
            .collect(),
        errors: ErrorContract {
            before_dispatch: ErrorOutputKind::TextStderr,
            text: ErrorOutputKind::TextStderr,
            json: ErrorOutputKind::JsonEnvelope,
        },
        shapes,
    }
}

/// [`Schema::output_kinds`]: one entry for each kind a leaf verb names.
fn output_kinds() -> BTreeMap<String, OutputKindDescription> {
    LEAVES
        .iter()
        .map(|(_, kind, _, _)| kind.description())
        .map(|(kind, description)| (kind.to_owned(), description))
        .collect()
}

/// The failure object, which every `--json` verb answers with in place of its
/// findings: the envelope with the results missing, never a bare message.
///
/// The four required keys are what every failure carries. The rest are
/// additive and appear only when the failing operation knows them: the
/// class every face shares (`code`, `host`, `retryable`), and what a drain's
/// closing `summary` record adds — `placed_before_failure`, `indeterminate`,
/// its coordinated `run_id`, and `kind` (`gang` for a gang submit, the lookup
/// failure's kind beside `lookup` when a job could not be looked up).
fn error_shape() -> serde_json::Value {
    // The closed set of codes, from the type the envelopes serialize, so a
    // code added there is published here without a second list to forget.
    let mut code = schemars::schema_for!(ErrorCode).to_value();
    if let Some(map) = code.as_object_mut() {
        map.remove("$schema");
        map.remove("title");
        map.insert(
            "description".to_owned(),
            serde_json::json!(
                "The machine-readable class of the failure, when the operation named one."
            ),
        );
    }
    serde_json::json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "Error",
        "description": "What a --json verb prints when it could not answer: the same `schema`, `ok` and `command` keys as its envelope, `ok` false, and the reason. The exit code says which class of failure it was. Every other key is optional and present only when known.",
        "type": "object",
        "properties": {
            "schema": { "type": "string", "const": SCHEMA },
            "ok": { "type": "boolean", "const": false },
            "command": { "type": "string" },
            "error": { "type": "string" },
            "code": code,
            "host": {
                "type": "string",
                "description": "The one host the failure is about, when there is exactly one."
            },
            "retryable": {
                "type": "boolean",
                "description": "Whether the same call could succeed later, when the operation knows."
            },
            "type": {
                "type": "string",
                "const": "summary",
                "description": "Present when the failure closes an NDJSON stream as its `summary` record."
            },
            "placed_before_failure": {
                "type": "boolean",
                "description": "On a failed drain: whether any job was placed before it failed."
            },
            "indeterminate": {
                "type": "boolean",
                "description": "On a failed drain: whether the failure leaves target state unknown, so work may have launched without an acknowledgement."
            },
            "run_id": {
                "type": "string",
                "description": "On a failed coordinated drain: the run's identity, for `resume`."
            },
            "kind": {
                "type": "string",
                "description": "`gang` on a failed gang submit; on a job lookup that found no job while at least one host failed, the failure kind (`transport` today; the type also allows `unsupported`, `refused`, `not_found` and `other`)."
            },
            "lookup": {
                "type": "object",
                "description": "On a job lookup that found no job while at least one host failed, so absence is not authoritative: how many hosts were asked, answered and failed, with the bounded failures.",
                "properties": {
                    "queried": { "type": "integer", "minimum": 0 },
                    "answered": { "type": "integer", "minimum": 0 },
                    "failed": { "type": "integer", "minimum": 0 },
                    "failures": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "host": { "type": "string" },
                                "kind": {
                                    "type": "string",
                                    "enum": ["unsupported", "refused", "transport", "not_found", "other"]
                                },
                                "retryable": { "type": "boolean" },
                                "message": { "type": "string" },
                                "truncated": { "type": "boolean" }
                            },
                            "required": ["host", "kind", "retryable", "message", "truncated"]
                        }
                    },
                    "omitted_failures": { "type": "integer", "minimum": 0 }
                },
                "required": ["queried", "answered", "failed", "failures", "omitted_failures"]
            }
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
    let leaf = LEAVES.iter().find(|(name, _, _, _)| *name == full_name);
    Verb {
        output: leaf.map(|(_, kind, human, _)| Output {
            kind: *kind,
            shape: match full_name.as_str() {
                "logs" | "tail" => Some("log_event".to_owned()),
                "watch" => Some("gang_watch_event".to_owned()),
                "peek" | "watch-session" => Some("watch_session_event".to_owned()),
                _ => kind.shape(),
            },
            exception: (full_name == "schema").then_some(OutputException::RawSchema),
            human: Some(*human),
        }),
        example: leaf.map(|(_, _, _, example)| (*example).to_owned()),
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
        || matches!(arg.get_action(), ArgAction::Append | ArgAction::Count);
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
#[path = "schema/tests.rs"]
mod tests;
