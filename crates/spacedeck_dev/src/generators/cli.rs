//! Generate `docs/reference/cli.md` from the same schema as `spacedeck schema`.
//! Clap's synthetic `help` command and hidden items are omitted;
//! visible `-h`, `--help`, `-V` and `--version` flags remain in the reference.

use crate::error::{Error, Result};
use crate::generated_doc::GeneratedDoc;
use clap::CommandFactory;
use spacedeck_cli::schema;
use spacedeck_cli::schema::{
    Argument, HumanStreamRole, HumanStreams, Output, OutputKind, Schema, Verb,
};
use std::fmt::Write as _;

/// Generates the CLI reference page.
#[derive(Debug)]
pub struct CliReference;

impl GeneratedDoc for CliReference {
    fn path(&self) -> &'static str {
        "docs/reference/cli.md"
    }

    fn label(&self) -> &'static str {
        "cli"
    }

    fn render(&self) -> Result<String> {
        let schema = schema::current();
        render_schema(&schema)
    }
}

fn render_schema(schema: &Schema) -> Result<String> {
    for verb in schema.leaves() {
        let output = verb.output.as_ref().ok_or_else(|| {
            Error::unclassifiable("cli", format!("{} has no output metadata", verb.name))
        })?;
        if output.human.is_none() {
            return Err(Error::unclassifiable(
                "cli",
                format!("{} has no human stream metadata", verb.name),
            ));
        }
        if verb
            .example
            .as_ref()
            .is_none_or(|example| example.trim().is_empty())
        {
            return Err(Error::unclassifiable(
                "cli",
                format!("{} has no command example", verb.name),
            ));
        }
        if let Some(shape) = &output.shape
            && !schema.shapes.contains_key(shape)
        {
            return Err(Error::unclassifiable(
                "cli",
                format!("{} names missing output shape {shape:?}", verb.name),
            ));
        }
    }
    let mut out = String::new();
    render_root(&mut out, schema);
    for verb in &schema.verbs {
        render_verb(&mut out, verb, &schema.global_options);
    }
    render_output_kinds(&mut out, schema);
    render_drain_events(&mut out);
    Ok(out.trim_end().to_owned())
}

/// The output kinds `spacedeck schema` assigns to verbs and their meanings.
/// A null shape means no JSON Schema is published.
fn render_output_kinds(out: &mut String, schema: &Schema) {
    out.push_str("## Output kinds\n\n");
    out.push_str("`spacedeck schema` assigns one output kind to each verb. `output.shape` names a key in `shapes`. A `null` value means no JSON Schema is published.\n\n");
    let _ = writeln!(
        out,
        "In human-readable output, stdout carries the `{}` and stderr carries `{}`. Commands list any exceptions.\n",
        describe_human_role(HUMAN_DEFAULT.stdout),
        describe_human_role(HUMAN_DEFAULT.stderr)
    );
    out.push_str("| Kind | Meaning |\n|------|---------|\n");
    for (kind, description) in &schema.output_kinds {
        let _ = writeln!(
            out,
            "| `{}` | {} |",
            escape(kind),
            escape(&description.meaning)
        );
    }
    out.push('\n');
}

/// Documents the JSON progress objects emitted by submit and resume drains.
///
/// These shapes follow `job_cmds::Printer`; keep this table in step with its
/// four callbacks and their serialized fields.
fn render_drain_events(out: &mut String) {
    out.push_str("## Submit and resume drain events\n\n");
    out.push_str(
        "With `--json`, `submit` and `resume` print these progress objects as NDJSON, one per line. \
         Every object has `schema` (`spacedeck/v1`) and `type`; `run_id` is present when the drain \
         has coordinated lineage.\n\n",
    );
    out.push_str("| `type` | Other fields |\n|--------|--------------|\n");
    out.push_str("| `held` | `reason` |\n");
    out.push_str("| `waiting` | `index`, `reason` |\n");
    out.push_str("| `job_placed` | `job_id`, `host`, `tag` (nullable) |\n");
    out.push_str("| `job_finished` | `job_id`, `host`, `tag` (nullable), `status` |\n\n");
}

/// The binary itself: its global options and the verb index.
fn render_root(out: &mut String, schema: &Schema) {
    // The root's prose and usage are not in the document's top level — they
    // are what `--help` prints for the bare binary — so they are re-read from
    // clap here, the one place the page needs something the schema does not
    // carry. Both are static strings on `Cli`.
    let mut command = <spacedeck_cli::Cli as CommandFactory>::command();
    command.build();
    let about = command
        .get_long_about()
        .or_else(|| command.get_about())
        .map(ToString::to_string)
        .unwrap_or_default();
    let usage = command.render_usage().to_string();
    let usage = usage
        .strip_prefix("Usage: ")
        .unwrap_or(&usage)
        .trim()
        .to_owned();
    let about = format!("{about}\n\nGlobal options listed here apply to every command.");
    let section = Section {
        name: &schema.binary,
        about: &about,
        usage: &usage,
        aliases: &[],
        arguments: &schema.global_options,
        output: None,
        example: None,
        subcommands: &schema.verbs,
    };
    render_section(out, &section, 1);
}

/// One verb's section, then its subcommands'.
fn render_verb(out: &mut String, verb: &Verb, global_options: &[Argument]) {
    let depth = verb.name.split(' ').count() + 1;
    let arguments: Vec<Argument> = verb
        .arguments
        .iter()
        .filter(|argument| !global_options.contains(argument))
        .cloned()
        .collect();
    let section = Section {
        name: &verb.name,
        about: &verb.about,
        usage: &verb.usage,
        aliases: &verb.aliases,
        arguments: &arguments,
        output: verb.output.as_ref(),
        example: verb.example.as_deref(),
        subcommands: &verb.subcommands,
    };
    render_section(out, &section, depth);
    if arguments.len() < verb.arguments.len() {
        out.push_str("[Global options](#spacedeck).\n\n");
    }
    for sub in &verb.subcommands {
        render_verb(out, sub, global_options);
    }
}

struct Section<'a> {
    name: &'a str,
    about: &'a str,
    usage: &'a str,
    aliases: &'a [String],
    arguments: &'a [Argument],
    output: Option<&'a Output>,
    example: Option<&'a str>,
    subcommands: &'a [Verb],
}

fn render_section(out: &mut String, section: &Section<'_>, depth: usize) {
    let full_name = if depth == 1 {
        section.name.to_owned()
    } else {
        format!("spacedeck {}", section.name)
    };
    let hashes = "#".repeat(depth.min(5) + 1);
    let _ = writeln!(out, "{hashes} `{full_name}`");
    out.push('\n');

    if !section.about.is_empty() {
        let _ = writeln!(out, "{}\n", section.about);
    }
    if !section.aliases.is_empty() {
        let list = section
            .aliases
            .iter()
            .map(|alias| format!("`{alias}`"))
            .collect::<Vec<_>>()
            .join(", ");
        let _ = writeln!(out, "Aliases: {list}\n");
    }

    let _ = writeln!(out, "```console\n$ {}\n```\n", section.usage);

    if !section.arguments.is_empty() {
        let _ = writeln!(out, "| Option | Description |");
        let _ = writeln!(out, "|--------|-------------|");
        for arg in section.arguments {
            let _ = writeln!(out, "{}", render_argument(arg));
        }
        out.push('\n');
    }

    if let Some(output) = section.output {
        let _ = writeln!(
            out,
            "Output: [{}](#output-kinds).\n",
            describe_output(output.kind)
        );
        if let Some(human) = output.human
            && human != HUMAN_DEFAULT
        {
            let _ = writeln!(out, "{}\n", describe_human(human));
        }
    }
    if let Some(example) = section.example {
        let _ = writeln!(out, "```console\n$ {example}\n```\n");
    }

    render_subcommands(out, section.subcommands);
}

fn render_subcommands(out: &mut String, subcommands: &[Verb]) {
    if subcommands.is_empty() {
        return;
    }
    out.push_str("| Subcommand | Description |\n|------------|-------------|\n");
    for sub in subcommands {
        let _ = writeln!(
            out,
            "| [`spacedeck {name}`](#{anchor}) | {} |",
            escape(&sub.summary),
            name = sub.name,
            anchor = anchor(&format!("spacedeck {}", sub.name))
        );
    }
    out.push('\n');
}

const fn describe_output(kind: OutputKind) -> &'static str {
    match kind {
        OutputKind::Envelope => "JSON envelope",
        OutputKind::Ndjson => "NDJSON stream",
        OutputKind::Either => "JSON or NDJSON",
        OutputKind::Json => "JSON object",
        OutputKind::Text => "plain text",
        OutputKind::None => "no CLI JSON output",
    }
}

const HUMAN_DEFAULT: HumanStreams = HumanStreams {
    stdout: HumanStreamRole::Answer,
    stderr: HumanStreamRole::Narration,
    terminal_on_exec: false,
};

/// Names the two human streams and the explicit interactive handoffs.
fn describe_human(streams: HumanStreams) -> String {
    let mut description = format!(
        "Human streams: stdout = `{}`; stderr = `{}`.",
        describe_human_role(streams.stdout),
        describe_human_role(streams.stderr)
    );

    if streams.stdout == HumanStreamRole::Terminal {
        description.push_str(" This command hands the terminal to its interactive client.");
    } else if streams.terminal_on_exec {
        description.push_str(
            " On successful `--exec`, this command replaces itself with its interactive client, which owns stdout and stderr; if replacement fails under `--json`, the CLI emits one normal error envelope.",
        );
    }

    description
}

/// The role spelling is part of the source-owned schema, so the generated page
/// uses the same stable words an agent sees in `spacedeck schema`.
const fn describe_human_role(role: HumanStreamRole) -> &'static str {
    match role {
        HumanStreamRole::Answer => "answer",
        HumanStreamRole::Narration => "narration",
        HumanStreamRole::Protocol => "protocol",
        HumanStreamRole::Terminal => "terminal",
        HumanStreamRole::None => "none",
    }
}

/// One row of the option table.
fn render_argument(arg: &Argument) -> String {
    let mut spelling = Vec::new();
    if let Some(short) = arg.short {
        spelling.push(format!("-{short}"));
    }
    if let Some(long) = &arg.long {
        spelling.push(format!("--{long}"));
    }
    let values: Vec<String> = arg
        .value_names
        .iter()
        .map(|name| format!("<{name}>"))
        .collect();

    // A positional has no spelling of its own, so its value name *is* its
    // label. Appending the value name to the id as well would print
    // `<argv> <ARGV>`, which is not a thing anyone can type.
    let mut label = if arg.positional {
        if values.is_empty() {
            format!("<{}>", arg.name)
        } else {
            values.join(" ")
        }
    } else {
        spelling.join(", ")
    };
    if !arg.positional && !values.is_empty() {
        label = format!("{label} {}", values.join(" "));
    }
    if arg.positional && arg.variadic {
        label.push_str("...");
    }

    let mut description = arg.help.clone();
    if !arg.possible_values.is_empty() {
        let list = arg
            .possible_values
            .iter()
            .map(|value| format!("`{value}`"))
            .collect::<Vec<_>>()
            .join(", ");
        description = format!("{description}\n\nOne of: {list}");
    }
    if !arg.defaults.is_empty() {
        let list = arg
            .defaults
            .iter()
            .map(|value| format!("`{value}`"))
            .collect::<Vec<_>>()
            .join(", ");
        description = format!("{description}\n\nDefault: {list}");
    }
    if arg.required {
        description = format!("{description}\n\nRequired.");
    }

    format!("| `{}` | {} |", label, escape(&description))
}

/// Makes a string safe inside a Markdown table cell.
///
/// A table row is one line by definition, so a newline in a help string has to
/// become a `<br>` rather than ending the row, and a `|` has to be escaped or it
/// starts a new column. Both appear in this CLI's own help text.
fn escape(text: &str) -> String {
    text.trim()
        .replace('|', "\\|")
        .replace("\n\n", "<br><br>")
        .replace('\n', " ")
}

/// The GitHub-style anchor for a heading of the form `` `spacedeck config check` ``.
fn anchor(full_name: &str) -> String {
    full_name.replace(' ', "-")
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "cli_tests.rs"]
mod tests;
