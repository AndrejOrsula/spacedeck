//! The `cli` generator: `docs/reference/cli.md` from the schema document.
//!
//! The source of truth is `spacedeck_cli::schema::current()` — the document
//! `spacedeck schema` prints — which is itself a walk of `spacedeck_cli::Cli`
//! through `clap::CommandFactory`, the same type the shipped binary parses
//! with. A new subcommand, flag, default or possible value appears on the page
//! because clap knows about it, never because someone remembered to add a row.
//! This page used to walk clap on its own; rendering the schema
//! instead makes the page a view of the document rather than a second reading
//! of the tree, so the two cannot say different things about the same flag.
//!
//! Two deliberate omissions, both to keep the page about *spacedeck*, and both
//! the schema's: the `help` subcommand clap synthesises is not a subcommand of
//! spacedeck's, and a `hide`-flagged command or argument is absent from
//! `--help` and absent here.
//!
//! `-h, --help` and `-V, --version` *are* documented: they are real flags that
//! `--help` shows, and filtering them would make the page disagree with the
//! tool.
//!
//! Every `write!` below goes to a `String`, which cannot fail, so the results
//! are discarded with `let _` rather than unwrapped — the workspace forbids an
//! `expect` a reader would have to take on trust.

use crate::error::{Error, Result};
use crate::generated_doc::GeneratedDoc;
use spacedeck_cli::schema::{Argument, HumanStreamRole, HumanStreams, OutputKind, Schema, Verb};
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
        let schema = spacedeck_cli::schema::current();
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
        render_verb(&mut out, verb);
    }
    render_output_kinds(&mut out, schema);
    render_drain_events(&mut out);
    Ok(out.trim_end().to_owned())
}

/// The output kinds `spacedeck schema` gives each verb and what each means, so
/// a JSON result without a published shape is visibly so rather than silently
/// missing.
fn render_output_kinds(out: &mut String, schema: &Schema) {
    out.push_str("## Output kinds\n\n");
    out.push_str("`spacedeck schema` gives every verb one of these output kinds. A verb's `output.shape` names the key of its JSON Schema in that document's `shapes`, and is null where none is published.\n\n");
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
    let root = Verb {
        name: schema.binary.clone(),
        summary: String::new(),
        about: String::new(),
        usage: String::new(),
        aliases: Vec::new(),
        arguments: schema.global_options.clone(),
        subcommands: schema.verbs.clone(),
        output: None,
        example: None,
    };
    // The root's prose and usage are not in the document's top level — they
    // are what `--help` prints for the bare binary — so they are re-read from
    // clap here, the one place the page needs something the schema does not
    // carry. Both are static strings on `Cli`.
    let mut command = <spacedeck_cli::Cli as clap::CommandFactory>::command();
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
    render_section(
        out,
        &Verb {
            about,
            usage,
            ..root
        },
        1,
    );
}

/// One verb's section, then its subcommands'.
fn render_verb(out: &mut String, verb: &Verb) {
    let depth = verb.name.split(' ').count() + 1;
    render_section(out, verb, depth);
    for sub in &verb.subcommands {
        render_verb(out, sub);
    }
}

fn render_section(out: &mut String, verb: &Verb, depth: usize) {
    let full_name = if depth == 1 {
        verb.name.clone()
    } else {
        format!("spacedeck {}", verb.name)
    };
    let hashes = "#".repeat(depth.min(5) + 1);
    let _ = writeln!(out, "{hashes} `{full_name}`");
    out.push('\n');

    if !verb.about.is_empty() {
        let _ = writeln!(out, "{}\n", verb.about);
    }
    if !verb.aliases.is_empty() {
        let list = verb
            .aliases
            .iter()
            .map(|alias| format!("`{alias}`"))
            .collect::<Vec<_>>()
            .join(", ");
        let _ = writeln!(out, "Aliases: {list}\n");
    }

    let _ = writeln!(out, "```console\n$ {}\n```\n", verb.usage);

    if !verb.arguments.is_empty() {
        let _ = writeln!(out, "| Option | Description |");
        let _ = writeln!(out, "|--------|-------------|");
        for arg in &verb.arguments {
            let _ = writeln!(out, "{}", render_argument(arg));
        }
        out.push('\n');
    }

    if let Some(output) = &verb.output {
        let _ = writeln!(out, "Prints: {}.\n", describe_output(output.kind));
        if let Some(human) = output.human {
            let _ = writeln!(out, "{}\n", describe_human(human));
        }
    }
    if let Some(example) = &verb.example {
        let _ = writeln!(out, "```console\n$ {example}\n```\n");
    }

    if !verb.subcommands.is_empty() {
        let _ = writeln!(out, "| Subcommand | Description |");
        let _ = writeln!(out, "|------------|-------------|");
        for sub in &verb.subcommands {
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
}

/// What the output kind means, in the page's words.
fn describe_output(kind: OutputKind) -> &'static str {
    match kind {
        OutputKind::Envelope => "one result envelope under `--json`",
        OutputKind::Ndjson => "an NDJSON stream under `--json`; human-oriented output otherwise",
        OutputKind::Either => {
            "a JSON result under `--json`, or NDJSON in machine-readable streaming mode; \
             `run --stream` selects NDJSON without requiring `--json`"
        }
        OutputKind::Json => {
            "a JSON object under `--json` carrying `schema`, `ok`, `command` and \
             fields of its own"
        }
        OutputKind::Text => "text for a person or a shell; `--json` does not apply",
        OutputKind::None => {
            "no CLI JSON result mode; stream roles below describe terminal, protocol or listener ownership"
        }
    }
}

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
            " With `--exec`, this command hands stdout and stderr to its interactive client.",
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
mod tests {
    use super::*;

    fn page() -> String {
        CliReference.render().unwrap()
    }

    #[test]
    fn incomplete_cli_metadata_cannot_generate_a_plausible_page() {
        for missing in ["output", "example", "shape", "human"] {
            let mut schema = spacedeck_cli::schema::current();
            schema.verbs.retain(|verb| verb.name == "run");
            let verb = &mut schema.verbs[0];
            match missing {
                "output" => verb.output = None,
                "example" => verb.example = None,
                "shape" => verb.output.as_mut().unwrap().shape = Some("missing-shape".to_owned()),
                _ => verb.output.as_mut().unwrap().human = None,
            }
            assert!(
                render_schema(&schema).is_err(),
                "accepted missing {missing}"
            );
        }
    }

    #[test]
    fn every_verb_of_the_schema_has_a_section() {
        let rendered = page();
        for verb in spacedeck_cli::schema::current().verbs {
            let heading = format!("`spacedeck {}`", verb.name);
            assert!(
                rendered.contains(&heading),
                "{heading} is missing from the generated page"
            );
        }
    }

    #[test]
    fn a_nested_subcommand_is_reached_as_well() {
        // `config check` is two levels down; a walk that stopped at depth one
        // would still look complete.
        assert!(page().contains("`spacedeck config check`"));
    }

    #[test]
    fn the_clap_synthesised_help_subcommand_is_not_documented_as_ours() {
        assert!(
            !page().contains("`spacedeck help`"),
            "clap's synthesised `help` is not part of spacedeck's surface"
        );
    }

    #[test]
    fn a_default_value_is_carried_onto_the_page() {
        // `status --on` defaults to `@all`; a page that dropped defaults would
        // send a reader to `--help` for the one thing they came for.
        assert!(page().contains("Default: `@all`"));
    }

    #[test]
    fn every_leaf_says_what_it_prints_and_shows_an_example() {
        let rendered = page();
        let prints = rendered.matches("Prints: ").count();
        let leaves = spacedeck_cli::schema::current().leaves().len();
        assert_eq!(prints, leaves, "{rendered}");
        assert!(rendered.contains("$ spacedeck run @work uptime"));
    }

    #[test]
    fn every_leaf_names_its_human_stream_roles() {
        let rendered = page();
        let streams = rendered.matches("Human streams: ").count();
        let leaves = spacedeck_cli::schema::current().leaves().len();
        assert_eq!(streams, leaves, "{rendered}");
        assert!(rendered.contains("Human streams: stdout = `answer`; stderr = `narration`."));
        assert!(rendered.contains("Human streams: stdout = `none`; stderr = `narration`."));
        assert!(rendered.contains("Human streams: stdout = `protocol`; stderr = `narration`."));
    }

    #[test]
    fn terminal_handoffs_are_named_with_their_condition() {
        let rendered = page();
        assert!(rendered.contains(
            "Human streams: stdout = `terminal`; stderr = `terminal`. This command hands the \
             terminal to its interactive client."
        ));
        assert!(rendered.contains(
            "With `--exec`, this command hands stdout and stderr to its interactive client."
        ));

        let mut schema = spacedeck_cli::schema::current();
        schema.verbs.retain(|verb| verb.name == "attach");
        schema.verbs[0]
            .output
            .as_mut()
            .unwrap()
            .human
            .as_mut()
            .unwrap()
            .terminal_on_exec = false;
        let rendered_without_condition = render_schema(&schema).unwrap();
        assert!(
            !rendered_without_condition.contains("With `--exec`"),
            "generator inferred the handoff from clap instead of metadata"
        );
    }

    /// The number of cells a Markdown renderer would see in one table row.
    ///
    /// An escaped `\|` is a literal pipe, not a column separator, so counting
    /// raw pipes would call a correctly-escaped row broken.
    fn cells(row: &str) -> usize {
        row.replace("\\|", "")
            .trim()
            .trim_matches('|')
            .split('|')
            .count()
    }

    #[test]
    fn every_table_row_has_exactly_its_columns() {
        // A newline or an unescaped pipe in a help string breaks the row, and a
        // broken row renders as *something* — which is why this needs asserting
        // rather than eyeballing.
        // Each table's header row, the one above its `|---` rule, sets the
        // count its body rows must keep.
        let page = page();
        let lines: Vec<&str> = page.lines().collect();
        let mut expected = 0;
        for (index, line) in lines.iter().enumerate() {
            if !line.starts_with("| ") {
                continue;
            }
            if lines
                .get(index + 1)
                .is_some_and(|next| next.starts_with("|-"))
            {
                expected = cells(line);
            }
            assert_eq!(cells(line), expected, "a table row lost its shape: {line}");
        }
    }

    #[test]
    fn a_pipe_in_a_help_string_is_escaped_rather_than_starting_a_column() {
        assert_eq!(escape("a | b"), "a \\| b");
        assert_eq!(cells("| a \\| b | c |"), 2);
    }

    #[test]
    fn a_positional_is_labelled_with_something_a_reader_could_type() {
        // `run`'s positional printed as `<argv> <ARGV>` — its id followed by its
        // value name, which is not a thing anyone can type.
        let rendered = page();
        assert!(
            !rendered.contains("<argv> <ARGV>"),
            "a positional is labelled with both its id and its value name"
        );
        assert!(rendered.contains("`<ARGV>...`"), "{rendered}");
    }

    #[test]
    fn submit_and_resume_drain_event_types_and_fields_are_documented() {
        let rendered = page();
        for expected in [
            "`schema` (`spacedeck/v1`)",
            "`run_id` is present when the drain has coordinated lineage",
            "| `held` | `reason` |",
            "| `waiting` | `index`, `reason` |",
            "| `job_placed` | `job_id`, `host`, `tag` (nullable) |",
            "| `job_finished` | `job_id`, `host`, `tag` (nullable), `status` |",
        ] {
            assert!(
                rendered.contains(expected),
                "missing {expected}: {rendered}"
            );
        }
    }
}
