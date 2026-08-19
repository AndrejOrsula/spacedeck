//! The `cli` generator: `docs/reference/cli.md` from the real command line.
//!
//! The source of truth is `spacedeck_cli::Cli` itself, walked through
//! `clap::CommandFactory` — the same type the shipped binary parses with, so a
//! new subcommand, flag, default or possible value appears on the page because
//! clap knows about it, never because someone remembered to add a row.
//! This is what the CLI's library target bought: the alternative was scraping
//! recursive `--help` text, which is parsing output that was written to be read.
//!
//! Two deliberate omissions, both to keep the page about *spacedeck*:
//!
//! - the `help` subcommand clap synthesises (`spacedeck help <cmd>`) is not a
//!   subcommand of spacedeck's;
//! - a `hide`-flagged command or argument is absent from `--help`, and is absent
//!   here for the same reason.
//!
//! `-h, --help` and `-V, --version` *are* documented: they are real flags that
//! `--help` shows, and filtering them would make the page disagree with the
//! tool.
//!
//! Every `write!` below goes to a `String`, which cannot fail, so the results
//! are discarded with `let _` rather than unwrapped — the workspace forbids an
//! `expect` a reader would have to take on trust.

use crate::error::Result;
use crate::generated_doc::GeneratedDoc;
use clap::{Arg, Command, CommandFactory};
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
        let mut command = spacedeck_cli::Cli::command();
        // Populates the synthesised `--help`/`--version` arguments, the
        // subcommand display names and the usage strings. Without it the getters
        // below describe a half-built command, and *which* half depends on
        // whether `render_usage` happened to be called first.
        command.build();

        let mut out = String::new();
        render_command(&mut out, &mut command, "");
        Ok(out.trim_end().to_owned())
    }
}

/// The clap-synthesised subcommand, which is not part of spacedeck's surface.
const SYNTHETIC_SUBCOMMAND: &str = "help";

/// Is this a command the page should carry?
fn is_documented(command: &Command) -> bool {
    !command.is_hide_set() && command.get_name() != SYNTHETIC_SUBCOMMAND
}

/// Writes one command's section, then recurses into its subcommands.
fn render_command(out: &mut String, command: &mut Command, ancestry: &str) {
    let name = command.get_name().to_owned();
    let full_name = if ancestry.is_empty() {
        name
    } else {
        format!("{ancestry} {name}")
    };

    // Everything is read into owned values first: `render_usage` wants `&mut`,
    // and the getters borrow.
    let about = command
        .get_long_about()
        .or_else(|| command.get_about())
        .map(ToString::to_string);
    let aliases: Vec<String> = command
        .get_visible_aliases()
        .map(ToOwned::to_owned)
        .collect();
    let subcommands: Vec<(String, String)> = command
        .get_subcommands()
        .filter(|sub| is_documented(sub))
        .map(|sub| {
            (
                sub.get_name().to_owned(),
                sub.get_about().map(ToString::to_string).unwrap_or_default(),
            )
        })
        .collect();
    let arguments: Vec<String> = command
        .get_arguments()
        .filter(|arg| !arg.is_hide_set())
        .map(render_argument)
        .collect();

    let depth = full_name.split(' ').count();
    let hashes = "#".repeat(depth.min(5) + 1);
    let _ = writeln!(out, "{hashes} `{full_name}`");
    out.push('\n');

    if let Some(about) = about {
        let _ = writeln!(out, "{about}\n");
    }
    if !aliases.is_empty() {
        let list = aliases
            .iter()
            .map(|alias| format!("`{alias}`"))
            .collect::<Vec<_>>()
            .join(", ");
        let _ = writeln!(out, "Aliases: {list}\n");
    }

    let usage = command.render_usage().to_string();
    // clap prefixes its usage with "Usage: "; the page carries the line itself.
    let usage = usage.strip_prefix("Usage: ").unwrap_or(&usage).trim();
    let _ = writeln!(out, "```console\n$ {usage}\n```\n");

    if !arguments.is_empty() {
        let _ = writeln!(out, "| Option | Description |");
        let _ = writeln!(out, "|--------|-------------|");
        for row in &arguments {
            let _ = writeln!(out, "{row}");
        }
        out.push('\n');
    }

    if !subcommands.is_empty() {
        let _ = writeln!(out, "| Subcommand | Description |");
        let _ = writeln!(out, "|------------|-------------|");
        for (name, about) in &subcommands {
            let _ = writeln!(
                out,
                "| [`{full_name} {name}`](#{anchor}) | {} |",
                escape(about),
                anchor = anchor(&format!("{full_name} {name}"))
            );
        }
        out.push('\n');
    }

    let children: Vec<String> = command
        .get_subcommands()
        .filter(|sub| is_documented(sub))
        .map(|sub| sub.get_name().to_owned())
        .collect();
    for child in children {
        if let Some(sub) = command.find_subcommand_mut(&child) {
            render_command(out, sub, &full_name);
        }
    }
}

/// One row of the option table.
fn render_argument(arg: &Arg) -> String {
    let mut spelling = Vec::new();
    if let Some(short) = arg.get_short() {
        spelling.push(format!("-{short}"));
    }
    if let Some(long) = arg.get_long() {
        spelling.push(format!("--{long}"));
    }
    // A positional has no spelling of its own, so its value name *is* its
    // label. Appending the value name to the id as well would print
    // `<argv> <ARGV>`, which is not a thing anyone can type.
    let positional = spelling.is_empty();
    let values: Vec<String> = arg
        .get_value_names()
        .filter(|_| arg.get_action().takes_values())
        .map(|names| names.iter().map(|name| format!("<{name}>")).collect())
        .unwrap_or_default();

    let mut label = if positional {
        if values.is_empty() {
            format!("<{}>", arg.get_id())
        } else {
            values.join(" ")
        }
    } else {
        spelling.join(", ")
    };
    if !positional && !values.is_empty() {
        label = format!("{label} {}", values.join(" "));
    }
    if positional && matches!(arg.get_num_args(), Some(range) if range.max_values() > 1) {
        label.push_str("...");
    }

    let mut description = arg
        .get_long_help()
        .or_else(|| arg.get_help())
        .map(ToString::to_string)
        .unwrap_or_default();

    let possible: Vec<String> = arg
        .get_possible_values()
        .iter()
        .filter(|value| !value.is_hide_set())
        .map(|value| format!("`{}`", value.get_name()))
        .collect();
    if !possible.is_empty() {
        description = format!("{description}\n\nOne of: {}", possible.join(", "));
    }

    let defaults: Vec<String> = arg
        .get_default_values()
        .iter()
        .map(|value| format!("`{}`", value.to_string_lossy()))
        .collect();
    if !defaults.is_empty() {
        description = format!("{description}\n\nDefault: {}", defaults.join(", "));
    }

    if arg.is_required_set() {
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
    fn every_subcommand_of_the_real_binary_has_a_section() {
        let rendered = page();
        let mut command = spacedeck_cli::Cli::command();
        command.build();
        for sub in command.get_subcommands().filter(|sub| is_documented(sub)) {
            let heading = format!("`spacedeck {}`", sub.get_name());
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
        for line in page().lines().filter(|line| line.starts_with("| ")) {
            assert_eq!(cells(line), 2, "a table row lost its shape: {line}");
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
}
