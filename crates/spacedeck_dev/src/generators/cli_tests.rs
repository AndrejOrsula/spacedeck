use super::CliReference;
use crate::generated_doc::GeneratedDoc;
use spacedeck_cli::schema;

fn page() -> String {
    CliReference.render().unwrap()
}

#[test]
fn incomplete_cli_metadata_cannot_generate_a_plausible_page() {
    for missing in ["output", "example", "shape", "human"] {
        let mut schema = schema::current();
        schema.verbs.retain(|verb| verb.name == "run");
        let verb = &mut schema.verbs[0];
        match missing {
            "output" => verb.output = None,
            "example" => verb.example = None,
            "shape" => verb.output.as_mut().unwrap().shape = Some("missing-shape".to_owned()),
            _ => verb.output.as_mut().unwrap().human = None,
        }
        assert!(
            super::render_schema(&schema).is_err(),
            "accepted missing {missing}"
        );
    }
}

#[test]
fn every_verb_of_the_schema_has_a_section() {
    let rendered = page();
    for verb in schema::current().verbs {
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
    let rendered = page();
    assert!(rendered.contains("Default: `@all`"));
    let (_, status) = rendered
        .split_once(" `spacedeck status`\n")
        .expect("status section");
    let status = status.split("\n#").next().unwrap();
    let on_row = status
        .lines()
        .find(|line| line.starts_with("| `--on <SET>` |"))
        .expect("status host-set option");
    assert!(on_row.contains("Host-set expression"));
    assert_eq!(on_row.matches("Default: `@all`").count(), 1);
    assert_eq!(status.matches("Default: `@all`").count(), 1);
    // A different default in the help text remains, as does the parsed value.
    assert!(rendered.contains("Defaults to loopback"));
    assert!(rendered.contains("Default: `127.0.0.1:7878`"));
}

#[test]
fn global_options_are_listed_once_and_linked_from_commands() {
    let rendered = page();
    let json = "| `--json` | Emit machine-readable output<br><br>Default: `false` |";
    assert_eq!(rendered.matches(json).count(), 1);
    assert!(rendered.contains("Global options listed here apply to every command."));
    let run = rendered
        .split("### `spacedeck run`")
        .nth(1)
        .unwrap()
        .split("\n### ")
        .next()
        .unwrap();
    assert!(run.contains("[Global options](#spacedeck)."));
}

#[test]
fn same_name_argument_with_different_help_and_default_stays_in_its_command() {
    let mut schema = schema::current();
    let run = schema
        .verbs
        .iter_mut()
        .find(|verb| verb.name == "run")
        .unwrap();
    let json = run
        .arguments
        .iter_mut()
        .find(|argument| argument.name == "json")
        .unwrap();
    json.help = "Run-specific JSON detail.".to_owned();
    json.defaults = vec!["true".to_owned()];

    let rendered = super::render_schema(&schema).unwrap();
    let run = rendered
        .split("### `spacedeck run`")
        .nth(1)
        .unwrap()
        .split("\n### ")
        .next()
        .unwrap();
    assert!(run.contains("| `--json` | Run-specific JSON detail.<br><br>Default: `true` |"));
}

#[test]
fn every_leaf_says_what_it_prints_and_shows_an_example() {
    let rendered = page();
    for verb in schema::current().leaves() {
        let heading = format!(" `spacedeck {}`\n", verb.name);
        let (_, after_heading) = rendered.split_once(&heading).expect("leaf heading");
        let section = after_heading.split("\n#").next().unwrap();
        assert!(
            section
                .lines()
                .any(|line| line.starts_with("Output: [") && line.ends_with("](#output-kinds).")),
            "{} has no output link",
            verb.name
        );
        assert!(
            section.contains(verb.example.as_deref().unwrap()),
            "{} has no example",
            verb.name
        );
    }
    assert!(rendered.contains("[JSON or NDJSON](#output-kinds)"));
    assert!(rendered.contains("## Output kinds"));
}

#[test]
fn every_leaf_names_its_human_stream_roles() {
    let rendered = page();
    let schema = schema::current();
    let shared = format!(
        "In human-readable output, stdout carries the `{}` and stderr carries `{}`.",
        super::describe_human_role(super::HUMAN_DEFAULT.stdout),
        super::describe_human_role(super::HUMAN_DEFAULT.stderr)
    );
    assert!(rendered.contains(&shared), "{shared}");

    let mut exceptions = 0;
    for verb in schema.leaves() {
        let heading = format!(" `spacedeck {}`\n", verb.name);
        let (_, after_heading) = rendered.split_once(&heading).expect("leaf heading");
        let section = after_heading.split("\n#").next().unwrap();
        let output = verb.output.as_ref().expect("leaf output");
        let streams = output.human.expect("leaf human stream roles");
        let output_link = format!(
            "Output: [{}](#output-kinds).",
            super::describe_output(output.kind)
        );
        assert!(
            section.contains(&output_link),
            "{} does not link to its shared output contract",
            verb.name
        );

        if streams == super::HUMAN_DEFAULT {
            assert!(
                !section.contains("Human streams:"),
                "{} repeats the shared default",
                verb.name
            );
        } else {
            exceptions += 1;
            let description = super::describe_human(streams);
            assert!(
                section.contains(&description),
                "{}: {description}",
                verb.name
            );
        }
    }
    assert_eq!(rendered.matches("Human streams: ").count(), exceptions);
}

#[test]
fn terminal_handoffs_are_named_with_their_condition() {
    let rendered = page();
    assert!(rendered.contains(
        "Human streams: stdout = `terminal`; stderr = `terminal`. This command hands the \
         terminal to its interactive client."
    ));
    assert!(rendered.contains(
        "On successful `--exec`, this command replaces itself with its interactive client, which owns stdout and stderr; if replacement fails under `--json`, the CLI emits one normal error envelope."
    ));

    let mut schema = schema::current();
    schema.verbs.retain(|verb| verb.name == "attach");
    schema.verbs[0]
        .output
        .as_mut()
        .unwrap()
        .human
        .as_mut()
        .unwrap()
        .terminal_on_exec = false;
    let rendered_without_condition = super::render_schema(&schema).unwrap();
    assert!(
        !rendered_without_condition.contains("On successful `--exec`"),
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
    assert_eq!(super::escape("a | b"), "a \\| b");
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
