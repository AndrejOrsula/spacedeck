//! Typed intent checks for the command examples in the prose documentation.

#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use crate::args::{Command, RunArgs};
use std::iter;
use std::path::Path;

const AGENT_SCRIPT_EXAMPLE: &str = "$ spacedeck run --script - --on lab";

fn run_args<const N: usize>(words: [&str; N]) -> RunArgs {
    let mut argv = Vec::with_capacity(N + 1);
    argv.push("spacedeck");
    argv.extend(words);
    // The binary's own parser, which lifts `run` flags written after the set;
    // `Cli::try_parse_from` alone would not.
    let cli = super::parse_from(argv).expect("documented run command should parse");
    match cli.command {
        Some(Command::Run(parsed)) => parsed,
        other => panic!("expected run command, got {other:?}"),
    }
}

#[test]
fn documented_stdin_script_example_has_script_intent_in_typed_args() {
    assert!(
        include_str!("../../../docs/automation.md")
            .lines()
            .any(|line| line.trim_start().starts_with(AGENT_SCRIPT_EXAMPLE))
    );

    let args = run_args(["run", "--script", "-", "--on", "lab"]);
    assert_eq!(args.on.as_deref(), Some("lab"));
    assert_eq!(args.script.as_deref(), Some(Path::new("-")));
    assert!(args.argv.is_empty());

    let (host_set, payload) = args.target().expect("script intent");
    assert_eq!(host_set, "lab");
    assert!(payload.is_empty());
}

/// A trailing `--script -` selects stdin as the script source, even after the
/// host set.
#[test]
fn a_script_flag_after_the_set_is_spacedecks_flag() {
    let args = run_args(["run", "@queues", "--script", "-"]);
    assert_eq!(args.script.as_deref(), Some(Path::new("-")));
    let (host_set, payload) = args.target().expect("typed target");
    assert_eq!(host_set, "@queues");
    assert!(payload.is_empty());
}

#[test]
fn payload_flags_remain_payload_after_typed_boundary() {
    let args = run_args(["run", "@queues", "echo", "--script"]);
    let (_, payload) = args.target().expect("payload intent");
    assert_eq!(payload, ["echo", "--script"]);

    let args = run_args(["run", "@queues", "--", "--script", "-"]);
    assert!(args.script.is_none());
    let (_, payload) = args.target().expect("explicit payload boundary");
    assert_eq!(payload, ["--script", "-"]);

    let args = run_args(["run", "--on", "@queues", "--", "--script", "-"]);
    let (_, payload) = args.target().expect("explicit -- with --on");
    assert_eq!(payload, ["--script", "-"]);
}

/// Every `spacedeck run …` example in the prose and generated documentation
/// parses to a command that does not start with a dash, so no example hands a
/// spacedeck flag to the remote shell whichever rule a reader assumes.
#[test]
fn every_documented_run_example_keeps_spacedeck_flags_out_of_the_command() {
    let sources = [
        include_str!("../../../README.md"),
        include_str!("../../../docs/automation.md"),
        include_str!("../../../docs/reference/cli.md"),
    ];
    let mut checked = 0;
    let source_lines = sources.iter().flat_map(|text| text.lines());
    for line in source_lines {
        let run_examples = line
            .match_indices("run @")
            .chain(line.match_indices("run --"));
        for (index, _) in run_examples {
            let Some(example) = run_example(&line[index..]) else {
                continue;
            };
            if check_run_example(&example) {
                checked += 1;
            }
        }
    }
    assert!(checked > 0, "no run example was found to check");
}

/// The example a documented `run` mention starts, unless it is a placeholder
/// or a prose fragment.
fn run_example(rest: &str) -> Option<String> {
    let example: String = rest
        .chars()
        .take_while(|c| *c != '`' && *c != '#' && *c != '|')
        .collect();
    let words: Vec<&str> = example.split_whitespace().collect();
    // Placeholders and prose fragments are not commands.
    if words.len() < 3 || words.iter().any(|w| w.contains('<') || w.contains('…')) {
        return None;
    }
    Some(example)
}

/// Asserts that a documented example's command does not start with a dash;
/// true when it parsed to a `run` with a target to check.
fn check_run_example(example: &str) -> bool {
    let words: Vec<&str> = example.split_whitespace().collect();
    let argument_vector = iter::once("spacedeck").chain(words.iter().copied());
    let Ok(cli) = super::parse_from(argument_vector) else {
        return false;
    };
    let Some(Command::Run(args)) = cli.command else {
        return false;
    };
    let Ok((_, payload)) = args.target() else {
        return false;
    };
    // A literal `-- --flag` is a deliberate dash command.
    let dashed = words
        .windows(2)
        .any(|w| w[0] == "--" && w[1].starts_with('-'));
    assert!(
        dashed || payload.first().is_none_or(|w| !w.starts_with('-')),
        "{example:?} sends {payload:?}"
    );
    true
}

/// The drift example as written in `run --help` and `docs/automation.md`.
#[test]
fn the_documented_diff_example_diffs_whichever_side_the_flag_is_on() {
    for words in [
        ["run", "--diff", "@work", "--", "cat", "/etc/os-release"],
        ["run", "@work", "--diff", "--", "cat", "/etc/os-release"],
    ] {
        let args = run_args(words);
        assert!(args.diff, "{words:?}");
        let (set, payload) = args.target().expect("target");
        assert_eq!(set, "@work");
        assert_eq!(payload, ["cat", "/etc/os-release"]);
    }
    assert!(
        include_str!("../../../docs/automation.md")
            .lines()
            .any(|line| line == "$ spacedeck run --diff @work -- cat /etc/os-release")
    );
}
