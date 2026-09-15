//! Every `$ spacedeck …` console line, and every inline `` `spacedeck …` ``
//! span, in the pages listed in [`PAGES`] is parsed by the real CLI.
//!
//! Inline spans count too because a page can have no console lines at all: its
//! examples are prose spans, and a harness reading only `$` lines checked it
//! vacuously while claiming to cover it. Every page must yield at least one
//! example, so a page that stops matching fails rather than passing empty.
//!
//! The examples are what a reader types first, and a flag that was renamed
//! leaves them looking right and failing — the shape `docs/reference/cli.md` is
//! generated to prevent for the reference pages, applied to the prose ones that
//! cannot be generated because their value is the commentary around them.
//!
//! Parsing only. Nothing here contacts a host, no manifest has to exist, and a
//! placeholder like `<id>` is a perfectly good value as far as `clap` is
//! concerned. What this catches is a flag that no longer exists, a required
//! argument that was added, and a subcommand that was renamed.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

/// The pages whose examples are promises to a reader.
const PAGES: [&str; 2] = ["docs/automation.md", "README.md"];

fn repo_root() -> std::path::PathBuf {
    // `CARGO_MANIFEST_DIR` is `<root>/crates/spacedeck_cli`.
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("the crate lives two levels below the repository root")
        .to_path_buf()
}

/// Splits a command line the way a shell would, for the quoting the docs use.
fn split(line: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let mut started = false;

    for ch in line.chars() {
        if let Some(open) = quote {
            if ch == open {
                quote = None;
            } else {
                current.push(ch);
            }
            continue;
        }
        if ch == '\'' || ch == '"' {
            quote = Some(ch);
            started = true;
        } else if ch.is_whitespace() {
            if started || !current.is_empty() {
                out.push(std::mem::take(&mut current));
                started = false;
            }
        } else {
            current.push(ch);
        }
    }
    if started || !current.is_empty() {
        out.push(current);
    }
    out
}

/// Refuses a documented `run` the binary would refuse or misread.
///
/// The line goes through [`spacedeck_cli::parse_from`], which lifts `run`'s
/// flags written between the set and the command, so an
/// example is judged by the rule the binary applies rather than a copy of it.
/// Two things fail: a line `run` refuses (a dash command without `--`), and a
/// `--plan`, `--json` or `--stream` after the command word, which is sent to
/// the hosts — an example that looks like a plan and runs is the worst kind.
fn validate_intent(cli: &spacedeck_cli::Cli) -> Result<(), String> {
    let Some(payload) = spacedeck_cli::run_payload(cli) else {
        return Ok(());
    };
    let payload = payload?;
    if let Some(word) = payload
        .iter()
        .skip(1)
        .find(|word| matches!(word.as_str(), "--plan" | "--json" | "--stream"))
    {
        return Err(format!(
            "{word} after the command word is sent to the hosts; put it before the command"
        ));
    }
    Ok(())
}

/// Every `$ spacedeck …` line in the documentation, with trailing comments cut.
fn documented_lines() -> Vec<(String, String)> {
    let root = repo_root();
    let mut out = Vec::new();
    for page in PAGES {
        let text =
            std::fs::read_to_string(root.join(page)).unwrap_or_else(|e| panic!("{page}: {e}"));
        for raw in text.lines() {
            let line = raw.trim();
            let Some(rest) = line.strip_prefix("$ spacedeck") else {
                continue;
            };
            // A trailing `# …` is prose, and `| …` or `> …` is the reader's
            // own shell rather than an argument; `--` guards a payload whose
            // arguments may contain any of them. Redirection is cut for the
            // same reason a pipe is: `completions fish > somewhere` is the
            // honest way to document a command whose whole purpose is to be
            // captured, and the part after the `>` is not spacedeck's to parse.
            let trim_shell = |text: &str| {
                text.split('#')
                    .next()
                    .unwrap_or(text)
                    .split('|')
                    .next()
                    .unwrap_or(text)
                    .split('>')
                    .next()
                    .unwrap_or(text)
                    .to_owned()
            };
            let command = match rest.split_once(" -- ") {
                Some((before, after)) => format!("{} -- {}", trim_shell(before), trim_shell(after)),
                None => trim_shell(rest),
            };
            let command = command.trim().to_owned();
            if command.is_empty() {
                continue;
            }
            out.push((page.to_owned(), command));
        }
        // Inline spans, whole: a span is a complete command or it is prose
        // (`spacedeck <verb> --help`), and the placeholder check skips prose.
        // Per line and outside fences, so a ``` fence cannot shift which
        // segments are inside backticks.
        let mut fenced = false;
        for line in text.lines() {
            if line.trim_start().starts_with("```") {
                fenced = !fenced;
                continue;
            }
            if fenced {
                continue;
            }
            let segments: Vec<&str> = line.split('`').collect();
            // With an odd number of backticks the last span runs onto the next
            // line and is not whole; `take` drops it.
            let whole = segments.len() - usize::from(segments.len().is_multiple_of(2));
            for span in segments[..whole].iter().skip(1).step_by(2) {
                let Some(rest) = span.strip_prefix("spacedeck ") else {
                    continue;
                };
                if rest.contains("<verb>") || rest.contains('…') {
                    continue;
                }
                out.push((page.to_owned(), rest.trim().to_owned()));
            }
        }
    }
    for page in PAGES {
        assert!(
            out.iter().any(|(p, _)| p == page),
            "{page} yielded no example, so it would be checked vacuously"
        );
    }
    out
}

#[test]
fn every_documented_command_line_parses() {
    let lines = documented_lines();
    assert!(
        lines
            .iter()
            .any(|(page, command)| page.ends_with("automation.md")
                && command == "submit ppo-sweep.toml --plan"),
        "the inline-span extractor missed the automation guide's submit example"
    );
    assert!(
        lines.len() >= 10,
        "the extractor found {} lines, which means it stopped matching the docs \
         rather than that the docs stopped having examples",
        lines.len()
    );

    let mut broken = Vec::new();
    for (page, command) in &lines {
        let mut argv = vec!["spacedeck".to_owned()];
        argv.extend(split(command));
        match spacedeck_cli::parse_from(&argv) {
            Ok(cli) => {
                if let Err(error) = validate_intent(&cli) {
                    broken.push(format!("{page}: `spacedeck {command}` — {error}"));
                }
            }
            // `DisplayHelp` and friends are clap answering, not refusing.
            Err(error)
                if matches!(
                    error.kind(),
                    clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
                ) => {}
            Err(error) => broken.push(format!(
                "{page}: `spacedeck {command}` — {}",
                first_line(&error)
            )),
        }
    }

    assert!(
        broken.is_empty(),
        "documented commands the CLI rejects:\n{}",
        broken.join("\n")
    );
}

#[test]
fn documented_examples_are_judged_by_the_lifting_parser() {
    let parse = |words: &[&str]| {
        spacedeck_cli::parse_from(std::iter::once("spacedeck").chain(words.iter().copied()))
            .expect("parses")
    };
    // `--script` after the set belongs to spacedeck, not the remote command.
    let lifted = parse(&["run", "@host", "--script", "-"]);
    assert_eq!(spacedeck_cli::run_payload(&lifted), Some(Ok(Vec::new())));
    assert!(validate_intent(&lifted).is_ok());

    assert!(validate_intent(&parse(&["run", "--script", "-", "--on", "@host"])).is_ok());
    assert!(validate_intent(&parse(&["run", "@host", "echo", "--script"])).is_ok());
    assert!(validate_intent(&parse(&["run", "@host", "--", "--script", "-"])).is_ok());

    // A dash command without `--` is refused, with or without `--on`.
    assert!(validate_intent(&parse(&["run", "@host", "--dif", "x"])).is_err());
    assert!(validate_intent(&parse(&["run", "--on", "@host", "--dif", "x"])).is_err());
    // A plan flag after the command word would run for real.
    assert!(validate_intent(&parse(&["run", "@host", "uptime", "--plan"])).is_err());
}

fn first_line(error: &clap::Error) -> String {
    error
        .to_string()
        .lines()
        .next()
        .unwrap_or_default()
        .to_owned()
}
