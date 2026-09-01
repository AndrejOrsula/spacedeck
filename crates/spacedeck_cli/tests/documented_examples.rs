//! Every `spacedeck …` line in the documentation is parsed by the real CLI.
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

use clap::Parser as _;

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
    }
    out
}

#[test]
fn every_documented_command_line_parses() {
    let lines = documented_lines();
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
        if let Err(error) = spacedeck_cli::Cli::try_parse_from(&argv) {
            // `DisplayHelp` and friends are clap answering, not refusing.
            if matches!(
                error.kind(),
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
            ) {
                continue;
            }
            broken.push(format!(
                "{page}: `spacedeck {command}` — {}",
                first_line(&error)
            ));
        }
    }

    assert!(
        broken.is_empty(),
        "documented commands the CLI rejects:\n{}",
        broken.join("\n")
    );
}

fn first_line(error: &clap::Error) -> String {
    error
        .to_string()
        .lines()
        .next()
        .unwrap_or_default()
        .to_owned()
}
