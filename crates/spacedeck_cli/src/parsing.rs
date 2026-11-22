//! Run-argument normalization and public line parsing.

use super::args::{Cli, Command, RunArgs};
use clap::Parser as _;
use std::ffi::OsString;

/// Parses a command line, reading `run`'s own flags wherever the design lets them be.
///
/// `run` takes its host set as the first word, and the command as the words
/// after it, with `trailing_var_arg` so the command's argv is preserved
/// exactly. That made every spacedeck flag written after the set part of the
/// remote command: the documented drift example `run @work --diff -- cat …`
/// sent `--diff --` to the hosts, and `run nas --json uptime` gave an agent
/// prose while the fleet ran `--json uptime`. Every other verb accepts a
/// trailing `--json`, so the placement was a trap rather than a convention.
///
/// The rule is: the words between the set and the command that
/// are `run`'s own flags (with their values) are spacedeck's, and the command
/// starts at the first word that is not one of them, or after `--`. The
/// line is re-parsed with those flags moved before the set, so clap applies
/// every conflict, value parser and error exactly as it would have there.
/// A word that starts with a dash and is not a `run` flag is left in place,
/// where `RunArgs::target` refuses it, because a command beginning with a
/// dash is written after `--`.
///
/// `--on` is not lifted: with a set already given it would name a second one.
///
/// # Errors
///
/// clap's own error for the line, which the caller prints and exits with.
pub fn parse_from<I, T>(raw: I) -> Result<Cli, clap::Error>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let raw: Vec<OsString> = raw.into_iter().map(Into::into).collect();
    let cli = Cli::try_parse_from(&raw)?;
    let Some(Command::Run(args)) = &cli.command else {
        return Ok(cli);
    };
    let refusal = unseparated_dash_after_on(&raw, args);
    let separated_on = args.on.is_some() && word_before_command(&raw, args) == Some("--");
    let mut cli = match hoisted_run_line(&raw, args) {
        Some(hoisted) => reparse_hoisted(hoisted)?,
        None => cli,
    };
    mark_run_line(&mut cli, refusal, separated_on);
    Ok(cli)
}

/// Parses the hoisted line, refusing it when a lifted flag took the only
/// word there was to run as its value.
fn reparse_hoisted(hoisted: Hoisted) -> Result<Cli, clap::Error> {
    let Hoisted {
        line,
        value_took_command,
    } = hoisted;
    let mut cli = Cli::try_parse_from(line)?;
    if let Some(Command::Run(args)) = &cli.command {
        // Only a refusal when that value left nothing to run: `run nas
        // --timeout uptime` read `uptime` as the timeout.
        let empty = args.argv.len() <= 1 && args.script.is_none();
        if let (true, Some((flag, value))) = (empty, value_took_command) {
            let refusal = format!(
                "{flag} took {value:?} as its value, so nothing is left to run; give \
                 {flag} its value first, as in `spacedeck run {} {flag} 30s {value}`",
                args.argv.first().map_or("<set>", String::as_str)
            );
            if let Some(Command::Run(args)) = &mut cli.command {
                args.line_refusal = Some(refusal);
            }
        }
    }
    Ok(cli)
}

/// Records on a parsed `run` the raw line's refusal, and whether its command
/// was separated by `--`.
fn mark_run_line(cli: &mut Cli, refusal: Option<String>, separated_on: bool) {
    if let Some(Command::Run(args)) = &mut cli.command {
        if let Some(refusal) = refusal {
            args.line_refusal = Some(refusal);
        }
        args.separated |= separated_on;
    }
}

/// For a `run` line, the command it would send, or why it is refused.
///
/// `None` for every other verb. Public, and hidden from the API docs, so the
/// documentation test can check an example the way the binary reads it —
/// flags lifted and a dash command refused — instead of re-deriving the rule.
///
/// # Errors
///
/// The refusal [`RunArgs::target`] would give.
#[doc(hidden)]
#[must_use]
pub fn run_payload(cli: &Cli) -> Option<Result<Vec<String>, String>> {
    match &cli.command {
        Some(Command::Run(args)) => Some(args.target().map(|(_, command)| command.to_vec())),
        _ => None,
    }
}

/// `run --on <set> --dif uptime`: the refusal for a dash command with no `--`.
///
/// clap swallows the `--` in `run --on nas -- --dif`, so after parsing the two
/// lines have the same `argv` and only the raw line can tell them apart: the
/// word just before the command is `--` or it is not. Without this, the `--on`
/// spelling sent a misspelt flag to the hosts that the first-word spelling
/// refuses.
fn unseparated_dash_after_on(raw: &[OsString], args: &RunArgs) -> Option<String> {
    let on = args.on.as_deref()?;
    let first = args.argv.first().filter(|word| word.starts_with('-'))?;
    if word_before_command(raw, args) == Some("--") {
        return None;
    }
    Some(dash_command_refusal(first, on))
}

/// The raw word just before `run`'s trailing words, when it is text.
fn word_before_command<'a>(raw: &'a [OsString], args: &RunArgs) -> Option<&'a str> {
    raw.len()
        .checked_sub(args.argv.len() + 1)
        .and_then(|index| raw.get(index))
        .and_then(|word| word.to_str())
}

/// The sentence for a word that starts with a dash where the command begins.
pub(super) fn dash_command_refusal(word: &str, set: &str) -> String {
    if word == "--on" || word.starts_with("--on=") {
        return format!("--on names the host set, and `{set}` already did; drop one of them");
    }
    format!(
        "{word:?} is not a flag `run` knows; a command that starts with a dash goes \
         after `--`, as in `spacedeck run {set} -- {word}`"
    )
}

/// A `run` line with its flags lifted in front of the set.
struct Hoisted {
    /// The rewritten command line.
    line: Vec<OsString>,
    /// The value-taking flag, and the value, when that value was the last word.
    value_took_command: Option<(String, String)>,
}

/// The command line with `run`'s flags moved from after the set to before it,
/// or `None` when there are none there to move.
fn hoisted_run_line(raw: &[OsString], args: &RunArgs) -> Option<Hoisted> {
    if args.on.is_some() {
        return None;
    }
    let (set, rest) = args.argv.split_first()?;
    if set.starts_with('-') {
        return None;
    }
    let flags = run_flag_words(rest);
    let taken = flags.last().map_or(0, |flag| flag.end);
    if taken == 0 {
        return None;
    }
    // `argv` is the tail of the raw line: `trailing_var_arg` takes every word
    // to the end. Anything else — a word that did not survive as UTF-8, say —
    // is left for the original parse to answer.
    let prefix_len = raw.len().checked_sub(args.argv.len())?;
    let (prefix, tail) = raw.split_at(prefix_len);
    if tail
        .iter()
        .zip(&args.argv)
        .any(|(raw, word)| raw.to_str() != Some(word.as_str()))
    {
        return None;
    }
    let mut line = lifted_prefix(prefix, rest, &flags);
    line.push(set.into());
    line.extend(rest[taken..].iter().map(Into::into));
    Some(Hoisted {
        line,
        value_took_command: value_took_command(&flags, rest),
    })
}

/// The words before the set, followed by the flags lifted from after it.
fn lifted_prefix(prefix: &[OsString], rest: &[String], flags: &[FlagWords]) -> Vec<OsString> {
    let mut line = prefix.to_vec();
    // `run -- nas --json uptime`: clap swallowed the `--` before the set, and
    // the lifted flags must not land after it.
    if line.last().is_some_and(|word| word == "--") {
        line.pop();
    }
    for flag in flags {
        let words = &rest[flag.start..flag.end];
        // A switch given on both sides (`run --json nas --json uptime`) is
        // one request, and clap would refuse the second copy.
        if !flag.takes_value && words.len() == 1 && line.iter().any(|w| w == words[0].as_str()) {
            continue;
        }
        line.extend(words.iter().map(Into::into));
    }
    line
}

/// The last lifted flag and its value, when that value was the line's last
/// word.
fn value_took_command(flags: &[FlagWords], rest: &[String]) -> Option<(String, String)> {
    flags
        .last()
        .filter(|flag| flag.takes_value && flag.end - flag.start == 2 && flag.end == rest.len())
        .map(|flag| (rest[flag.start].clone(), rest[flag.start + 1].clone()))
}

/// One `run` flag found after the set: the words it spans in the slice.
struct FlagWords {
    start: usize,
    end: usize,
    takes_value: bool,
}

/// The leading words of `words` that are `run`'s own flags and their values.
///
/// Read from clap's own description of `run` and of the global flags, so a flag
/// added to [`RunArgs`] is recognised here without a second list to forget.
fn run_flag_words(words: &[String]) -> Vec<FlagWords> {
    use clap::CommandFactory as _;

    let mut root = Cli::command();
    root.build();
    let Some(run) = root.find_subcommand("run") else {
        return Vec::new();
    };
    // (long name, short name, takes a value), for every flag but `--on`.
    let flags: Vec<(Option<&str>, Option<char>, bool)> = run
        .get_arguments()
        .chain(root.get_arguments().filter(|arg| arg.is_global_set()))
        .filter(|arg| !arg.is_positional() && arg.get_id() != "on")
        .map(|arg| {
            (
                arg.get_long(),
                arg.get_short(),
                arg.get_action().takes_values(),
            )
        })
        .collect();
    let mut found = Vec::new();
    let mut index = 0;
    while let Some(word) = words.get(index) {
        let takes_value = if let Some(long) = word.strip_prefix("--") {
            let (name, inline) = match long.split_once('=') {
                Some((name, _)) => (name, true),
                None => (long, false),
            };
            match flags
                .iter()
                .find(|(l, _, _)| !name.is_empty() && *l == Some(name))
            {
                Some((_, _, takes)) => *takes && !inline,
                None => break,
            }
        } else if let Some(short) = word.strip_prefix('-') {
            let mut chars = short.chars();
            match (chars.next(), chars.next()) {
                (Some(c), None) => match flags.iter().find(|(_, s, _)| *s == Some(c)) {
                    Some((_, _, takes)) => *takes,
                    None => break,
                },
                _ => break,
            }
        } else {
            break;
        };
        let end = (index + if takes_value { 2 } else { 1 }).min(words.len());
        found.push(FlagWords {
            start: index,
            end,
            takes_value,
        });
        index = end;
    }
    found
}
