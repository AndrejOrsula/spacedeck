//! The `GeneratedDoc` contract, and the pragma splice that enforces it.
//!
//! A generated page is a hand-written page with one machine-owned region in it.
//! Everything outside the pragmas belongs to whoever wrote the prose, and this
//! module's whole job is to leave it alone while replacing what is between them.
//!
//! Three properties, and each one exists because its absence is a way for a
//! reference page to lie:
//!
//! - **idempotent** — two `--mode write` runs agree byte for byte, so `--mode
//!   check` can be a comparison of every byte rather than a fuzzy match;
//! - **framing-preserving** — the author's prose, headings and the final newline
//!   survive a regeneration;
//! - **fail-closed** — a missing page, a missing pragma, a doubled pragma and a
//!   generator that cannot read its source of truth are all errors, in every
//!   mode. Silently writing an empty region would produce a page that looks
//!   maintained and documents nothing.

use crate::error::{Error, Result};
use std::fs;
use std::path::{Path, PathBuf};

/// One generated documentation region.
///
/// Adding a generator is this trait plus one line in
/// [`generators`](crate::generate_all::generators).
pub trait GeneratedDoc {
    /// Where the output lives, relative to the repository root.
    #[must_use]
    fn path(&self) -> &'static str;

    /// The pragma label. Output is written between
    /// `<!-- Begin auto-generated {label} -->` and `<!-- End … -->`.
    #[must_use]
    fn label(&self) -> &'static str;

    /// The content between the pragmas.
    ///
    /// # Errors
    ///
    /// Whatever the generator cannot determine from the code it reads. Errors
    /// are fatal in every mode.
    fn render(&self) -> Result<String>;
}

/// What `generate-all` does to the pages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Mode {
    /// Rewrite each page's generated region in place.
    Write,
    /// Compare each page against what would be written, and fail on any
    /// difference. This is the gate.
    Check,
    /// Print what each generator produces, touching nothing.
    DryRun,
}

/// What one generator did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The page on disk already matched (`Write` and `Check`).
    Unchanged,
    /// The page was rewritten (`Write` only).
    Updated,
    /// The content went to standard output (`DryRun` only).
    Printed,
}

/// The repository root, derived from this crate's manifest directory.
///
/// Not the current directory: `cargo dev` can be run from anywhere in the tree,
/// and a generator that resolved paths against the shell's cwd would write the
/// pages into whichever subdirectory happened to be current.
#[must_use]
pub fn repo_root() -> PathBuf {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest
        .parent()
        .and_then(Path::parent)
        .map_or(manifest.clone(), ToOwned::to_owned)
}

/// The opening pragma for `label`.
fn begin_pragma(label: &str) -> String {
    format!("<!-- Begin auto-generated {label} -->")
}

/// The closing pragma for `label`.
fn end_pragma(label: &str) -> String {
    format!("<!-- End auto-generated {label} -->")
}

/// Runs one generator under `mode`.
///
/// # Errors
///
/// [`Error::Unclassifiable`] if the generator cannot read its source of truth,
/// [`Error::Io`] if the page cannot be read or written, [`Error::Pragma`] if the
/// page's pragmas are missing or duplicated, and [`Error::Drift`] under
/// [`Mode::Check`] when the page does not match.
pub fn run_one(doc: &dyn GeneratedDoc, mode: Mode) -> Result<Outcome> {
    run_one_at(doc, mode, &repo_root())
}

/// Runs one generator with an explicit repository root.
///
/// Keeping the root as an argument at this seam makes page and pragma failures
/// testable without changing the command's repository-root behaviour. The
/// production entry point above always supplies [`repo_root`].
fn run_one_at(doc: &dyn GeneratedDoc, mode: Mode, root: &Path) -> Result<Outcome> {
    let content = doc.render()?;
    guard_no_pragma(doc, &content)?;

    // Dry-run is read-only, but it is still a page validation mode. Reading
    // and splicing before the branch makes missing, malformed and reversed
    // pragmas fail in every mode instead of letting dry-run print a plausible
    // fragment for a page that could never be regenerated.
    let path = root.join(doc.path());
    let existing = fs::read_to_string(&path).map_err(|io| Error::io(doc.path(), io))?;
    let wanted = normalise_final_newline(&splice(doc, &existing, &content)?);

    if mode == Mode::DryRun {
        print_dry_run(doc, &content);
        return Ok(Outcome::Printed);
    }

    settle(doc, mode, &path, &existing, &wanted)
}

/// Prints one page's generated region under a header naming the page.
fn print_dry_run(doc: &dyn GeneratedDoc, content: &str) {
    println!("===== {} =====", doc.path());
    print!("{content}");
    if !content.ends_with('\n') {
        println!();
    }
}

/// Writes or checks the page at `path` once `wanted` is known to differ or not.
fn settle(
    doc: &dyn GeneratedDoc,
    mode: Mode,
    path: &Path,
    existing: &str,
    wanted: &str,
) -> Result<Outcome> {
    if existing == wanted {
        return Ok(Outcome::Unchanged);
    }
    match mode {
        Mode::Write => {
            fs::write(path, wanted).map_err(|io| Error::io(doc.path(), io))?;
            Ok(Outcome::Updated)
        }
        Mode::Check => Err(Error::Drift {
            path: doc.path().to_owned(),
            first_difference: first_difference(existing, wanted),
        }),
        Mode::DryRun => unreachable_dry_run(),
    }
}

/// `DryRun` returned above; this keeps the match exhaustive without a `panic!`,
/// which the workspace lints forbid.
fn unreachable_dry_run() -> Result<Outcome> {
    Err(Error::unclassifiable(
        "generate-all",
        "dry-run reached the write path, which cannot happen",
    ))
}

/// Rejects rendered content that carries a pragma of its own.
///
/// A generator that emitted `<!-- End auto-generated cli -->` inside its own
/// region would make the next run's splice cut in the wrong place — and would do
/// it silently, because the result is still a well-formed page.
fn guard_no_pragma(doc: &dyn GeneratedDoc, content: &str) -> Result<()> {
    for marker in [begin_pragma(doc.label()), end_pragma(doc.label())] {
        if content.contains(&marker) {
            return Err(Error::Pragma {
                path: doc.path().to_owned(),
                detail: format!(
                    "the content rendered for `{}` contains an auto-generated pragma; \
                     the splice would then cut in the wrong place",
                    doc.label()
                ),
            });
        }
    }
    Ok(())
}

/// Ends a page with exactly one newline.
///
/// This is the one byte of framing the author does not get to decide. The splice
/// copies the page's framing from disk, final newline included, so a page whose
/// last byte had been stripped would produce expected bytes that were also
/// missing it and `--mode check` would compare them equal — consistent, but with
/// a byte of formatting left unenforced that every diff tool complains about.
fn normalise_final_newline(page: &str) -> String {
    format!("{}\n", page.trim_end_matches('\n'))
}

/// Builds the bytes the page should hold: its own framing, with `content`
/// between the pragmas.
fn splice(doc: &dyn GeneratedDoc, existing: &str, content: &str) -> Result<String> {
    let begin = begin_pragma(doc.label());
    let end = end_pragma(doc.label());
    let begin_at = sole_line(doc, existing, &begin)?;
    let end_at = sole_line(doc, existing, &end)?;

    if end_at <= begin_at {
        return Err(Error::Pragma {
            path: doc.path().to_owned(),
            detail: format!(
                "the `End auto-generated {}` pragma comes before the `Begin` one",
                doc.label()
            ),
        });
    }

    // Keep the author's original line endings outside the owned region.
    let lines: Vec<&str> = existing.split_inclusive('\n').collect();
    let mut out = lines[..=begin_at].concat();
    // A blank line either side, so a heading on the line straight after the
    // pragma still renders as a heading rather than being swallowed by the HTML
    // comment above it.
    out.push('\n');
    out.push_str(content.trim_end_matches('\n'));
    out.push_str("\n\n");
    out.extend(lines[end_at..].iter().copied());
    Ok(out)
}

/// The index of the sole line that *is* `marker`, after trimming.
///
/// Requiring the marker to own its line is what makes the splice unambiguous: a
/// pragma sharing a line with prose would have that prose deleted, and a
/// duplicated pragma has no single correct answer.
fn sole_line(doc: &dyn GeneratedDoc, page: &str, marker: &str) -> Result<usize> {
    let occurrences = page.matches(marker).count();
    if occurrences > 1 {
        return Err(Error::Pragma {
            path: doc.path().to_owned(),
            detail: format!("`{marker}` appears {occurrences} times; it must appear exactly once"),
        });
    }
    let matches: Vec<usize> = page
        .lines()
        .enumerate()
        .filter(|(_, line)| line.trim() == marker)
        .map(|(index, _)| index)
        .collect();

    match matches.as_slice() {
        [line] => Ok(*line),
        [] if page.contains(marker) => Err(Error::Pragma {
            path: doc.path().to_owned(),
            detail: format!("`{marker}` shares its line with other text"),
        }),
        [] => Err(Error::Pragma {
            path: doc.path().to_owned(),
            detail: format!("`{marker}` is missing"),
        }),
        many => Err(Error::Pragma {
            path: doc.path().to_owned(),
            detail: format!(
                "`{marker}` appears {} times; it must appear exactly once",
                many.len()
            ),
        }),
    }
}

/// Quotes the first line that differs, both ways.
///
/// A diff of the whole page in CI output is unreadable; the first differing line
/// is almost always the answer, and the run mode that fixes it is in the error
/// message above.
fn first_difference(existing: &str, wanted: &str) -> String {
    const ABSENT: &str = "<no such line — the file ends before it>";
    let mut have = existing.lines();
    let mut want = wanted.lines();
    let mut line = 0;
    loop {
        line += 1;
        match (have.next(), want.next()) {
            (None, None) => return "the pages differ only in trailing newlines".to_owned(),
            (a, b) if a == b => {}
            (a, b) => {
                return format!(
                    "line {line}:\n  on disk:   {}\n  generated: {}",
                    a.unwrap_or(ABSENT),
                    b.unwrap_or(ABSENT)
                );
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "generated_doc_tests.rs"]
pub(crate) mod tests;
