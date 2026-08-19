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
use std::path::PathBuf;

/// One generated documentation region.
///
/// Adding a generator is this trait plus one line in
/// [`generators`](crate::generate_all::generators).
pub trait GeneratedDoc {
    /// Where the output lives, relative to the repository root.
    fn path(&self) -> &'static str;

    /// The pragma label. Output is written between
    /// `<!-- Begin auto-generated {label} -->` and `<!-- End … -->`.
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
pub fn repo_root() -> PathBuf {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest
        .parent()
        .and_then(std::path::Path::parent)
        .map_or(manifest.clone(), std::borrow::ToOwned::to_owned)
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
    let content = doc.render()?;
    guard_no_pragma(doc, &content)?;

    if mode == Mode::DryRun {
        println!("===== {} =====", doc.path());
        print!("{content}");
        if !content.ends_with('\n') {
            println!();
        }
        return Ok(Outcome::Printed);
    }

    let path = repo_root().join(doc.path());
    let existing = std::fs::read_to_string(&path).map_err(|io| Error::io(doc.path(), io))?;
    let wanted = normalise_final_newline(&splice(doc, &existing, &content)?);

    if existing == wanted {
        return Ok(Outcome::Unchanged);
    }
    match mode {
        Mode::Write => {
            std::fs::write(&path, &wanted).map_err(|io| Error::io(doc.path(), io))?;
            Ok(Outcome::Updated)
        }
        Mode::Check => Err(Error::Drift {
            path: doc.path().to_owned(),
            first_difference: first_difference(&existing, &wanted),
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

    let lines: Vec<&str> = existing.lines().collect();
    let mut out = String::new();
    for line in &lines[..=begin_at] {
        out.push_str(line);
        out.push('\n');
    }
    // A blank line either side, so a heading on the line straight after the
    // pragma still renders as a heading rather than being swallowed by the HTML
    // comment above it.
    out.push('\n');
    out.push_str(content.trim_end_matches('\n'));
    out.push_str("\n\n");
    for line in &lines[end_at..] {
        out.push_str(line);
        out.push('\n');
    }
    Ok(out)
}

/// The index of the sole line that *is* `marker`, after trimming.
///
/// Requiring the marker to own its line is what makes the splice unambiguous: a
/// pragma sharing a line with prose would have that prose deleted, and a
/// duplicated pragma has no single correct answer.
fn sole_line(doc: &dyn GeneratedDoc, page: &str, marker: &str) -> Result<usize> {
    let matches: Vec<usize> = page
        .lines()
        .enumerate()
        .filter(|(_, line)| line.trim() == marker)
        .map(|(index, _)| index)
        .collect();

    match matches.len() {
        1 => Ok(matches[0]),
        0 if page.contains(marker) => Err(Error::Pragma {
            path: doc.path().to_owned(),
            detail: format!("`{marker}` shares its line with other text"),
        }),
        0 => Err(Error::Pragma {
            path: doc.path().to_owned(),
            detail: format!("`{marker}` is missing"),
        }),
        n => Err(Error::Pragma {
            path: doc.path().to_owned(),
            detail: format!("`{marker}` appears {n} times; it must appear exactly once"),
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
                )
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    /// A page whose region holds `body`, verbatim between the pragmas.
    #[derive(Debug)]
    struct Fake(&'static str);

    impl GeneratedDoc for Fake {
        fn path(&self) -> &'static str {
            "docs/reference/fake.md"
        }
        fn label(&self) -> &'static str {
            "fake"
        }
        fn render(&self) -> Result<String> {
            Ok(self.0.to_owned())
        }
    }

    const PAGE: &str = "\
# Title

Prose above.

<!-- Begin auto-generated fake -->

old body

<!-- End auto-generated fake -->

Prose below.
";

    #[test]
    fn splice_replaces_the_region_and_leaves_every_other_byte_alone() {
        let out = splice(&Fake("new body"), PAGE, "new body").unwrap();
        assert!(out.contains("Prose above."));
        assert!(out.contains("Prose below."));
        assert!(out.contains("new body"));
        assert!(!out.contains("old body"));
    }

    #[test]
    fn splicing_twice_produces_the_same_bytes() {
        let once = splice(&Fake("body"), PAGE, "body").unwrap();
        let twice = splice(&Fake("body"), &once, "body").unwrap();
        assert_eq!(once, twice, "the splice must be idempotent");
    }

    #[test]
    fn a_heading_first_in_the_region_still_renders_as_a_heading() {
        let out = splice(&Fake("## Heading"), PAGE, "## Heading").unwrap();
        assert!(
            out.contains("<!-- Begin auto-generated fake -->\n\n## Heading"),
            "a heading must not sit on the line straight after the pragma: {out}"
        );
    }

    #[test]
    fn splice_refuses_a_page_without_pragmas() {
        let error = splice(&Fake("body"), "# Title\n\nNothing here.\n", "body").unwrap_err();
        assert!(
            matches!(error, Error::Pragma { .. }),
            "expected a pragma error, got {error:?}"
        );
    }

    #[test]
    fn splice_refuses_a_doubled_pragma() {
        let doubled = format!("{PAGE}\n<!-- Begin auto-generated fake -->\n");
        let error = splice(&Fake("body"), &doubled, "body").unwrap_err();
        assert!(
            matches!(error, Error::Pragma { .. }),
            "expected a pragma error, got {error:?}"
        );
    }

    #[test]
    fn splice_refuses_a_pragma_sharing_its_line_with_prose() {
        let inline = "# Title\n\ntext <!-- Begin auto-generated fake --> more\n\
                      <!-- End auto-generated fake -->\n";
        let error = splice(&Fake("body"), inline, "body").unwrap_err();
        match error {
            Error::Pragma { detail, .. } => assert!(detail.contains("shares its line")),
            other => panic!("expected a pragma error, got {other:?}"),
        }
    }

    #[test]
    fn splice_refuses_pragmas_in_the_wrong_order() {
        let reversed = "<!-- End auto-generated fake -->\n\n\
                        <!-- Begin auto-generated fake -->\n";
        let error = splice(&Fake("body"), reversed, "body").unwrap_err();
        match error {
            Error::Pragma { detail, .. } => assert!(detail.contains("before the `Begin`")),
            other => panic!("expected a pragma error, got {other:?}"),
        }
    }

    #[test]
    fn a_generator_that_emits_its_own_pragma_is_refused() {
        let hostile = Fake("body\n<!-- End auto-generated fake -->\nsmuggled");
        let error = guard_no_pragma(&hostile, hostile.0).unwrap_err();
        assert!(
            matches!(error, Error::Pragma { .. }),
            "expected a pragma error, got {error:?}"
        );
    }

    #[test]
    fn the_reported_difference_names_the_first_differing_line() {
        let report = first_difference("a\nb\nc\n", "a\nB\nc\n");
        assert!(report.contains("line 2"), "{report}");
        assert!(report.contains("on disk:   b"), "{report}");
        assert!(report.contains("generated: B"), "{report}");
    }

    #[test]
    fn the_repository_root_is_the_directory_holding_the_workspace_manifest() {
        assert!(
            repo_root().join("Cargo.toml").is_file(),
            "repo_root() must point at the workspace, not at this crate"
        );
    }
}
