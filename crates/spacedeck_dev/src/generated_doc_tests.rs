use super::{GeneratedDoc, Mode, Outcome};
use crate::error::{Error, Result};
use std::io::ErrorKind;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{env, fs, process};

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

static NEXT_FIXTURE: AtomicU64 = AtomicU64::new(0);

fn fixture_root() -> PathBuf {
    loop {
        let number = NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed);
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-dev-generated-doc-{}-{number}",
            process::id()
        ));
        match fs::create_dir(&root) {
            Ok(()) => return root,
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            Err(error) => panic!("cannot create test fixture root {root:?}: {error}"),
        }
    }
}

struct Fixture {
    root: PathBuf,
    page: PathBuf,
}

impl Fixture {
    fn with_page(contents: &str) -> Self {
        let root = fixture_root();
        let page = root.join("docs/reference/fake.md");
        fs::create_dir_all(page.parent().unwrap()).unwrap();
        fs::write(&page, contents).unwrap();
        Self { root, page }
    }

    fn without_page() -> Self {
        let root = fixture_root();
        let page = root.join("docs/reference/fake.md");
        fs::create_dir_all(page.parent().unwrap()).unwrap();
        Self { root, page }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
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
    let out = super::splice(&Fake("new body"), PAGE, "new body").unwrap();
    assert!(out.contains("Prose above."));
    assert!(out.contains("Prose below."));
    assert!(out.contains("new body"));
    assert!(!out.contains("old body"));
}

#[test]
fn write_preserves_crlf_framing_bytes_outside_the_generated_region() {
    let prefix = "# Title\r\n\r\nProse above: é.\r\n\r\n<!-- Begin auto-generated fake -->\r\n";
    let suffix = "<!-- End auto-generated fake -->\r\n\r\nProse below: λ.\r\n";
    let fixture = Fixture::with_page(&format!("{prefix}\r\nold body\r\n\r\n{suffix}"));
    assert_eq!(
        super::run_one_at(&Fake("new body"), Mode::Write, &fixture.root).unwrap(),
        Outcome::Updated
    );
    let bytes = fs::read(&fixture.page).unwrap();
    assert!(
        bytes.starts_with(prefix.as_bytes()),
        "write changed prose prefix bytes"
    );
    assert!(
        bytes.ends_with(suffix.as_bytes()),
        "write changed prose suffix bytes"
    );
    assert_eq!(
        super::run_one_at(&Fake("new body"), Mode::Check, &fixture.root).unwrap(),
        Outcome::Unchanged
    );
    assert_eq!(
        super::run_one_at(&Fake("new body"), Mode::Write, &fixture.root).unwrap(),
        Outcome::Unchanged
    );
}

#[test]
fn splicing_twice_produces_the_same_bytes() {
    let once = super::splice(&Fake("body"), PAGE, "body").unwrap();
    let twice = super::splice(&Fake("body"), &once, "body").unwrap();
    assert_eq!(once, twice, "the splice must be idempotent");
}

#[test]
fn a_heading_first_in_the_region_still_renders_as_a_heading() {
    let out = super::splice(&Fake("## Heading"), PAGE, "## Heading").unwrap();
    assert!(
        out.contains("<!-- Begin auto-generated fake -->\n\n## Heading"),
        "a heading must not sit on the line straight after the pragma: {out}"
    );
}

#[test]
fn splice_refuses_a_page_without_pragmas() {
    let error = super::splice(&Fake("body"), "# Title\n\nNothing here.\n", "body").unwrap_err();
    assert!(
        matches!(error, Error::Pragma { .. }),
        "expected a pragma error, got {error:?}"
    );
}

#[test]
fn splice_refuses_a_doubled_pragma() {
    let doubled = format!("{PAGE}\n<!-- Begin auto-generated fake -->\n");
    let error = super::splice(&Fake("body"), &doubled, "body").unwrap_err();
    assert!(
        matches!(error, Error::Pragma { .. }),
        "expected a pragma error, got {error:?}"
    );
}

#[test]
fn splice_refuses_a_pragma_sharing_its_line_with_prose() {
    let inline = "# Title\n\ntext <!-- Begin auto-generated fake --> more\n\
                      <!-- End auto-generated fake -->\n";
    let error = super::splice(&Fake("body"), inline, "body").unwrap_err();
    match error {
        Error::Pragma { detail, .. } => assert!(detail.contains("shares its line")),
        other => panic!("expected a pragma error, got {other:?}"),
    }
}

#[test]
fn splice_refuses_pragmas_in_the_wrong_order() {
    let reversed = "<!-- End auto-generated fake -->\n\n\
                        <!-- Begin auto-generated fake -->\n";
    let error = super::splice(&Fake("body"), reversed, "body").unwrap_err();
    match error {
        Error::Pragma { detail, .. } => assert!(detail.contains("before the `Begin`")),
        other => panic!("expected a pragma error, got {other:?}"),
    }
}

#[test]
fn a_generator_that_emits_its_own_pragma_is_refused() {
    let hostile = Fake("body\n<!-- End auto-generated fake -->\nsmuggled");
    let error = super::guard_no_pragma(&hostile, hostile.0).unwrap_err();
    assert!(
        matches!(error, Error::Pragma { .. }),
        "expected a pragma error, got {error:?}"
    );
}

#[test]
fn dry_run_validates_the_page_without_writing_it() {
    let fixture = Fixture::with_page(PAGE);
    let before = fs::read_to_string(&fixture.page).unwrap();
    let outcome = super::run_one_at(&Fake("new body"), Mode::DryRun, &fixture.root).unwrap();
    assert_eq!(outcome, Outcome::Printed);
    assert_eq!(fs::read_to_string(&fixture.page).unwrap(), before);
}

/// Runs the probe test `name` alone in a child of this test binary and
/// returns its standard output, failing when the child test failed.
pub(crate) fn probe_stdout(name: &str) -> String {
    let output = Command::new(env::current_exe().unwrap())
        .args(["--exact", name, "--nocapture"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "child test failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn dry_run_output_probe() {
    super::print_dry_run(&Fake("body without a newline"), "body without a newline");
    super::print_dry_run(&Fake("body with a newline"), "body with a newline\n");
}

#[test]
fn dry_run_prints_its_page_header_body_and_final_newline() {
    let stdout = probe_stdout("generated_doc::tests::dry_run_output_probe");
    assert!(
        stdout.contains(concat!(
            "===== docs/reference/fake.md =====\n",
            "body without a newline\n",
            "===== docs/reference/fake.md =====\n",
            "body with a newline\n",
        )),
        "dry-run output lacked exact page framing: {stdout:?}"
    );
    assert!(
        !stdout.contains("body with a newline\n\n"),
        "dry-run added a second final newline: {stdout:?}"
    );
}

#[test]
fn every_mode_refuses_a_missing_page() {
    let fixture = Fixture::without_page();
    for mode in [Mode::DryRun, Mode::Check, Mode::Write] {
        let error = super::run_one_at(&Fake("body"), mode, &fixture.root).unwrap_err();
        match error {
            Error::Io { path, .. } => assert_eq!(path, "docs/reference/fake.md"),
            other => panic!("expected page I/O error in {mode:?}, got {other:?}"),
        }
    }
}

#[test]
fn every_mode_refuses_missing_duplicate_reversed_and_malformed_pragmas() {
    let pages = [
        ("missing", "# Title\n"),
        (
            "duplicate",
            "<!-- Begin auto-generated fake -->\n\nbody\n\n<!-- End auto-generated fake -->\n\n<!-- End auto-generated fake -->\n",
        ),
        (
            "reversed",
            "<!-- End auto-generated fake -->\n\n<!-- Begin auto-generated fake -->\n",
        ),
        (
            "malformed",
            "text <!-- Begin auto-generated fake -->\n<!-- End auto-generated fake -->\n",
        ),
        (
            "embedded duplicate begin",
            "<!-- Begin auto-generated fake -->\n\nbody\n\n<!-- End auto-generated fake -->\ntext <!-- Begin auto-generated fake --> more\n",
        ),
        (
            "embedded duplicate end",
            "<!-- Begin auto-generated fake -->\n\nbody\n\n<!-- End auto-generated fake -->\ntext <!-- End auto-generated fake --> more\n",
        ),
    ];

    for (name, page) in pages {
        let fixture = Fixture::with_page(page);
        for mode in [Mode::DryRun, Mode::Check, Mode::Write] {
            let error = super::run_one_at(&Fake("body"), mode, &fixture.root).unwrap_err();
            assert!(
                matches!(error, Error::Pragma { .. }),
                "{name} page should fail in {mode:?}, got {error:?}"
            );
        }
    }
}

#[test]
fn the_reported_difference_names_the_first_differing_line() {
    let report = super::first_difference("a\nb\nc\n", "a\nB\nc\n");
    assert!(report.contains("line 2"), "{report}");
    assert!(report.contains("on disk:   b"), "{report}");
    assert!(report.contains("generated: B"), "{report}");
}

#[test]
fn the_repository_root_is_the_directory_holding_the_workspace_manifest() {
    assert!(
        super::repo_root().join("Cargo.toml").is_file(),
        "repo_root() must point at the workspace, not at this crate"
    );
}
