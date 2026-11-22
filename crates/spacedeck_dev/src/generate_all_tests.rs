use crate::error::{Error, Result};
use crate::generated_doc::{GeneratedDoc, Mode, Outcome, tests as doc_tests};
use std::cell::RefCell;

/// A page that is never read: the runner under test decides its outcome.
struct Named(&'static str);

impl GeneratedDoc for Named {
    fn path(&self) -> &'static str {
        self.0
    }
    fn label(&self) -> &'static str {
        "named"
    }
    fn render(&self) -> Result<String> {
        Ok(String::new())
    }
}

#[test]
fn every_generator_runs_after_a_failure_and_the_first_error_is_returned() {
    let docs: Vec<Box<dyn GeneratedDoc>> = vec![
        Box::new(Named("first.md")),
        Box::new(Named("second.md")),
        Box::new(Named("third.md")),
        Box::new(Named("fourth.md")),
    ];
    let ran = RefCell::new(Vec::new());
    let error = super::run_all(&docs, |doc| {
        ran.borrow_mut().push(doc.path());
        match doc.path() {
            "second.md" | "fourth.md" => Err(Error::unclassifiable(doc.path(), "drifted")),
            "third.md" => Ok(Outcome::Printed),
            _ => Ok(Outcome::Unchanged),
        }
    })
    .unwrap_err();
    assert_eq!(
        ran.into_inner(),
        ["first.md", "second.md", "third.md", "fourth.md"]
    );
    assert_eq!(error.to_string(), "second.md: drifted");
}

#[test]
fn a_run_where_every_generator_succeeds_is_ok() {
    let docs: Vec<Box<dyn GeneratedDoc>> =
        vec![Box::new(Named("first.md")), Box::new(Named("second.md"))];
    super::run_all(&docs, |_| Ok(Outcome::Updated)).unwrap();
}

#[test]
fn the_registry_contains_every_reference_page_in_documentation_order() {
    let paths: Vec<_> = super::generators().iter().map(|doc| doc.path()).collect();
    assert_eq!(
        paths,
        [
            "docs/reference/cli.md",
            "docs/reference/configuration.md",
            "docs/reference/environment.md",
            "docs/reference/errors.md",
            "docs/reference/http.md",
            "docs/reference/mcp.md",
        ]
    );
}

#[test]
fn generate_all_dry_run_probe() {
    super::generate_all(Mode::DryRun).expect("dry-run generation failed");
}

#[test]
fn generate_all_dry_run_runs_the_registered_generators() {
    let stdout = doc_tests::probe_stdout("generate_all::tests::generate_all_dry_run_probe");
    assert!(
        stdout.contains("===== docs/reference/cli.md =====\n## `spacedeck`"),
        "generate-all dry-run omitted the CLI page: {stdout:?}"
    );
}

#[test]
fn the_checked_in_reference_pages_are_current() {
    super::generate_all(Mode::Check).expect("a generated reference page has drifted");
}
