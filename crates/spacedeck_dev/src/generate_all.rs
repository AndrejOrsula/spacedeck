//! The `generate-all` task: every generator, one run, one report.

use crate::error::Result;
use crate::generated_doc;
use crate::generated_doc::{GeneratedDoc, Mode, Outcome};
use crate::generators::cli::CliReference;
use crate::generators::configuration::ConfigurationReference;
use crate::generators::environment::EnvironmentReference;
use crate::generators::errors::ErrorCatalog;
use crate::generators::http::HttpReference;
use crate::generators::mcp::McpReference;

/// Every generated page, in the order they appear under `docs/reference/`.
///
/// This list is the registry: a generator that is not here does not run, and a
/// page it would have written stays stale without anything noticing. Adding one
/// is one line.
#[must_use]
pub fn generators() -> Vec<Box<dyn GeneratedDoc>> {
    vec![
        Box::new(CliReference),
        Box::new(ConfigurationReference),
        Box::new(EnvironmentReference),
        Box::new(ErrorCatalog),
        Box::new(HttpReference),
        Box::new(McpReference),
    ]
}

/// Runs every generator, reporting each outcome.
///
/// Every generator runs even after one fails under [`Mode::Check`], so a single
/// invocation reports every drifted page rather than the first. The first error
/// is returned once they are all done.
///
/// # Errors
///
/// The first failure, after every generator has had its turn.
pub fn generate_all(mode: Mode) -> Result<()> {
    run_all(&generators(), |doc| generated_doc::run_one(doc, mode))
}

/// Runs each of `docs` through `run`, keeping going after a failure, as
/// [`generate_all`] describes.
fn run_all(
    docs: &[Box<dyn GeneratedDoc>],
    run: impl Fn(&dyn GeneratedDoc) -> Result<Outcome>,
) -> Result<()> {
    let mut first_error = None;

    for doc in docs {
        match run(doc.as_ref()) {
            Ok(outcome) => report(doc.as_ref(), outcome),
            Err(error) => {
                eprintln!("{}: FAILED\n{error}", doc.path());
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
    }

    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// One line per page, so a `--mode write` run says what it touched.
fn report(doc: &dyn GeneratedDoc, outcome: Outcome) {
    let verb = match outcome {
        Outcome::Unchanged => "unchanged",
        Outcome::Updated => "written",
        Outcome::Printed => return,
    };
    println!("{}: {verb}", doc.path());
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "generate_all_tests.rs"]
mod tests;
