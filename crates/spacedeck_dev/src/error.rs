//! This tool's error type.
//!
//! Every variant is fatal in every mode. A generator that cannot determine the
//! truth must not emit a guess: a plausible-looking reference page is worse than
//! a red build, because nobody re-reads a page that looks fine.

use std::fmt::Display;
use std::{io, result};

/// A generator failure.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A page could not be read or written. Fires on a missing `docs/reference/`
    /// entry, a permissions problem, or a source file the generator reads that
    /// is not where it expects. The caller should fix the path, not retry.
    #[error("{path}: {source}")]
    Io {
        /// The path the tool was working on, relative to the repository root.
        path: String,
        /// The underlying failure.
        source: io::Error,
    },

    /// A page's auto-generated pragmas are missing, doubled, reversed, or share
    /// a line with other text. The page needs the pragma pair restored by hand;
    /// `--mode write` deliberately will not add one, because guessing where the
    /// generated region belongs in someone's prose is not a decision a tool
    /// should make.
    #[error("{path}: {detail}")]
    Pragma {
        /// The page, relative to the repository root.
        path: String,
        /// What is wrong with its pragmas.
        detail: String,
    },

    /// A page on disk does not match what the generator would write. This is
    /// the gate firing: the fix is `cargo dev generate-all --mode write`
    /// followed by committing the result.
    #[error(
        "{path}: the generated region has drifted from the code it describes.\n\
         {first_difference}\n\
         Run `cargo dev generate-all --mode write` and commit the result."
    )]
    Drift {
        /// The page, relative to the repository root.
        path: String,
        /// The first line that differs, quoted both ways.
        first_difference: String,
    },

    /// A generator could not determine what to write: a source file that does
    /// not parse, an enum it cannot find, a catalog entry with no matching call
    /// site. The message names the generator and says what was missing.
    #[error("{generator}: {detail}")]
    Unclassifiable {
        /// Which generator gave up.
        generator: String,
        /// What it could not determine.
        detail: String,
    },
}

impl Error {
    /// An I/O failure against `path`.
    pub fn io(path: impl Display, source: io::Error) -> Self {
        Self::Io {
            path: path.to_string(),
            source,
        }
    }

    /// A generator that cannot determine the truth.
    pub fn unclassifiable(generator: impl Display, detail: impl Display) -> Self {
        Self::Unclassifiable {
            generator: generator.to_string(),
            detail: detail.to_string(),
        }
    }
}

/// This tool's result alias.
pub type Result<T> = result::Result<T, Error>;
