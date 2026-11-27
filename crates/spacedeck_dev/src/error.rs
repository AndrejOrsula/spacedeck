//! Errors that stop documentation generation in any mode.

use std::fmt::Display;
use std::{io, result};

/// A generator failure.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A source or reference page could not be read or written.
    #[error("{path}: {source}")]
    Io {
        /// The path the tool was working on, relative to the repository root.
        path: String,
        /// The underlying failure.
        source: io::Error,
    },

    /// The page needs one start and one end marker, each on its own line.
    /// Restore the pair by hand so the generator can find the text to replace.
    #[error("{path}: {detail}")]
    Pragma {
        /// The page, relative to the repository root.
        path: String,
        /// What is wrong with its pragmas.
        detail: String,
    },

    /// A checked-in page is out of date. Run `cargo dev generate-all --mode write`
    /// and commit the updated page.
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

    /// A generator could not read or identify a required input.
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

    /// Describe a missing or unreadable input.
    pub fn unclassifiable(generator: impl Display, detail: impl Display) -> Self {
        Self::Unclassifiable {
            generator: generator.to_string(),
            detail: detail.to_string(),
        }
    }
}

/// This tool's result alias.
pub type Result<T> = result::Result<T, Error>;
