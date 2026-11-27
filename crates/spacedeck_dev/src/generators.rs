//! The generators, one module each.
//!
//! Adding one is a `GeneratedDoc` impl here plus a line in
//! [`generate_all::generators`](crate::generate_all::generators).

use crate::error::{Error, Result};
use crate::generated_doc;
use std::fs;

pub mod cli;
pub mod configuration;
pub mod environment;
pub mod errors;
pub mod http;
pub mod mcp;

/// Reads and parses one repository Rust source file for a reference generator.
///
/// Keeping the source path and generator in the error at this shared boundary
/// makes all source-backed pages fail the same way when their input is absent
/// or no longer valid Rust.
pub(super) fn parse_source_file(path: &str, generator: &str) -> Result<syn::File> {
    let text = fs::read_to_string(generated_doc::repo_root().join(path))
        .map_err(|io| Error::io(path, io))?;
    syn::parse_file(&text).map_err(|error| {
        Error::unclassifiable(generator, format!("{path} does not parse: {error}"))
    })
}
