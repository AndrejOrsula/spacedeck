//! The generators, one module each.
//!
//! Adding one is a `GeneratedDoc` impl here plus a line in
//! [`generate_all::generators`](crate::generate_all::generators).

pub mod cli;
pub mod configuration;
pub mod environment;
pub mod errors;
pub mod http;
pub mod mcp;
