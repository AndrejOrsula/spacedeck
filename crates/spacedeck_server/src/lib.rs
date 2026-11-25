//! MCP over stdio and the HTTP API used by the web cockpit.
//!
//! These adapters use [`spacedeck::jobs::JobClient`] and shared core types.
//!
//! # Safety rules
//!
//! Mutating tools return a plan and one-shot token unless given one; the CLI
//! shares the [`spacedeck::plan`] check.
//!
//! Tools operate only on inventory hosts; there is no unsafe-host bypass.
//!
//! A request may lower configured `max_concurrent`, never raise it.
//!
//! Interactive watches use the bounded [`crate::watch`] registry. Sync and
//! gang starts use shared approval; heartbeat, status and stop use the caller's
//! private control identity.

pub mod answers;
#[cfg(feature = "http")]
pub mod http;
#[cfg(feature = "mcp")]
pub mod mcp;
#[cfg(feature = "http")]
pub mod mcp_origin;
#[cfg(feature = "mcp-http")]
mod mcp_sessions;
#[cfg(any(feature = "http", feature = "mcp"))]
mod operations;
#[cfg(feature = "mcp")]
pub mod prompts;
pub mod requests;
pub mod resources;
pub mod state;
pub mod watch;
#[cfg(feature = "mcp")]
pub mod workflow;

pub use state::{FaceError, FaceErrorKind, Gate, Spacedeck};

#[cfg(feature = "mcp")]
pub use mcp::serve_stdio;

#[cfg(feature = "http")]
pub use http::ServeLimits;
#[cfg(feature = "http")]
pub use http::ServeOptions;
#[cfg(feature = "http")]
pub use http::check_servable;
#[cfg(feature = "http")]
pub use http::serve_http;
#[cfg(feature = "http")]
pub use http::serve_listener;
