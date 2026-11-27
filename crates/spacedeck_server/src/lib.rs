//! MCP over stdio and the HTTP API used by the browser cockpit. Both use
//! [`spacedeck::jobs::JobClient`] and the shared core types.
//!
//! # Safety rules
//!
//! Tools use inventory hosts and honor the configured `max_concurrent` limit.
//! Small mutations can run immediately under `limits.autoconfirm_max_hosts`.
//! When [`spacedeck::plan`] requires approval, confirm the request with its
//! one-shot plan token.
//!
//! The bounded [`crate::watch`] registry tracks sync and gang watches. Control
//! requests use the caller's private watch identity.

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
