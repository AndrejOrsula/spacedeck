//! The server faces: MCP over stdio, and the HTTP API the web cockpit uses.
//!
//! The thesis this implements is that a coding agent is a fleet operator, and
//! that its current best option — raw `ssh` strings through a shell tool — is
//! stateless, token-hungry and unsafe. Everything here is a thin adapter over
//! [`spacedeck::jobs::JobClient`] and the other core types; no behaviour is
//! defined in this crate that the CLI does not also get.
//!
//! # The rails, and why they are here rather than in the tools
//!
//! **Plan then confirm.** Every mutating tool returns a plan and a one-shot
//! token unless it is given one. The check is [`spacedeck::plan`], shared with
//! the CLI, so the rule cannot drift between faces.
//!
//! **No allowlist bypass.** The CLI has `--unsafe-any-host`; this face
//! deliberately has no equivalent, and there is no argument that produces one.
//! An agent operates on the inventory or on nothing.
//!
//! **Caps lower, never raise.** A tool call may ask for a smaller
//! `max_concurrent` than the configuration allows. It cannot ask for a larger
//! one, however it phrases the request.
//!
//! Interactive watch tools use the bounded registry in [`crate::watch`].
//! Start captures sync or gang inputs through the shared approval rail;
//! heartbeat, status and stop use the caller's private control identity.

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
