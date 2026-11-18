//! The terminal cockpit.
//!
//! Seven views over one fleet: hosts, jobs, one job's log, an interactive
//! fan-out, the sync profiles, terminal sessions and the configuration. The
//! crate is split three ways on purpose — [`ops`] is where data comes from,
//! [`app`] is what the cockpit knows, and [`view`] is what it draws — so that
//! the parts a person judges the product by can be tested without a terminal
//! or a fleet.
//!
//! That split is also what the web cockpit needs: under
//! `wasm32-unknown-unknown` the core is types only and the data source becomes
//! an HTTP API, so `ops` gains a second implementation and `app` and `view` are
//! reused untouched. One UI codebase, two targets; view-layer divergence would
//! be a bug rather than a feature.

pub mod adapter;
pub mod app;
pub mod ops;
#[cfg(feature = "http")]
pub mod remote;
pub mod view;

pub use app::{
    App, BROWSER_ENV_INVALID, ConfirmationMeta, Effect, ExecTarget, Key, OverlayKind, PendingPlan,
    Placement, RequestAccess, RequestCompletion, RequestKind, RequestState, RequestTicket,
    RunFormIdentity, SelectionIdentity, SubmitFormIdentity, View, display_run_environment,
    parse_browser_environment,
};
pub use ops::{CapacityRow, FleetOps, JobRow, Listing, LogChunk, RunAnswer, RunRow, SyncRow};

#[cfg(feature = "native")]
pub use ops::NativeOps;

#[cfg(feature = "http")]
pub use remote::HttpOps;

mod placement;
#[cfg(feature = "native")]
mod runtime;
mod theme;

pub use placement::{placed_argv, placement_for, resolve_placement};
#[cfg(feature = "native")]
pub use runtime::run;
use std::time::Duration;
pub use theme::{resolve_theme, theme_for};

/// A status line for rows read from a state file, naming what did not parse.
///
/// Silence here would let a half-damaged audit trail read as a short one.
#[must_use]
pub fn counted_status(summary: String, skipped: usize) -> String {
    if skipped == 0 {
        summary
    } else {
        format!("{summary}; {skipped} unreadable line(s) skipped")
    }
}

/// How often the cockpit re-reads the fleet while it is showing.
///
/// The sampler's own TTL is what actually bounds the cost — several viewers
/// share one probe stream, so a fast redraw does not become fan-out
/// amplification against the targets. `tui.refresh` overrides it.
pub const REFRESH_INTERVAL: Duration = Duration::from_secs(5);
