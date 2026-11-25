//! Terminal cockpit with shared fleet views and native or HTTP data sources.
//!
//! [`ops`] supplies data, [`app`] owns state and transitions, and [`view`]
//! renders hosts, jobs, logs, fan-out, sync, sessions and configuration. Native
//! and browser builds share the app and views; the browser uses HTTP ops.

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
