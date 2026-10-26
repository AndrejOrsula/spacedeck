//! The session verbs: `sessions`, `peek`, `watch-session`, `attach`.
//!
//! Sessions are a person's interactive presence on a machine; jobs are detached
//! work with a paper trail. The verb names keep them apart on purpose —
//! `watch-session` follows a pane, `watch` supervises a gang, and the architecture asks for
//! two names because they are two things.
//!
//! Everything here is read-only except `attach`, which does not act at all: it
//! prints the command a person would have typed, or spawns it when asked. That
//! is the one place spacedeck hands a terminal to something else and stops
//! being in charge of it.

mod attach;
mod list;
mod peek_watch;
mod shared;
mod shell;

pub use attach::{AttachArgs, attach};
pub use list::{SessionsArgs, list};
pub(crate) use peek_watch::WatchSessionEvent;
pub use peek_watch::{PeekArgs, WatchSessionArgs, peek, watch_session};
pub use shell::{ShellArgs, shell};

#[cfg(test)]
#[path = "session_cmds/tests.rs"]
mod tests;
