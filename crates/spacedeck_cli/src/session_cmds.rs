//! CLI commands for interactive terminal sessions.
//!
//! Sessions are interactive; jobs are detached work. `watch-session` follows
//! a pane, while `watch` supervises a gang. `attach` prints or runs the SSH
//! client command; it does not manage the attached terminal.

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
