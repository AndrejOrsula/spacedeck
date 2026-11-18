use serde::{Deserialize, Serialize};
use std::fmt;
use std::fmt::{Display, Formatter};

/// Which way a profile moves data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    /// Local to remote.
    Push,
    /// Remote to local.
    Pull,
}

impl Display for Direction {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Push => "push",
            Self::Pull => "pull",
        })
    }
}

/// One `[sync.<name>]` block.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncProfile {
    /// Push or pull.
    pub direction: Direction,
    /// Override compression. When absent, inventory hosts tagged `lan` disable
    /// compression; other hosts and by-name endpoints retain `--compress`.
    #[serde(default)]
    pub compress: Option<bool>,
    /// Local paths to send. Push only.
    #[serde(default)]
    pub sources: Vec<String>,
    /// Destination, as `<host-set>:<remote path>`. Push only.
    #[serde(default)]
    pub to: Option<String>,
    /// Source, as `<host-set>:<remote path>`. Pull only.
    #[serde(default)]
    pub from: Option<String>,
    /// Local destination, with `{host}` to keep hosts separate. Pull only.
    #[serde(default)]
    pub into: Option<String>,
    /// Patterns to transfer, to the exclusion of everything else.
    #[serde(default)]
    pub include: Vec<String>,
    /// Patterns to skip.
    #[serde(default)]
    pub exclude: Vec<String>,
    /// Drop directories that end up empty after filtering.
    #[serde(default)]
    pub prune_empty_dirs: bool,
    /// Create missing parents of a push destination.
    ///
    /// For SSH pushes, the parent is created by a quoted `--rsync-path` wrapper
    /// in the same rsync/ssh connection. For local pushes, spacedeck prepares
    /// only the local parent before starting rsync. The final destination
    /// component remains owned by rsync, so its file-versus-directory and
    /// trailing-slash rules do not change. Pull destinations already receive
    /// the historical local parent preparation regardless of this flag.
    #[serde(default)]
    pub mkpath: bool,
    /// Remove destination files the source no longer has.
    ///
    /// Off by default, and deliberately so: `rsync --delete` is the one flag in
    /// this file that destroys data on the far side, and a profile whose
    /// `exclude` list has a typo would take the excluded files with it. A
    /// profile that opts in is saying the destination is a mirror of the source
    /// rather than a place things accumulate.
    ///
    /// Without it, deletion never reaches a target at all. That is a rollback
    /// weakness — a file removed from the dotfiles source stays on every host —
    /// and, more sharply, a forward hazard: renaming a `run_once_` provisioning
    /// wrapper leaves the old one on every machine, still inside the source
    /// directory, still hashed, so a later version bump re-runs a script that
    /// no longer exists upstream.
    ///
    /// `--plan` prints the `rsync --dry-run` invocation without running it, so
    /// it does not list what would go. Run that printed line and read its
    /// `*deleting` lines before opting in: this is the flag to have read the
    /// dry run for.
    #[serde(default)]
    pub delete: bool,
    /// Integrity check to run in the destination after each transfer.
    ///
    /// An argv array like every other command. The `sha256sum` versus
    /// `shasum -a 256` spelling is a capability the probe settles, not something
    /// to assume — macOS has the second and not the first.
    ///
    /// **Pull profiles only.** The hook is a local process run in the
    /// destination directory, so a push has nowhere to run it — see
    /// [`SyncError::VerifyOnPush`](crate::sync::SyncError::VerifyOnPush), which refuses the profile rather than
    /// letting it report a verification that never happened.
    #[serde(default)]
    pub verify: Vec<String>,
    /// Extra flags handed to `rsync` verbatim.
    ///
    /// Appended after the profile's ordinary flags so they can override those
    /// settings, but before generated safety guards and the owned path operands.
    /// A standalone `--` is refused because spacedeck owns the option separator.
    #[serde(default)]
    pub rsync_args: Vec<String>,
}
