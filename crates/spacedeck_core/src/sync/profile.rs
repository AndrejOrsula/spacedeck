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
    /// SSH pushes create the parent with a quoted `--rsync-path` wrapper in the
    /// same connection; local pushes prepare the local parent before rsync.
    /// Rsync still handles the final destination component and its
    /// file-versus-directory and trailing-slash rules. Pulls already prepare
    /// local parents, regardless of this flag.
    #[serde(default)]
    pub mkpath: bool,
    /// Remove destination files the source no longer has.
    ///
    /// Off by default. Use deletion only to mirror the source. A typo in
    /// `exclude` can leave a destination file unprotected. Delete options in
    /// `rsync_args` can also enable deletion. With neither option, old files
    /// stay on the destination, including obsolete `run_once_` scripts.
    ///
    /// `--preview` lists deletions per host. `--plan` prints an
    /// `rsync --dry-run` command whose `*deleting` lines name the files.
    #[serde(default)]
    pub delete: bool,
    /// Integrity check to run in the destination after each transfer.
    ///
    /// An argv array. The capability probe selects `sha256sum` or
    /// `shasum -a 256`; macOS may have only the latter.
    ///
    /// **Pull only.** The hook runs locally in the destination directory, so
    /// push profiles are refused ([`SyncError::VerifyOnPush`](crate::sync::SyncError::VerifyOnPush)).
    #[serde(default)]
    pub verify: Vec<String>,
    /// Extra flags handed to `rsync` verbatim.
    ///
    /// Appended after profile flags (so they can override them) and before
    /// generated safety guards and path operands. A standalone `--` is refused;
    /// spacedeck owns the option separator.
    #[serde(default)]
    pub rsync_args: Vec<String>,
}
