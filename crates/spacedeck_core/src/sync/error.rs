use super::profile::Direction;

/// Errors from the sync layer.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SyncError {
    /// The named profile is not in the configuration.
    #[error("no sync profile named {name:?}{hint}; known profiles: {known}")]
    NoSuchProfile {
        /// The name that was asked for.
        name: String,
        /// ` (did you mean pull-logs?)`, or empty when nothing is close enough.
        hint: String,
        /// Comma-separated list of names that would have worked.
        known: String,
    },
    /// A profile is missing a key its direction requires.
    #[error("sync profile {name:?} is a {direction} but has no {missing}")]
    Incomplete {
        /// The profile.
        name: String,
        /// Its direction.
        direction: Direction,
        /// The key that is absent.
        missing: &'static str,
    },
    /// A remote endpoint is not `<host-set>:<path>`.
    #[error("sync profile {name:?}: {field} = {value:?} is not <host-set>:<path>")]
    MalformedEndpoint {
        /// The profile.
        name: String,
        /// Which key.
        field: &'static str,
        /// What it said.
        value: String,
    },
    /// A pull profile's `into` uses a variable that does not exist.
    #[error(
        "sync profile {name:?}: into = {value:?} uses {{{variable}}}, which is not a variable here (only {{host}} is)"
    )]
    UnknownVariable {
        /// The profile.
        name: String,
        /// What it said.
        value: String,
        /// The offending name.
        variable: String,
    },
    /// A push profile set `verify`, which only a pull can run.
    ///
    /// The hook runs as a local process in the destination directory, and a
    /// push's destination is on another machine. Running it here would check
    /// the *source*; running it there would mean executing a command on the
    /// target, which is a different verb with a different blast radius and a
    /// different answer for a host tagged `no-exec`.
    ///
    /// Refused rather than skipped. Silently ignoring the key gives an operator
    /// a profile that reports every transfer verified and verifies nothing,
    /// which is worse than the check being unavailable.
    #[error(
        "sync profile {name:?} is a push and sets verify, which runs as a local process in the destination — and a push's destination is on another machine; run the check as a separate `submit`, or drop the key"
    )]
    VerifyOnPush {
        /// The profile.
        name: String,
    },
    /// A pull sets `delete` into a directory every host shares.
    ///
    /// `{host}` is what keeps a fleet-wide pull from having ten hosts overwrite
    /// each other. With `delete` on and without it, they do worse than
    /// overwrite: each host in turn removes everything the previous ones
    /// brought, and the profile ends having collected one host's files and
    /// destroyed the rest. Refused, because there is no reading of that
    /// configuration under which it is what someone meant.
    #[error(
        "sync profile {name:?} pulls into {into:?} with delete = true, and that path is the same for every host — each host would delete the files the previous one just fetched. Put {{host}} in `into`, or drop `delete`"
    )]
    DeleteIntoSharedPath {
        /// The profile.
        name: String,
        /// The destination template, as written.
        into: String,
    },
    /// A one-off `fetch` would land several hosts in one directory.
    ///
    /// A written profile may pull many hosts into one path: an operator who
    /// typed that block chose it, and there are trees where the files are
    /// disjoint and accumulating them is the point. A `fetch` is typed once, at
    /// a prompt, about a directory whose contents nobody has looked at yet —
    /// and the shape it is used for is `~/runs` from every host, where the file
    /// names are identical on every one of them. The last host would win and
    /// nothing would say so.
    ///
    /// Refused rather than serialised, because "which host did this come
    /// from" is not a question the result can answer afterwards.
    #[error(
        "fetching from {hosts} hosts into {into:?} would put them all in one directory, and files with the same name would overwrite each other; put {{host}} in the destination"
    )]
    FetchIntoSharedPath {
        /// The destination, as typed.
        into: String,
        /// How many hosts the set matched.
        hosts: usize,
    },
    /// A remote path contains a character the remote shell would read as
    /// syntax.
    ///
    /// `rsync` hands the remote path to a shell on the far side — that is how
    /// `~` expands — so a path containing `;`, `$(…)` or a backtick is a
    /// command on a machine the operator reached with an SSH key.
    #[error(
        "sync profile {name:?}: the remote path {path:?} contains {character:?}, which the remote shell would read as syntax rather than as part of a path"
    )]
    UnsafeRemotePath {
        /// The profile.
        name: String,
        /// The path as written.
        path: String,
        /// The first character that made it unsafe.
        character: char,
    },
    /// `mkpath` cannot safely prepare a named-user tilde path.
    #[error(
        "sync profile {name:?}: mkpath cannot create named-user remote path {path:?}; use ~ or ~/..."
    )]
    MkpathNamedUserTilde {
        /// The profile.
        name: String,
        /// The path as written.
        path: String,
    },
    /// `rsync_args` attempted to replace the destination-parent guard.
    #[error(
        "sync profile {name:?}: mkpath cannot be combined with an rsync-path override in rsync_args"
    )]
    MkpathRsyncPathOverride {
        /// The profile.
        name: String,
    },
    /// `rsync_args` attempted to take ownership of the option terminator.
    #[error("sync profile {name:?}: rsync_args cannot contain the standalone option terminator --")]
    RsyncArgsOptionTerminator {
        /// The profile name.
        name: String,
    },
    /// The shared parent-wrapper renderer rejected a destination.
    #[error("sync profile {name:?}: cannot prepare mkpath destination {path:?}: {reason}")]
    MkpathInvalidDestination {
        /// The profile.
        name: String,
        /// The path as written.
        path: String,
        /// The renderer's reason.
        reason: String,
    },
    /// A local transfer path is empty, unsafe, or cannot be resolved locally.
    #[error("sync profile {name:?}: local path {path:?} is invalid: {reason}")]
    LocalPathInvalid {
        /// The profile.
        name: String,
        /// The path as written or expanded.
        path: String,
        /// Why the path cannot be used by a local rsync.
        reason: String,
    },
    /// A local transfer would let `delete` remove its source tree.
    #[error(
        "sync profile {name:?}: local source {source_path:?} overlaps destination {destination:?} with delete = true"
    )]
    LocalPathOverlap {
        /// The profile.
        name: String,
        /// The source path that overlaps.
        source_path: String,
        /// The destination path that overlaps.
        destination: String,
    },
    /// Existing local ancestors could not be resolved safely.
    #[error("sync profile {name:?}: local path {path:?} could not be resolved: {reason}")]
    LocalPathResolution {
        /// The profile.
        name: String,
        /// The path that could not be resolved.
        path: String,
        /// The operating-system or symlink failure.
        reason: String,
    },
    /// `rsync` itself could not be started.
    #[error("could not run rsync: {message}")]
    NotRunnable {
        /// The operating system's message.
        message: String,
    },
    /// The local destination for a pull could not be prepared.
    ///
    /// This is reported before `rsync` starts. Otherwise an inaccessible
    /// parent is misreported as a generic transfer failure, which leaves the
    /// operator guessing whether the remote host, `rsync`, or the local
    /// filesystem was at fault.
    #[error(
        "could not create local sync destination {path:?}: {message}; create the parent directory first or check its permissions"
    )]
    DestinationCreate {
        /// The destination path that could not be created.
        path: String,
        /// The operating system's message.
        message: String,
    },
    /// A process command was empty and therefore could not be started.
    #[error("could not run {command}: command argv is empty")]
    EmptyCommand {
        /// The operation that supplied the command.
        command: &'static str,
    },
    /// A running local process was cancelled and reaped.
    ///
    /// The local `rsync` process is owned by this operation and is killed and
    /// waited for before this error is returned. A remote `ssh`/`rsync`
    /// descendant may nevertheless have outlived it, so that fact remains
    /// explicit rather than being inferred from the local wait.
    #[error("sync cancelled (remote state unknown: {remote_state_unknown})")]
    Cancelled {
        /// Whether the remote side may still be running.
        remote_state_unknown: bool,
    },
    /// The watch callback failed.
    ///
    /// A callback is part of the watch's operation, so swallowing its error and
    /// continuing to report a healthy watch would turn a failed transfer into
    /// a successful one.
    #[error("sync watch callback failed: {message}")]
    CallbackFailed {
        /// The callback's typed error text.
        message: String,
    },
    /// A push targets a host outside its inventory `window`, so
    /// nothing is written to it now; refused before `rsync` starts, plans
    /// included.
    #[error("{name}: {host} is outside its host window, so nothing was pushed ({reason})")]
    HostWindowClosed {
        /// The profile, or the verb of a one-off transfer.
        name: String,
        /// The closed host.
        host: String,
        /// Why, with the next opening.
        reason: String,
    },
}

impl SyncError {
    /// Whether cancellation leaves the remote transfer state unconfirmed.
    #[must_use]
    pub fn remote_state_unknown(&self) -> bool {
        matches!(
            self,
            Self::Cancelled {
                remote_state_unknown: true
            }
        )
    }
}
