use std::collections::BTreeMap;
use std::fmt::Write as _;

use crate::inventory::Host;

use super::error::SyncError;
use super::profile::{Direction, SyncProfile};
#[cfg(feature = "system")]
use crate::paths;
#[cfg(feature = "system")]
use crate::schedule;
#[cfg(feature = "system")]
use crate::ssh::SshConfigFile;
use crate::{hostset, workflow};
#[cfg(feature = "system")]
use std::env;
#[cfg(feature = "system")]
use std::ffi::OsString;
#[cfg(feature = "system")]
use std::fs;
#[cfg(feature = "system")]
use std::io;
#[cfg(feature = "system")]
use std::io::ErrorKind;
#[cfg(feature = "system")]
use std::path;
#[cfg(feature = "system")]
use std::path::Component;
use std::path::{Path, PathBuf};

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
                path: endpoint.path,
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
                path: endpoint.path,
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
    /// A push to a host outside its inventory `window` is refused
    /// here, the one place every face builds a transfer, so no `copy`, push
    /// profile, `sync_before` or workflow copy, nor its plan, writes to it by
    /// day. A pull only reads results back, as `logs` does, so a night job's
    /// `sync_after` still collects them after the window closes.
    ///
    /// # Errors
    ///
    /// Returns the profile validation, local path, overlap, or parent-wrapper
    /// errors that apply to the selected backend, and
    /// [`SyncError::HostWindowClosed`].
    pub fn transfer_for_host(
        &self,
        name: &str,
        host: &Host,
        dry_run: bool,
    ) -> Result<Transfer, SyncError> {
        #[cfg(feature = "system")]
        if self.direction == Direction::Push
            && let Some(reason) = schedule::window_reason(host, jiff::Timestamp::now())
        {
            return Err(SyncError::HostWindowClosed {
                name: name.to_owned(),
                host: host.name.clone(),
                reason,
            });
        }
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

    /// Builds the transfer that previews one host's deletions.
    ///
    /// It is [`Self::transfer_for_host`]'s dry run with one more option,
    /// [`PREVIEW_OUT_FORMAT`], placed after the profile's own `rsync_args`
    /// so that an `--out-format` among them cannot replace the list
    /// `TransferOutcome::deletion_preview` reads.
    ///
    /// # Errors
    ///
    /// Those of [`Self::transfer_for_host`].
    pub fn preview_for_host(&self, name: &str, host: &Host) -> Result<Transfer, SyncError> {
        let mut transfer = self.transfer_for_host(name, host, true)?;
        // `rsync_args` cannot hold a `--` (`RsyncArgsOptionTerminator`), so
        // the first one is the separator both builders push before the paths.
        let separator = transfer
            .argv
            .iter()
            .position(|arg| arg == "--")
            .unwrap_or(transfer.argv.len());
        transfer
            .argv
            .insert(separator, PREVIEW_OUT_FORMAT.to_owned());
        Ok(transfer)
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
            let rsync_path = mkpath_rsync_path(name, endpoint)?;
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
        let (destination, destination_is_remote) =
            self.push_remote_operands(name, host, endpoint, remote, &mut argv)?;

        Ok(Transfer {
            host: host.to_owned(),
            argv,
            destination,
            destination_is_remote,
            mkpath: self.mkpath,
            local: None,
        })
    }

    /// Appends a remote transfer's source and destination operands and returns
    /// the destination and whether it is remote.
    fn push_remote_operands(
        &self,
        name: &str,
        host: &str,
        endpoint: &Endpoint,
        remote: String,
        argv: &mut Vec<String>,
    ) -> Result<(String, bool), SyncError> {
        match self.direction {
            Direction::Push => {
                for source in &self.sources {
                    argv.push(expanded_local(name, source)?);
                }
                argv.push(remote);
                Ok((endpoint.path.clone(), true))
            }
            Direction::Pull => {
                argv.push(remote);
                let into = match &self.into {
                    Some(template) => expanded_local(name, &template.replace("{host}", host))?,
                    None => String::new(),
                };
                argv.push(into.clone());
                Ok((into, false))
            }
        }
    }

    /// A local transfer's source paths and destination path.
    fn local_endpoints(
        &self,
        name: &str,
        host: &Host,
        endpoint: &Endpoint,
    ) -> Result<(Vec<String>, String), SyncError> {
        match self.direction {
            Direction::Push => {
                let sources: Vec<_> = self
                    .sources
                    .iter()
                    .map(|source| local_path(name, source))
                    .collect::<Result<_, _>>()?;
                let destination = local_path(name, &endpoint.path)?;
                Ok((sources, destination))
            }
            Direction::Pull => {
                let source = local_path(name, &endpoint.path)?;
                let into = self
                    .into
                    .as_ref()
                    .map(|template| template.replace("{host}", &host.name))
                    .unwrap_or_default();
                let destination = local_path(name, &into)?;
                Ok((vec![source], destination))
            }
        }
    }

    fn local_transfer(
        &self,
        name: &str,
        host: &Host,
        endpoint: &Endpoint,
        dry_run: bool,
    ) -> Result<Transfer, SyncError> {
        let (sources, destination) = self.local_endpoints(name, host, endpoint)?;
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
        // The key alone would read as "nothing is removed" beside an
        // extra option that deletes; the option itself stays hidden.
        let delete = if self.delete {
            "on"
        } else if self.effective_delete() {
            "off, effective delete=on (from an additional rsync option)"
        } else {
            "off"
        };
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

/// The option a deletion preview adds: `--itemize-changes`' own format,
/// spelt out so that it is the last `--out-format` rsync reads.
pub const PREVIEW_OUT_FORMAT: &str = "--out-format=%i %n%L";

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
    let expanded = expanded_local(name, raw)?;
    let path = Path::new(&expanded);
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
fn resolve_local_relative_path(name: &str, raw: &str, path: &Path) -> Result<String, SyncError> {
    let current = env::current_dir().map_err(|error| SyncError::LocalPathResolution {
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
fn resolve_local_relative_path(name: &str, raw: &str, _path: &Path) -> Result<String, SyncError> {
    Err(SyncError::LocalPathResolution {
        name: name.to_owned(),
        path: raw.to_owned(),
        reason: "resolving a relative local path requires system support".to_owned(),
    })
}

pub(super) fn validate_local_transfer(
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
fn canonicalize_local_path(name: &str, path: &str) -> Result<PathBuf, SyncError> {
    let (probe, missing) =
        existing_ancestor(path).map_err(|error| SyncError::LocalPathResolution {
            name: name.to_owned(),
            path: path.to_owned(),
            reason: error.to_string(),
        })?;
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

/// The nearest existing ancestor of `path`, and the missing components below
/// it, innermost first.
#[cfg(feature = "system")]
fn existing_ancestor(path: &str) -> io::Result<(PathBuf, Vec<OsString>)> {
    let mut probe = PathBuf::from(path);
    let mut missing = Vec::new();
    loop {
        match fs::symlink_metadata(&probe) {
            Ok(_) => break,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                let Some(component) = probe.components().next_back() else {
                    break;
                };
                if matches!(component, Component::Prefix(_) | Component::RootDir) {
                    break;
                }
                missing.push(component.as_os_str().to_owned());
                if !probe.pop() {
                    break;
                }
            }
            Err(error) => return Err(error),
        }
    }
    Ok((probe, missing))
}

#[cfg(not(feature = "system"))]
fn canonicalize_local_path(name: &str, path: &str) -> Result<PathBuf, SyncError> {
    Err(SyncError::LocalPathResolution {
        name: name.to_owned(),
        path: path.to_owned(),
        reason: "local filesystem resolution requires system support".to_owned(),
    })
}

/// The `--rsync-path` guard that creates a push destination's directory.
fn mkpath_rsync_path(name: &str, endpoint: &Endpoint) -> Result<String, SyncError> {
    workflow::rsync_path_for_directory_command(&endpoint.path).map_err(|error| {
        SyncError::MkpathInvalidDestination {
            name: name.to_owned(),
            path: endpoint.path.clone(),
            reason: error.to_string(),
        }
    })
}

#[cfg(feature = "system")]
fn normalize_lexical_path(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                let _ = normalized.pop();
            }
            Component::Normal(part) => normalized.push(part),
        }
    }
    normalized
}

#[cfg(feature = "system")]
pub(super) fn local_destination_parent(path: &str) -> PathBuf {
    let trimmed = path.trim_end_matches(path::MAIN_SEPARATOR);
    let trimmed = if trimmed.is_empty() { "/" } else { trimmed };
    Path::new(trimmed)
        .parent()
        .unwrap_or_else(|| Path::new("/"))
        .to_path_buf()
}

/// `raw` with a leading `~` expanded, or the refusal when there is no home
/// to expand it with. Handing rsync the literal `~/x` would name a path
/// under the working directory.
fn expanded_local(name: &str, raw: &str) -> Result<String, SyncError> {
    let expanded = expand_home(raw);
    if expanded == "~" || expanded.starts_with("~/") {
        return Err(SyncError::LocalPathInvalid {
            name: name.to_owned(),
            path: raw.to_owned(),
            reason: "HOME is unavailable for ~ expansion".to_owned(),
        });
    }
    Ok(expanded)
}

#[cfg(feature = "system")]
fn expand_home(path: &str) -> String {
    paths::expand_tilde(path)
}

/// A build without `system` reads no environment, so it has no home to
/// expand with.
#[cfg(not(feature = "system"))]
fn expand_home(path: &str) -> String {
    path.to_owned()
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
        hint: hostset::did_you_mean(name, profiles.keys().map(String::as_str))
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
    ssh_config: &SshConfigFile,
    config_path: &Path,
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
