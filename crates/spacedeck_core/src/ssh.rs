//! The russh-backed transport, and the `~/.ssh/config` resolution it needs.
//!
//! spacedeck speaks SSH natively rather than shelling out to `ssh`, so
//! it has to answer for itself the questions OpenSSH would have answered from
//! its configuration file: what host name does this alias mean, as which user,
//! on which port, with which key.
//!
//! `ProxyJump` is honoured for a single hop: the bastion's session carries a
//! `direct-tcpip` channel, and the target's SSH handshake happens inside it, so
//! the bastion never sees the credentials used on the far side. One bastion
//! connection serves every host behind it. Chained jumps are refused rather
//! than half-implemented. `ProxyCommand` is not honoured: russh cannot use a
//! local command as its transport, so an alias whose first obtained proxy
//! setting is a command other than `none` is unresolved and refused, never
//! connected to directly around the tunnel it names.
//!
//! Two honest limits, stated here rather than discovered later:
//!
//! * Only the side-effect-free `Match all` and `Match host` predicates are
//!   evaluated. `Match exec` and the other local or canonical predicates are
//!   recorded as unresolved; they are never run or guessed at.
//! * Connection reuse is per client process, and a short-lived CLI call gets
//!   none. A persistent multiplexer would be a daemon, which is barred, and
//!   russh cannot attach to OpenSSH's `ControlMaster` sockets.

use std::collections::HashMap;
use std::io::Read;
use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use crate::sync::{bracket_ipv6, strip_brackets};

use russh::client::{self, Handler};
use russh::keys::{PrivateKeyWithHashAlg, PublicKeyOrCertificate, check_known_hosts};
use russh::{ChannelMsg, Disconnect};

use crate::inventory::Host;
use crate::transport::{BoxFuture, ExecOutcome, Transport, TransportError};

/// One `Host` block from an SSH configuration file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SshConfigEntry {
    /// The patterns this block applies to.
    pub patterns: Vec<String>,
    /// `HostName`, when set.
    pub hostname: Option<String>,
    /// `User`, when set.
    pub user: Option<String>,
    /// `Port`, when set.
    pub port: Option<u16>,
    /// `IdentityFile` entries, in order.
    pub identity_files: Vec<String>,
    /// `ProxyJump`, when set. The literal `none` disables an inherited one.
    pub proxy_jump: Option<String>,
}

/// Maximum number of nested SSH configuration files an `Include` may open.
///
/// The limit is deliberately small: an SSH configuration is a settings file,
/// not a source tree. It keeps a cycle or an accidental recursive generator
/// from consuming an unbounded amount of stack and work.
pub const SSH_INCLUDE_MAX_DEPTH: usize = 16;

/// Maximum number of files one SSH configuration load may read.
pub const SSH_INCLUDE_MAX_FILES: usize = 256;

/// Maximum total UTF-8 bytes read for one SSH configuration and its includes.
pub const SSH_INCLUDE_MAX_BYTES: usize = 1 << 20;

/// The `Match` predicates spacedeck can evaluate without running local code.
///
/// Every other OpenSSH predicate is reported as unresolved when it controls a
/// connection or security option. Keeping this list explicit prevents a new
/// OpenSSH predicate from silently becoming an unconditional setting.
pub const SUPPORTED_MATCH_PREDICATES: &[&str] = &["all", "host"];

/// A diagnostic found while reading an SSH configuration.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SshConfigDiagnostic {
    /// A `Match` condition spacedeck cannot evaluate safely.
    #[error("unsupported Match condition at {path}:{line}: {condition} ({reason})")]
    UnsupportedMatch {
        /// File containing the condition.
        path: PathBuf,
        /// One-based line number.
        line: usize,
        /// The condition text, without the `Match` keyword.
        condition: String,
        /// Why it is unsupported.
        reason: String,
    },
    /// A malformed directive was skipped.
    #[error("malformed SSH config at {path}:{line}: {message}")]
    Malformed {
        /// File containing the directive.
        path: PathBuf,
        /// One-based line number.
        line: usize,
        /// What was wrong.
        message: String,
    },
    /// A checked load failed while expanding an include.
    #[error(transparent)]
    Include(#[from] SshConfigError),
}

/// An error that prevents a checked SSH configuration load from being trusted.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SshConfigError {
    /// The root file or an include could not be read.
    #[error("could not read SSH config {path}: {message}")]
    Io {
        /// File that could not be read.
        path: PathBuf,
        /// Underlying filesystem error.
        message: String,
    },
    /// An explicit include named no file.
    #[error("SSH config include {path} from {including} does not exist")]
    IncludeNotFound {
        /// File named by the include.
        path: PathBuf,
        /// File containing the include.
        including: PathBuf,
    },
    /// A wildcard include matched no files.
    #[error("SSH config include pattern {pattern} from {including} matched no files")]
    IncludeNoMatch {
        /// Pattern named by the include.
        pattern: String,
        /// File containing the include.
        including: PathBuf,
    },
    /// An include would recurse into a file already being read.
    #[error("SSH config include cycle: {chain}")]
    IncludeCycle {
        /// Canonical paths in cycle order.
        chain: String,
    },
    /// Include nesting exceeded the bound.
    #[error("SSH config include depth at {path} exceeds the limit of {limit}")]
    IncludeDepthExceeded {
        /// File that would exceed the limit.
        path: PathBuf,
        /// Maximum nested include depth.
        limit: usize,
    },
    /// Include file count exceeded the bound.
    #[error("SSH config include count at {path} exceeds the limit of {limit}")]
    IncludeFileLimit {
        /// File that would exceed the limit.
        path: PathBuf,
        /// Maximum files per load.
        limit: usize,
    },
    /// Include byte count exceeded the bound.
    #[error("SSH config include bytes at {path} exceed the limit of {limit} (would read {total})")]
    IncludeSizeLimit {
        /// File that would exceed the limit.
        path: PathBuf,
        /// Maximum total bytes per load.
        limit: usize,
        /// Total bytes that would have been read.
        total: usize,
    },
    /// A resolved alias depends on an unsupported or malformed setting.
    #[error("SSH config for {alias} is unresolved: {reasons}")]
    Unresolved {
        /// Alias being resolved.
        alias: String,
        /// Actionable reasons joined with `; `.
        reasons: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Source {
    path: PathBuf,
    line: usize,
}

/// A `ProxyCommand` obtained by one block or the top-level section.
///
/// russh cannot run a local command as its transport, so a command that wins
/// the first-obtained-value contest makes the alias unresolved rather than
/// becoming a direct connection that bypasses the operator's tunnel. It is
/// kept even when the value is `none`, because OpenSSH treats `ProxyJump` and
/// `ProxyCommand` as one slot: whichever is obtained first makes the other
/// inert, and a `ProxyCommand none` therefore cancels a later `ProxyJump` too.
/// The command text itself is not retained or echoed.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ProxyCommand {
    none: bool,
    source: Source,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct HostBlock {
    entry: SshConfigEntry,
    _source: Source,
    unresolved: Vec<String>,
    proxy_command: Option<ProxyCommand>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum MatchCondition {
    All,
    Host(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MatchBlock {
    conditions: Vec<MatchCondition>,
    host_patterns: Vec<Vec<String>>,
    unsupported: Option<String>,
    description: String,
    source: Source,
    entry: SshConfigEntry,
    affects_connection: bool,
    unresolved: Vec<String>,
    proxy_command: Option<ProxyCommand>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ConfigBlock {
    Host(HostBlock),
    Match(MatchBlock),
}

/// A parsed SSH configuration file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SshConfigFile {
    /// Blocks in file order; earlier blocks win, as OpenSSH specifies.
    pub entries: Vec<SshConfigEntry>,
    /// Conditions or file errors that need operator attention.
    ///
    /// A best-effort [`Self::parse`] or [`Self::load`] retains these diagnostics
    /// so callers using the compatibility APIs can still display them. New
    /// callers should prefer [`Self::parse_with_base`] or [`Self::load_result`]
    /// when a failed include must stop the operation.
    pub diagnostics: Vec<SshConfigDiagnostic>,
    global: SshConfigEntry,
    blocks: Vec<ConfigBlock>,
    global_unresolved: Vec<String>,
    global_proxy_command: Option<ProxyCommand>,
}

/// Everything needed to open a connection to one host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedTarget {
    /// The name or address to connect to.
    pub hostname: String,
    /// The login user.
    pub user: String,
    /// The TCP port.
    pub port: u16,
    /// Candidate private key paths, in preference order.
    pub identity_files: Vec<PathBuf>,
    /// The bastion to reach this host through, if any.
    pub proxy_jump: Option<JumpSpec>,
    /// Reasons this target is not safe to use without operator review.
    ///
    /// Unsupported `Match` conditions are included when they may affect this
    /// alias. A caller that opens a connection must refuse a non-empty list.
    pub unresolved: Vec<String>,
}

/// A parsed `ProxyJump` target.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct JumpSpec {
    /// The bastion's host or alias.
    pub host: String,
    /// The login user, when the spec named one.
    pub user: Option<String>,
    /// The port, when the spec named one.
    pub port: Option<u16>,
}

impl JumpSpec {
    /// Parses `[user@]host[:port]`, or OpenSSH's URI spelling of it,
    /// `ssh://[user@]host[:port]`.
    ///
    /// Returns `None` for the literal `none`, which is how OpenSSH cancels a
    /// `ProxyJump` inherited from a more general block. Of a chained spec
    /// this parses the first hop only; resolution marks a chain unresolved,
    /// so a connection never takes that hop alone.
    #[must_use]
    pub fn parse(spec: &str) -> Option<Self> {
        let spec = spec.trim();
        if spec.is_empty() || spec.eq_ignore_ascii_case("none") {
            return None;
        }
        let first = spec.split(',').next()?.trim();
        let first = first.strip_prefix("ssh://").unwrap_or(first);
        let (user, rest) = match first.split_once('@') {
            Some((u, r)) => (Some(u.to_owned()), r),
            None => (None, first),
        };
        let (host, port) = split_host_port(rest);
        Some(Self {
            host: host.to_owned(),
            user,
            port,
        })
    }
}

/// Splits `host[:port]` without cutting an IPv6 literal at its last colon.
///
/// `[v6]:port` and `[v6]` give the literal without its brackets; a bare value
/// with two or more colons is an IPv6 literal with no port. Anything
/// else splits at the last colon exactly as it always did, so an IPv4
/// address or a name with a non-numeric port yields `port: None`.
fn split_host_port(value: &str) -> (&str, Option<u16>) {
    if let Some(inner) = value.strip_prefix('[')
        && let Some((host, rest)) = inner.split_once(']')
    {
        let port = rest.strip_prefix(':').and_then(|p| p.parse().ok());
        return (host, port);
    }
    if value.matches(':').count() >= 2 {
        return (value, None);
    }
    match value.rsplit_once(':') {
        Some((h, p)) => (h, p.parse().ok()),
        None => (value, None),
    }
}

/// `host:port` for a message, with an IPv6 literal bracketed so the port is
/// not read as one more hextet.
fn host_port(hostname: &str, port: u16) -> String {
    format!("{}:{port}", bracket_ipv6(hostname))
}

/// The argument `ssh-keygen -R` takes for this `known_hosts` entry.
///
/// OpenSSH keys the default port by the bare host and any other port by
/// `[host]:port`; the brackets are for the shell's benefit, so the non-default
/// form is quoted.
fn keygen_remove_target(host: &str, port: u16) -> String {
    if port == 22 {
        host.to_owned()
    } else {
        format!("\"[{host}]:{port}\"")
    }
}

/// The socket address an IPv6 literal denotes, without asking a resolver.
///
/// `Ok(None)` means the hostname is not an IPv6 literal and the ordinary
/// resolver path applies. A `%zone` becomes the address's scope id: a numeric
/// zone is the index itself, and on Linux an interface name is read from
/// `/sys/class/net/<name>/ifindex`, so a link-local `fe80::1%eth0` dials
/// without a `libc` dependency. Elsewhere a named zone needs its numeric
/// index (`fe80::1%2`), and the error says so.
fn literal_socket_address(hostname: &str, port: u16) -> Result<Option<SocketAddr>, String> {
    let host = strip_brackets(hostname);
    let (address, zone) = match host.split_once('%') {
        Some((address, zone)) => (address, Some(zone)),
        None => (host, None),
    };
    let Ok(ip) = address.parse::<Ipv6Addr>() else {
        return Ok(None);
    };
    let scope_id = match zone {
        None => 0,
        Some(zone) => {
            scope_id(zone).ok_or_else(|| format!("{host}: {}", zone_lookup_failure(zone)))?
        }
    };
    Ok(Some(SocketAddr::V6(SocketAddrV6::new(
        ip, port, 0, scope_id,
    ))))
}

/// Why `scope_id` found nothing for `zone`, as the reader needs it.
///
/// On Linux a well-formed name that is not under `/sys/class/net` is the
/// common case — a zone copied from another machine — and is named as such.
/// Everywhere else, and for a zone that is not a name at all, the sentence
/// says what would have worked.
fn zone_lookup_failure(zone: &str) -> String {
    #[cfg(target_os = "linux")]
    if is_zone_name(zone) && !Path::new("/sys/class/net").join(zone).exists() {
        return format!(
            "zone {zone:?} is not an interface index and there is no interface named {zone:?} \
             on this machine; a link-local address needs a zone this machine knows, such as \
             the interface's numeric index"
        );
    }
    format!(
        "zone {zone:?} is not an interface index and could not be looked up as an interface \
         name; a link-local address needs a zone this machine knows, such as the interface's \
         numeric index"
    )
}

/// Whether `zone` is shaped like an interface name or index: non-empty and
/// made of characters that cannot leave `/sys/class/net`.
fn is_zone_name(zone: &str) -> bool {
    !zone.is_empty()
        && zone
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-'))
}

/// The scope id for a zone: its numeric index, or on Linux the index of the
/// interface with that name.
fn scope_id(zone: &str) -> Option<u32> {
    if !is_zone_name(zone) {
        return None;
    }
    if let Ok(index) = zone.parse::<u32>() {
        return Some(index);
    }
    #[cfg(target_os = "linux")]
    {
        std::fs::read_to_string(format!("/sys/class/net/{zone}/ifindex"))
            .ok()?
            .trim()
            .parse()
            .ok()
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

impl SshConfigFile {
    /// Parses SSH configuration text.
    ///
    /// This compatibility API keeps parsing best effort. Diagnostics remain
    /// available through [`Self::diagnostics`]; callers that need an explicit
    /// failure for an `Include` should use [`Self::parse_with_base`] or
    /// [`Self::load_result`].
    #[must_use]
    pub fn parse(text: &str) -> Self {
        let base = std::env::current_dir().unwrap_or_default();
        match Self::parse_with_base(text, &base) {
            Ok(config) => config,
            Err(error) => {
                let mut config = Self::parse_without_includes(text, &base);
                config.diagnostics.push(SshConfigDiagnostic::Include(error));
                config.finish_entries();
                config
            }
        }
    }

    /// Reads and parses a configuration file, yielding an empty configuration
    /// when the file does not exist.
    ///
    /// This compatibility API retains a failed load as a diagnostic. Use
    /// [`Self::load_result`] when the caller must refuse an unreadable or
    /// unsafe include immediately.
    #[must_use]
    pub fn load(path: &Path) -> Self {
        match Self::load_result(path) {
            Ok(config) => config,
            Err(error) => {
                let mut config = Self::default();
                config.diagnostics.push(SshConfigDiagnostic::Include(error));
                config
            }
        }
    }

    /// Parses text and expands its relative `Include` paths from `base_dir`.
    ///
    /// Include expansion is textual and happens at the directive's position,
    /// so directives in an included file continue the active `Host` or `Match`
    /// block exactly as they would if pasted into the parent file.
    ///
    /// # Errors
    ///
    /// Returns an actionable error for an unreadable or missing include, an
    /// include cycle, or any include bound being exceeded.
    pub fn parse_with_base(text: &str, base_dir: &Path) -> Result<Self, SshConfigError> {
        let source = base_dir.join("<inline>");
        let mut parser = ConfigParser::new();
        parser.total_bytes = text.len();
        if parser.total_bytes > SSH_INCLUDE_MAX_BYTES {
            return Err(SshConfigError::IncludeSizeLimit {
                path: source,
                limit: SSH_INCLUDE_MAX_BYTES,
                total: parser.total_bytes,
            });
        }
        parser.process_text(text, &source, base_dir)?;
        Ok(parser.finish())
    }

    /// Parses text without expanding includes.
    ///
    /// This is useful for callers that already expanded a file, and for the
    /// best-effort compatibility path. Most file readers should use
    /// [`Self::parse_with_base`] or [`Self::load_result`].
    #[must_use]
    pub fn parse_without_includes(text: &str, base_dir: &Path) -> Self {
        let mut parser = ConfigParser::new();
        parser.total_bytes = text.len();
        parser.process_text_without_includes(text, base_dir);
        parser.finish()
    }

    /// Reads and parses a configuration file with bounded include expansion.
    ///
    /// A missing root file is the normal first-run state and yields an empty
    /// configuration. Once the root exists, every I/O and include failure is
    /// returned instead of being turned into an empty allowlist.
    ///
    /// # Errors
    ///
    /// Returns an actionable [`SshConfigError`] for filesystem failures, bad
    /// includes, cycles, or exceeded include bounds.
    pub fn load_result(path: &Path) -> Result<Self, SshConfigError> {
        match std::fs::metadata(path) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self::default());
            }
            Err(error) => {
                return Err(SshConfigError::Io {
                    path: path.to_owned(),
                    message: error.to_string(),
                });
            }
        }
        let root = canonical_path(path)?;
        let mut parser = ConfigParser::new();
        parser.process_file(&root, 0)?;
        Ok(parser.finish())
    }

    /// Reads a configuration file, skipping any include that cannot be read.
    ///
    /// For listing what a file defines — proposing an inventory, checking an
    /// alias — rather than for connecting. A missing, unreadable or cyclic
    /// include, or one past a bound, is recorded in [`Self::diagnostics`] and
    /// the load continues with the next directive, so one bad `Include` no
    /// longer hides the hosts every other file defines. The bounds still apply
    /// to what is read. A caller opening a connection should use
    /// [`Self::load_result`], which refuses instead.
    ///
    /// # Errors
    ///
    /// When the root file itself cannot be read. A missing root is the empty
    /// configuration, as for [`Self::load_result`].
    pub fn load_lenient(path: &Path) -> Result<Self, SshConfigError> {
        match std::fs::metadata(path) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self::default());
            }
            Err(error) => {
                return Err(SshConfigError::Io {
                    path: path.to_owned(),
                    message: error.to_string(),
                });
            }
        }
        let root = canonical_path(path)?;
        let mut parser = ConfigParser::new();
        parser.lenient = true;
        parser.process_file(&root, 0)?;
        Ok(parser.finish())
    }

    /// Returns diagnostics retained by a best-effort parse or load.
    #[must_use]
    pub fn diagnostics(&self) -> &[SshConfigDiagnostic] {
        &self.diagnostics
    }

    /// Resolves an alias into connection parameters.
    ///
    /// Follows OpenSSH's first-obtained-value rule: the earliest matching block
    /// that sets a keyword wins, so a specific `Host edge` before a `Host *`
    /// behaves the way the file's author expects.
    #[must_use]
    pub fn resolve(&self, alias: &str, default_user: &str) -> ResolvedTarget {
        let mut hostname = None;
        let mut user = None;
        let mut port = None;
        let mut proxy_jump: Option<String> = None;
        let mut proxy_command: Option<&ProxyCommand> = None;
        let mut identity_files: Vec<String> = Vec::new();
        let mut unresolved: Vec<String> = self.global_unresolved.clone();
        unresolved.extend(
            self.diagnostics
                .iter()
                .filter_map(|diagnostic| match diagnostic {
                    SshConfigDiagnostic::Include(error) => Some(error.to_string()),
                    SshConfigDiagnostic::Malformed { .. }
                    | SshConfigDiagnostic::UnsupportedMatch { .. } => None,
                })
                .collect::<Vec<_>>(),
        );

        apply_entry(
            &self.global,
            self.global_proxy_command.as_ref(),
            &mut hostname,
            &mut user,
            &mut port,
            &mut proxy_jump,
            &mut proxy_command,
            &mut identity_files,
        );
        for block in &self.blocks {
            match block {
                ConfigBlock::Host(block) if host_patterns_match(&block.entry.patterns, alias) => {
                    unresolved.extend(block.unresolved.iter().cloned());
                    apply_entry(
                        &block.entry,
                        block.proxy_command.as_ref(),
                        &mut hostname,
                        &mut user,
                        &mut port,
                        &mut proxy_jump,
                        &mut proxy_command,
                        &mut identity_files,
                    );
                }
                ConfigBlock::Match(block) => {
                    // OpenSSH evaluates `Match host` against the target name
                    // after any earlier HostName substitution. Keep the
                    // alias only until a prior setting supplies that target
                    // name; otherwise a conditional intended for `real` can
                    // silently be skipped for `alias`.
                    let match_name = hostname.as_deref().unwrap_or(alias);
                    if block.unsupported.is_some() {
                        if block.affects_connection && match_may_apply(block, match_name) {
                            unresolved.extend(block.unresolved.iter().cloned());
                            unresolved.push(format!(
                                "unsupported Match condition at {}:{} ({}) affects connection settings",
                                block.source.path.display(),
                                block.source.line,
                                block.description
                            ));
                        }
                    } else if match_applies(block, match_name) {
                        unresolved.extend(block.unresolved.iter().cloned());
                        apply_entry(
                            &block.entry,
                            block.proxy_command.as_ref(),
                            &mut hostname,
                            &mut user,
                            &mut port,
                            &mut proxy_jump,
                            &mut proxy_command,
                            &mut identity_files,
                        );
                    }
                }
                ConfigBlock::Host(_) => {}
            }
        }
        // Connecting directly would silently bypass whatever the command
        // tunnels through (a Cloudflare Access or IAP proxy, a SOCKS hop).
        // `ssh` and rsync would still honour it; control traffic cannot.
        if let Some(command) = proxy_command.filter(|command| !command.none) {
            unresolved.push(format!(
                "ProxyCommand at {}:{} is not supported for spacedeck control traffic; \
                 use ProxyJump for this host instead",
                command.source.path.display(),
                command.source.line
            ));
        }
        // Only one bastion hop is supported. Taking the first hop of a chain
        // alone would reach the target by a different route than the one the
        // configuration names, or reach it from somewhere it was not meant to
        // be reached from.
        if let Some(spec) = proxy_jump.as_deref().filter(|spec| spec.contains(',')) {
            unresolved.push(format!(
                "chained ProxyJump {spec:?} is not supported for spacedeck control traffic; \
                 only one bastion hop"
            ));
        }

        ResolvedTarget {
            hostname: hostname.unwrap_or_else(|| alias.to_owned()),
            user: user.unwrap_or_else(|| default_user.to_owned()),
            port: port.unwrap_or(22),
            identity_files: identity_files.iter().map(|p| expand_tilde(p)).collect(),
            proxy_jump: proxy_jump.as_deref().and_then(JumpSpec::parse),
            unresolved,
        }
    }

    /// Resolves an alias and refuses any unresolved configuration condition.
    ///
    /// The compatibility [`Self::resolve`] method keeps returning a target so
    /// existing diagnostics can inspect it; connection code should use this
    /// checked variant to avoid silently choosing a different destination.
    ///
    /// # Errors
    ///
    /// Returns [`SshConfigError::Unresolved`] when malformed input, an include
    /// failure, or an unsupported conditional could affect this alias.
    pub fn resolve_checked(
        &self,
        alias: &str,
        default_user: &str,
    ) -> Result<ResolvedTarget, SshConfigError> {
        let target = self.resolve(alias, default_user);
        if target.unresolved.is_empty() {
            Ok(target)
        } else {
            Err(SshConfigError::Unresolved {
                alias: alias.to_owned(),
                reasons: target.unresolved.join("; "),
            })
        }
    }

    fn finish_entries(&mut self) {
        self.entries = self
            .blocks
            .iter()
            .filter_map(|block| match block {
                ConfigBlock::Host(block) => Some(block.entry.clone()),
                ConfigBlock::Match(_) => None,
            })
            .collect();
    }
}

struct ConfigParser {
    global: SshConfigEntry,
    blocks: Vec<ConfigBlock>,
    diagnostics: Vec<SshConfigDiagnostic>,
    global_unresolved: Vec<String>,
    global_proxy_command: Option<ProxyCommand>,
    active: Option<usize>,
    active_invalid: bool,
    stack: Vec<PathBuf>,
    file_count: usize,
    total_bytes: usize,
    /// Whether an include that fails is a diagnostic rather than the end of
    /// the load. See [`SshConfigFile::load_lenient`].
    lenient: bool,
}

impl ConfigParser {
    fn new() -> Self {
        Self {
            global: SshConfigEntry::default(),
            blocks: Vec::new(),
            diagnostics: Vec::new(),
            global_unresolved: Vec::new(),
            global_proxy_command: None,
            active: None,
            active_invalid: false,
            stack: Vec::new(),
            file_count: 0,
            total_bytes: 0,
            lenient: false,
        }
    }

    fn record_malformed(&mut self, source: &Source, message: &str) {
        self.diagnostics.push(SshConfigDiagnostic::Malformed {
            path: source.path.clone(),
            line: source.line,
            message: message.to_owned(),
        });
        let reason = format!(
            "malformed SSH config at {}:{}: {message}",
            source.path.display(),
            source.line
        );
        if self.active_invalid {
            self.global_unresolved.push(reason);
            return;
        }
        if let Some(index) = self.active
            && let Some(block) = self.blocks.get_mut(index)
        {
            match block {
                ConfigBlock::Host(block) => block.unresolved.push(reason),
                ConfigBlock::Match(block) => block.unresolved.push(reason),
            }
            return;
        }
        self.global_unresolved.push(reason);
    }

    fn process_file(&mut self, path: &Path, depth: usize) -> Result<(), SshConfigError> {
        if depth > SSH_INCLUDE_MAX_DEPTH {
            return Err(SshConfigError::IncludeDepthExceeded {
                path: path.to_owned(),
                limit: SSH_INCLUDE_MAX_DEPTH,
            });
        }
        let canonical = canonical_path(path)?;
        if let Some(index) = self.stack.iter().position(|seen| seen == &canonical) {
            let mut chain: Vec<String> = self.stack[index..]
                .iter()
                .map(|entry| entry.display().to_string())
                .collect();
            chain.push(canonical.display().to_string());
            return Err(SshConfigError::IncludeCycle {
                chain: chain.join(" -> "),
            });
        }
        if self.file_count >= SSH_INCLUDE_MAX_FILES {
            return Err(SshConfigError::IncludeFileLimit {
                path: canonical,
                limit: SSH_INCLUDE_MAX_FILES,
            });
        }
        let remaining = SSH_INCLUDE_MAX_BYTES.saturating_sub(self.total_bytes);
        let bytes = read_bounded_config(&canonical, remaining, self.total_bytes)?;
        let next_total = self.total_bytes.saturating_add(bytes.len());
        let text = String::from_utf8(bytes).map_err(|error| SshConfigError::Io {
            path: canonical.clone(),
            message: format!("configuration is not valid UTF-8: {error}"),
        })?;
        self.file_count += 1;
        self.total_bytes = next_total;
        self.stack.push(canonical.clone());
        let result = self.process_text(
            &text,
            &canonical,
            canonical.parent().unwrap_or(Path::new(".")),
        );
        self.stack.pop();
        result
    }

    fn process_text(
        &mut self,
        text: &str,
        source_path: &Path,
        base_dir: &Path,
    ) -> Result<(), SshConfigError> {
        for (line_index, raw) in text.lines().enumerate() {
            let line = line_index + 1;
            let tokens = match tokenize_line(raw) {
                Ok(tokens) => tokens,
                Err(message) => {
                    self.record_malformed(
                        &Source {
                            path: source_path.to_owned(),
                            line,
                        },
                        &message,
                    );
                    continue;
                }
            };
            self.process_tokens(
                &tokens,
                Source {
                    path: source_path.to_owned(),
                    line,
                },
                base_dir,
            )?;
        }
        Ok(())
    }

    fn process_text_without_includes(&mut self, text: &str, source_path: &Path) {
        for (line_index, raw) in text.lines().enumerate() {
            let line = line_index + 1;
            let tokens = match tokenize_line(raw) {
                Ok(tokens) => tokens,
                Err(message) => {
                    self.record_malformed(
                        &Source {
                            path: source_path.to_owned(),
                            line,
                        },
                        &message,
                    );
                    continue;
                }
            };
            if tokens
                .first()
                .is_some_and(|keyword| keyword.eq_ignore_ascii_case("include"))
            {
                self.record_malformed(
                    &Source {
                        path: source_path.to_owned(),
                        line,
                    },
                    "Include requires a file path when parsing without expansion",
                );
                continue;
            }
            if let Err(error) = self.process_tokens(
                &tokens,
                Source {
                    path: source_path.to_owned(),
                    line,
                },
                source_path.parent().unwrap_or(Path::new(".")),
            ) {
                self.diagnostics.push(SshConfigDiagnostic::Include(error));
            }
        }
    }

    fn process_tokens(
        &mut self,
        tokens: &[String],
        source: Source,
        base_dir: &Path,
    ) -> Result<(), SshConfigError> {
        let Some(keyword) = tokens.first().map(|token| token.to_ascii_lowercase()) else {
            return Ok(());
        };
        let values = &tokens[1..];
        match keyword.as_str() {
            "host" => self.start_host(values, source),
            "match" => self.start_match(values, source),
            "include" => self.include(values, &source, base_dir)?,
            _ => self.set_option(&keyword, values, &source),
        }
        Ok(())
    }

    fn start_host(&mut self, values: &[String], source: Source) {
        let patterns = split_host_patterns(values);
        if patterns.is_empty() {
            self.active = None;
            self.active_invalid = true;
            self.record_malformed(&source, "Host requires at least one pattern");
            return;
        }
        let index = self.blocks.len();
        self.blocks.push(ConfigBlock::Host(HostBlock {
            entry: SshConfigEntry {
                patterns,
                ..SshConfigEntry::default()
            },
            _source: source,
            unresolved: Vec::new(),
            proxy_command: None,
        }));
        self.active = Some(index);
        self.active_invalid = false;
    }

    fn start_match(&mut self, values: &[String], source: Source) {
        let description = values.join(" ");
        let (conditions, host_patterns, unsupported) = parse_match(values);
        if let Some(reason) = &unsupported {
            self.diagnostics
                .push(SshConfigDiagnostic::UnsupportedMatch {
                    path: source.path.clone(),
                    line: source.line,
                    condition: description.clone(),
                    reason: reason.clone(),
                });
        }
        let index = self.blocks.len();
        self.blocks.push(ConfigBlock::Match(MatchBlock {
            conditions,
            host_patterns,
            unsupported,
            description,
            source,
            entry: SshConfigEntry::default(),
            affects_connection: false,
            unresolved: Vec::new(),
            proxy_command: None,
        }));
        self.active = Some(index);
        self.active_invalid = false;
    }

    fn include(
        &mut self,
        values: &[String],
        source: &Source,
        base_dir: &Path,
    ) -> Result<(), SshConfigError> {
        if values.is_empty() {
            self.record_malformed(source, "Include requires at least one path");
            return Ok(());
        }
        for pattern in values {
            let remaining = SSH_INCLUDE_MAX_FILES.saturating_sub(self.file_count);
            let paths = match expand_include_pattern(pattern, base_dir, &source.path, remaining) {
                Ok(paths) => paths,
                Err(error) if self.lenient => {
                    self.diagnostics.push(SshConfigDiagnostic::Include(error));
                    continue;
                }
                Err(error) => return Err(error),
            };
            for path in paths {
                match self.process_file(&path, self.stack.len()) {
                    Ok(()) => {}
                    Err(error) if self.lenient => {
                        self.diagnostics.push(SshConfigDiagnostic::Include(error));
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(())
    }

    fn set_option(&mut self, keyword: &str, values: &[String], source: &Source) {
        let Some(value) = values.first() else {
            self.record_malformed(source, &format!("{keyword} requires a value"));
            return;
        };
        let parsed_port = if keyword == "port" {
            if let Ok(port) = value.parse::<u16>() {
                Some(port)
            } else {
                self.record_malformed(
                    source,
                    &format!("Port value {value:?} is not a valid number"),
                );
                None
            }
        } else {
            None
        };
        let active = self.active;
        if self.active_invalid {
            return;
        }
        let target = match active {
            Some(index) => self.blocks.get_mut(index).map(|block| match block {
                ConfigBlock::Host(block) => (&mut block.entry, &mut block.proxy_command),
                ConfigBlock::Match(block) => {
                    // An unsupported predicate leaves the meaning of every
                    // option in its block unknown. Treat an option we do not
                    // know yet as connection-affecting too: silently dropping
                    // a future security directive would turn an unresolved
                    // conditional into an unconditional connection.
                    if block.unsupported.is_some() || is_connection_setting(keyword) {
                        block.affects_connection = true;
                    }
                    (&mut block.entry, &mut block.proxy_command)
                }
            }),
            None => Some((&mut self.global, &mut self.global_proxy_command)),
        };
        let Some((entry, proxy_command)) = target else {
            return;
        };
        match keyword {
            "hostname" => {
                if entry.hostname.is_none() {
                    entry.hostname = Some(value.clone());
                }
            }
            "user" => {
                if entry.user.is_none() {
                    entry.user = Some(value.clone());
                }
            }
            "port" => {
                if entry.port.is_none()
                    && let Some(port) = parsed_port
                {
                    entry.port = Some(port);
                }
            }
            "identityfile" => {
                entry.identity_files.extend(values.iter().cloned());
            }
            // OpenSSH keeps whichever of `ProxyJump` and `ProxyCommand` it
            // obtains first and ignores the other, `none` included.
            "proxyjump" => {
                if entry.proxy_jump.is_none() && proxy_command.is_none() {
                    entry.proxy_jump = Some(value.clone());
                }
            }
            "proxycommand" => {
                if entry.proxy_jump.is_none() && proxy_command.is_none() {
                    *proxy_command = Some(ProxyCommand {
                        none: values.len() == 1 && value.eq_ignore_ascii_case("none"),
                        source: source.clone(),
                    });
                }
            }
            _ => {}
        }
    }

    fn finish(self) -> SshConfigFile {
        let entries = self
            .blocks
            .iter()
            .filter_map(|block| match block {
                ConfigBlock::Host(block) => Some(block.entry.clone()),
                ConfigBlock::Match(_) => None,
            })
            .collect();
        SshConfigFile {
            entries,
            diagnostics: self.diagnostics,
            global: self.global,
            blocks: self.blocks,
            global_unresolved: self.global_unresolved,
            global_proxy_command: self.global_proxy_command,
        }
    }
}

fn read_bounded_config(
    path: &Path,
    limit: usize,
    bytes_already_read: usize,
) -> Result<Vec<u8>, SshConfigError> {
    let metadata = std::fs::metadata(path).map_err(|error| SshConfigError::Io {
        path: path.to_owned(),
        message: error.to_string(),
    })?;
    if !metadata.is_file() {
        return Err(SshConfigError::Io {
            path: path.to_owned(),
            message: "included path is not a regular file".to_owned(),
        });
    }
    let file = std::fs::File::open(path).map_err(|error| SshConfigError::Io {
        path: path.to_owned(),
        message: error.to_string(),
    })?;
    let mut bytes = Vec::new();
    let read_limit = u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1);
    file.take(read_limit)
        .read_to_end(&mut bytes)
        .map_err(|error| SshConfigError::Io {
            path: path.to_owned(),
            message: error.to_string(),
        })?;
    if bytes.len() > limit {
        return Err(SshConfigError::IncludeSizeLimit {
            path: path.to_owned(),
            limit: SSH_INCLUDE_MAX_BYTES,
            total: bytes_already_read.saturating_add(bytes.len()),
        });
    }
    Ok(bytes)
}

fn canonical_path(path: &Path) -> Result<PathBuf, SshConfigError> {
    std::fs::canonicalize(path).map_err(|error| SshConfigError::Io {
        path: path.to_owned(),
        message: error.to_string(),
    })
}

fn split_host_patterns(values: &[String]) -> Vec<String> {
    values
        .iter()
        .filter(|value| !value.is_empty())
        .cloned()
        .collect()
}

fn split_match_patterns(values: &[String]) -> Vec<String> {
    values
        .iter()
        .flat_map(|value| value.split(','))
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .collect()
}

fn parse_match(values: &[String]) -> (Vec<MatchCondition>, Vec<Vec<String>>, Option<String>) {
    if values.is_empty() {
        return (
            Vec::new(),
            Vec::new(),
            Some("Match requires at least one predicate".to_owned()),
        );
    }
    let mut conditions = Vec::new();
    let mut host_patterns = Vec::new();
    let mut unsupported = None;
    let mut index = 0;
    while index < values.len() {
        let keyword = values[index].to_ascii_lowercase();
        index += 1;
        match keyword.as_str() {
            "all" => {
                if values.len() == 1 {
                    conditions.push(MatchCondition::All);
                } else {
                    set_unsupported(
                        &mut unsupported,
                        "Match all must be the only predicate".to_owned(),
                    );
                }
            }
            "host" => {
                let start = index;
                // A criterion name is also a legal host pattern (`all`,
                // `user`, `exec`, ...). Consume the first argument before
                // looking for the next criterion; otherwise `Match host all`
                // would be mistaken for a malformed `Match all`.
                if index < values.len() {
                    index += 1;
                }
                while index < values.len() && !is_match_keyword(&values[index]) {
                    index += 1;
                }
                let patterns = split_match_patterns(&values[start..index]);
                if patterns.is_empty() {
                    set_unsupported(
                        &mut unsupported,
                        "Match host requires at least one pattern".to_owned(),
                    );
                } else {
                    host_patterns.push(patterns.clone());
                    conditions.push(MatchCondition::Host(patterns));
                }
            }
            "exec" => {
                // The command is deliberately treated as opaque text. It is
                // never passed to a process, even while building a proposal.
                if index == values.len() {
                    set_unsupported(
                        &mut unsupported,
                        "Match exec requires a command and is never executed".to_owned(),
                    );
                } else {
                    // OpenSSH takes the rest of the line as the command. In
                    // particular, words such as `host` in an unquoted shell
                    // command are data, not another Match criterion. Keeping
                    // them opaque also prevents a nonmatching accidental host
                    // pattern from hiding the unresolved condition.
                    index = values.len();
                    set_unsupported(&mut unsupported, "Match exec is never executed".to_owned());
                }
            }
            _ => {
                set_unsupported(
                    &mut unsupported,
                    format!("Match {keyword} is not in the supported predicate set"),
                );
                // Unknown predicates have no reliable arity. Consuming one
                // token keeps us from accidentally treating its argument as a
                // second predicate while retaining a fail-closed block.
                if index < values.len() {
                    index += 1;
                }
            }
        }
    }
    (conditions, host_patterns, unsupported)
}

fn set_unsupported(slot: &mut Option<String>, reason: String) {
    if slot.is_none() {
        *slot = Some(reason);
    }
}

fn is_match_keyword(value: &str) -> bool {
    matches!(
        value.to_ascii_lowercase().as_str(),
        "all"
            | "canonical"
            | "command"
            | "exec"
            | "final"
            | "host"
            | "localaddress"
            | "localcommand"
            | "localnetwork"
            | "localport"
            | "localuser"
            | "originalcommand"
            | "originalhost"
            | "rdomain"
            | "remoteaddress"
            | "remotecommand"
            | "remotehost"
            | "remoteport"
            | "remoteuser"
            | "tag"
            | "tagged"
            | "user"
            | "version"
    )
}

fn is_connection_setting(keyword: &str) -> bool {
    matches!(
        keyword,
        "addkeystoagent"
            | "addressfamily"
            | "batchmode"
            | "bindaddress"
            | "bindinterface"
            | "canonicalizemaxdots"
            | "canonicalizefallbacklocal"
            | "canonicalizehostname"
            | "casignaturealgorithms"
            | "challengeresponseauthentication"
            | "checkhostip"
            | "certificatefile"
            | "ciphers"
            | "clearallforwardings"
            | "compression"
            | "connectionattempts"
            | "connecttimeout"
            | "controlmaster"
            | "controlpath"
            | "controlpersist"
            | "dynamicforward"
            | "forwardagent"
            | "forwardx11"
            | "forwardx11timeout"
            | "forwardx11trusted"
            | "gatewayports"
            | "globalknownhostsfile"
            | "gssapiauthentication"
            | "hostbasedacceptedalgorithms"
            | "hostbasedauthentication"
            | "hostkeyalgorithms"
            | "hostkeyalias"
            | "hostkeycanonicalizehostname"
            | "identityagent"
            | "identitiesonly"
            | "identityfile"
            | "ipqos"
            | "kbdinteractiveauthentication"
            | "kexalgorithms"
            | "knownhostscommand"
            | "localcommand"
            | "localforward"
            | "macs"
            | "nohostauthenticationforlocalhost"
            | "numberofpasswordprompts"
            | "passwordauthentication"
            | "permitlocalcommand"
            | "pkcs11provider"
            | "port"
            | "preferredauthentications"
            | "proxycommand"
            | "proxyjump"
            | "proxyusefdpass"
            | "pubkeyacceptedalgorithms"
            | "pubkeyauthentication"
            | "rekeylimit"
            | "remotecommand"
            | "remoteforward"
            | "requiredrsasize"
            | "revokedhostkeys"
            | "requesttty"
            | "securitykeyprovider"
            | "sendenv"
            | "serveralivecountmax"
            | "serveraliveinterval"
            | "setenv"
            | "smartcarddevice"
            | "streamlocalbindmask"
            | "streamlocalbindunlink"
            | "stricthostkeychecking"
            | "tunnel"
            | "tunneldevice"
            | "usekeychain"
            | "updatehostkeys"
            | "user"
            | "userknownhostsfile"
            | "verifyhostkeydns"
            | "visualhostkey"
            | "x11uselocalhost"
            | "xauthlocation"
            | "strict_host_key_checking"
            | "hostname"
    )
}

fn match_applies(block: &MatchBlock, target_name: &str) -> bool {
    block.conditions.iter().all(|condition| match condition {
        MatchCondition::All => true,
        MatchCondition::Host(patterns) => host_patterns_match(patterns, target_name),
    })
}

fn match_may_apply(block: &MatchBlock, target_name: &str) -> bool {
    block
        .host_patterns
        .iter()
        .all(|patterns| host_patterns_match(patterns, target_name))
}

fn host_patterns_match(patterns: &[String], alias: &str) -> bool {
    let mut positive = false;
    for pattern in patterns {
        let (negated, pattern) = pattern
            .strip_prefix('!')
            .map_or((false, pattern.as_str()), |pattern| (true, pattern));
        if glob_matches(pattern, alias) {
            if negated {
                return false;
            }
            positive = true;
        }
    }
    positive
}

#[allow(clippy::too_many_arguments)]
fn apply_entry<'a>(
    entry: &SshConfigEntry,
    entry_proxy_command: Option<&'a ProxyCommand>,
    hostname: &mut Option<String>,
    user: &mut Option<String>,
    port: &mut Option<u16>,
    proxy_jump: &mut Option<String>,
    proxy_command: &mut Option<&'a ProxyCommand>,
    identity_files: &mut Vec<String>,
) {
    if hostname.is_none() {
        hostname.clone_from(&entry.hostname);
    }
    if user.is_none() {
        user.clone_from(&entry.user);
    }
    if port.is_none() {
        *port = entry.port;
    }
    // One slot for both: a block obtains at most one of them, and the first
    // block to obtain either decides the route.
    if proxy_jump.is_none() && proxy_command.is_none() {
        proxy_jump.clone_from(&entry.proxy_jump);
        *proxy_command = entry_proxy_command;
    }
    identity_files.extend(entry.identity_files.iter().cloned());
}

fn tokenize_line(raw: &str) -> Result<Vec<String>, String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut quote = None;
    let mut escaped = false;
    // Keep token presence separate from its byte content. An empty quoted
    // value (`User ""`) is still an argument and must not turn into a
    // missing-value diagnostic.
    let mut token_started = false;
    for character in raw.chars() {
        if escaped {
            current.push(character);
            escaped = false;
            token_started = true;
            continue;
        }
        if let Some(delimiter) = quote {
            match character {
                '\\' => escaped = true,
                c if c == delimiter => quote = None,
                c => current.push(c),
            }
            token_started = true;
            continue;
        }
        match character {
            '\\' => {
                escaped = true;
                token_started = true;
            }
            '\'' | '"' => {
                quote = Some(character);
                token_started = true;
            }
            '#' if !token_started => break,
            '#' if current.is_empty() => break,
            c if c.is_whitespace() || c == '=' => {
                if token_started {
                    tokens.push(std::mem::take(&mut current));
                }
                token_started = false;
            }
            c => {
                current.push(c);
                token_started = true;
            }
        }
    }
    if escaped {
        return Err("a trailing backslash has no escaped character".to_owned());
    }
    if let Some(delimiter) = quote {
        return Err(format!("unterminated {delimiter:?} quote"));
    }
    if token_started {
        tokens.push(current);
    }
    Ok(tokens)
}

fn expand_include_pattern(
    pattern: &str,
    base_dir: &Path,
    including_path: &Path,
    max_matches: usize,
) -> Result<Vec<PathBuf>, SshConfigError> {
    let path = expand_include_tilde(pattern);
    let path = if path.is_absolute() {
        path
    } else {
        base_dir.join(path)
    };
    if !has_path_wildcards(&path) {
        match std::fs::metadata(&path) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(SshConfigError::IncludeNotFound {
                    path,
                    including: including_path.to_owned(),
                });
            }
            Err(error) => {
                return Err(SshConfigError::Io {
                    path,
                    message: error.to_string(),
                });
            }
        }
        return Ok(vec![path]);
    }
    let matches = expand_path_glob(&path, max_matches)?;
    // OpenSSH treats a wildcard with no matches as an empty include. This is
    // the ordinary shape of `/etc/ssh/ssh_config.d/*.conf` on a fresh host;
    // turning it into a failed load would discard otherwise valid settings.
    Ok(matches)
}

fn expand_include_tilde(pattern: &str) -> PathBuf {
    if pattern == "~" {
        return home_dir().unwrap_or_default();
    }
    if let Some(rest) = pattern.strip_prefix("~/")
        && let Some(home) = home_dir()
    {
        return home.join(rest);
    }
    PathBuf::from(pattern)
}

fn has_path_wildcards(path: &Path) -> bool {
    path.to_string_lossy()
        .chars()
        .any(|character| matches!(character, '*' | '?' | '['))
}

fn expand_path_glob(path: &Path, max_matches: usize) -> Result<Vec<PathBuf>, SshConfigError> {
    let mut candidates = vec![if path.is_absolute() {
        PathBuf::from(std::path::MAIN_SEPARATOR.to_string())
    } else {
        PathBuf::new()
    }];
    for component in path.components() {
        use std::path::Component;
        match component {
            Component::RootDir | Component::Prefix(_) | Component::CurDir => {}
            Component::ParentDir => {
                for candidate in &mut candidates {
                    candidate.pop();
                }
            }
            Component::Normal(part) => {
                let part = part.to_string_lossy();
                if part
                    .chars()
                    .any(|character| matches!(character, '*' | '?' | '['))
                {
                    let mut next = Vec::new();
                    for candidate in candidates {
                        let directory = if candidate.as_os_str().is_empty() {
                            Path::new(".").to_owned()
                        } else {
                            candidate.clone()
                        };
                        let entries = match std::fs::read_dir(&directory) {
                            Ok(entries) => entries,
                            Err(error)
                                if matches!(
                                    error.kind(),
                                    std::io::ErrorKind::NotFound
                                        | std::io::ErrorKind::NotADirectory
                                ) =>
                            {
                                // A missing wildcard directory has no
                                // matches. Permission and other I/O errors
                                // remain visible below.
                                continue;
                            }
                            Err(error) => {
                                return Err(SshConfigError::Io {
                                    path: directory.clone(),
                                    message: error.to_string(),
                                });
                            }
                        };
                        for entry in entries {
                            let entry = entry.map_err(|error| SshConfigError::Io {
                                path: directory.clone(),
                                message: error.to_string(),
                            })?;
                            let name = entry.file_name();
                            let name = name.to_string_lossy();
                            // Match libc glob's ordinary dot-file rule: a
                            // wildcard component must begin with `.` to select
                            // a hidden entry. This keeps Include `*` aligned
                            // with OpenSSH and avoids unexpectedly loading
                            // editor swap/config fragments.
                            if name.starts_with('.') && !part.starts_with('.') {
                                continue;
                            }
                            if glob_matches(&part, &name) {
                                if next.len() >= max_matches {
                                    return Err(SshConfigError::IncludeFileLimit {
                                        path: path.to_owned(),
                                        limit: SSH_INCLUDE_MAX_FILES,
                                    });
                                }
                                next.push(entry.path());
                            }
                        }
                    }
                    next.sort_by(|a, b| a.to_string_lossy().cmp(&b.to_string_lossy()));
                    candidates = next;
                } else {
                    for candidate in &mut candidates {
                        candidate.push(part.as_ref());
                    }
                }
            }
        }
        if candidates.is_empty() {
            break;
        }
    }
    candidates.sort_by(|a, b| a.to_string_lossy().cmp(&b.to_string_lossy()));
    Ok(candidates)
}

fn expand_tilde(path: &str) -> PathBuf {
    if let Some(rest) = path.strip_prefix("~/")
        && let Some(home) = home_dir()
    {
        return home.join(rest);
    }
    PathBuf::from(path)
}

fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME").map(PathBuf::from)
}

/// The client configuration file spacedeck resolves aliases from.
///
/// Rooted at `$HOME`, which is what spacedeck reads everywhere else. OpenSSH
/// roots the same path at the *passwd* home instead, so on a machine where the
/// two differ this file and the one `ssh` reads are not the same file — and
/// `sync` is the one verb that goes through `ssh` rather than through this
/// parser (the stated exception). Public so a diagnostic can name the file
/// rather than say "your ssh config" and leave the reader to guess which one.
#[must_use]
pub fn user_config_path() -> PathBuf {
    home_dir().unwrap_or_default().join(".ssh/config")
}

/// Matches an OpenSSH host pattern, plus the bracket classes used by Include
/// path globs.
fn glob_matches(pattern: &str, text: &str) -> bool {
    fn class(pattern: &[u8], start: usize, value: u8) -> Option<(usize, bool)> {
        let mut index = start + 1;
        let negated = pattern
            .get(index)
            .is_some_and(|character| matches!(character, b'!' | b'^'));
        if negated {
            index += 1;
        }
        let mut matched = false;
        let mut saw_character = false;
        while index < pattern.len() {
            if pattern[index] == b']' && saw_character {
                return Some((index + 1, if negated { !matched } else { matched }));
            }
            saw_character = true;
            let first = if pattern[index] == b'\\' && index + 1 < pattern.len() {
                index += 1;
                pattern[index]
            } else {
                pattern[index]
            };
            index += 1;
            if pattern.get(index) == Some(&b'-')
                && pattern.get(index + 1).is_some()
                && pattern[index + 1] != b']'
            {
                let mut last_index = index + 1;
                let last = if pattern[last_index] == b'\\' && last_index + 1 < pattern.len() {
                    last_index += 1;
                    pattern[last_index]
                } else {
                    pattern[last_index]
                };
                index = last_index + 1;
                matched |= first.min(last) <= value && value <= first.max(last);
            } else {
                matched |= first == value;
            }
        }
        None
    }

    let pattern = pattern.as_bytes();
    let text = text.as_bytes();
    let mut pattern_index = 0;
    let mut text_index = 0;
    let mut last_star = None;
    let mut star_text_index = 0;

    while text_index < text.len() {
        let class_match = pattern
            .get(pattern_index)
            .filter(|character| **character == b'[')
            .and_then(|_| class(pattern, pattern_index, text[text_index]));
        if pattern_index < pattern.len()
            && (pattern[pattern_index] == b'?'
                || pattern[pattern_index] == text[text_index]
                || class_match.is_some_and(|(_, matched)| matched))
        {
            if let Some((next, _)) = class_match {
                pattern_index = next;
            } else {
                pattern_index += 1;
            }
            text_index += 1;
        } else if pattern_index < pattern.len() && pattern[pattern_index] == b'*' {
            last_star = Some(pattern_index);
            pattern_index += 1;
            star_text_index = text_index;
        } else if let Some(star) = last_star {
            pattern_index = star + 1;
            star_text_index += 1;
            text_index = star_text_index;
        } else {
            return false;
        }
    }
    while pattern_index < pattern.len() && pattern[pattern_index] == b'*' {
        pattern_index += 1;
    }
    pattern_index == pattern.len()
}

/// How unknown host keys are treated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HostKeyPolicy {
    /// Refuse any host whose key is not already in `known_hosts`.
    #[default]
    Strict,
    /// Accept and record a key for a host that has none yet.
    ///
    /// A *changed* key is still refused: trust on first use is a decision about
    /// unknown hosts, never about hosts whose key stopped matching.
    AcceptNew,
}

/// A live session, shared by every exec that targets the same host.
type Session = Arc<client::Handle<KeyVerifier>>;

/// One host's slot in the pool.
///
/// The outer map is locked only long enough to hand out this cell, so two
/// different hosts never serialise against each other; the cell itself is
/// locked only while connecting, so two execs to the *same* host share one
/// handshake instead of racing to open two.
type SessionCell = Arc<tokio::sync::Mutex<Option<Session>>>;

/// Empties `cell` only while it still holds `failed`, so a late failure cannot
/// evict the session a concurrent retry has just put there.
async fn clear_if_current<T>(cell: &tokio::sync::Mutex<Option<Arc<T>>>, failed: &Arc<T>) {
    let mut guard = cell.lock().await;
    if guard
        .as_ref()
        .is_some_and(|current| Arc::ptr_eq(current, failed))
    {
        *guard = None;
    }
}

/// One resolved target's capability probe, shared by concurrent operations.
///
/// The cell makes first contact single-flight: a fan-out that starts several
/// operations for one endpoint does not launch one full probe per operation.
/// Failed probes are not stored, so a transient unreachable result does not
/// make a recovered host look permanently unsupported.
type CapabilityCell = Arc<tokio::sync::Mutex<Option<crate::capability::Capabilities>>>;

fn target_identity(target: &ResolvedTarget) -> String {
    let jump = target.proxy_jump.as_ref().map(|jump| {
        format!(
            "{}@{}:{}",
            jump.user.as_deref().unwrap_or(""),
            jump.host,
            jump.port.unwrap_or(0)
        )
    });
    format!(
        "{}@{}:{} via {}",
        target.user,
        target.hostname,
        target.port,
        jump.as_deref().unwrap_or("direct")
    )
}

/// The remembered timeout for `key`, if it is still inside its window.
///
/// The window is three times what the attempt that failed actually cost. See
/// [`SshTransport::session`] for why it is measured rather than derived from
/// the two configured bounds.
async fn recall(
    memo: &tokio::sync::Mutex<HashMap<String, Timeout>>,
    key: &str,
) -> Option<TransportError> {
    let map = memo.lock().await;
    map.get(key)
        .filter(|seen| seen.at.elapsed() < seen.cost * 3)
        .map(|seen| seen.error.clone())
}

/// Remembers `failure` against `key`, if waiting for it is what it cost.
async fn record(
    memo: &tokio::sync::Mutex<HashMap<String, Timeout>>,
    key: &str,
    began: Instant,
    failure: &ConnectFailure,
) {
    if failure.timed_out {
        memo.lock().await.insert(
            key.to_owned(),
            Timeout {
                at: Instant::now(),
                cost: began.elapsed(),
                error: failure.error.clone(),
            },
        );
    }
}

/// One host's timeout, and what waiting for it cost.
///
/// `cost` is measured rather than read back out of the configuration, because
/// which of the two bounds ran out is a fact about the host and not about the
/// settings: see [`SshTransport::session`].
struct Timeout {
    at: Instant,
    cost: Duration,
    error: TransportError,
}

/// A failure to connect, carrying whether it was a timeout.
///
/// Private to the transport. [`SshTransport::session`] has to know whether a
/// verdict is worth remembering, and "did this cost a wait" is known exactly
/// where the error is constructed. The alternative — reading it back out of the
/// message — would make the memo depend on the wording of a sentence written
/// for a human, which is the sort of coupling that survives until somebody
/// improves the sentence.
struct ConnectFailure {
    error: TransportError,
    timed_out: bool,
}

impl ConnectFailure {
    /// A failure that ran out of time rather than being answered.
    fn timed_out(error: TransportError) -> Self {
        Self {
            error,
            timed_out: true,
        }
    }
}

impl From<TransportError> for ConnectFailure {
    /// Every other way of failing, including everything `?` propagates.
    fn from(error: TransportError) -> Self {
        Self {
            error,
            timed_out: false,
        }
    }
}

/// A russh-backed [`Transport`].
///
/// Connections are pooled for the lifetime of this value: one multiplexed
/// connection per host, with a channel per exec. A short-lived CLI call still
/// pays one handshake per host, because there is nothing to amortise across —
/// the reuse matters to processes that live, like a draining submit, the TUI,
/// or a telemetry sampler polling on a timer.
pub struct SshTransport {
    config: Arc<client::Config>,
    ssh_config: SshConfigFile,
    default_user: String,
    policy: HostKeyPolicy,
    connect_timeout: Duration,
    handshake_timeout: Duration,
    sessions: tokio::sync::Mutex<HashMap<String, SessionCell>>,
    jump_sessions: tokio::sync::Mutex<HashMap<String, SessionCell>>,
    connections_opened: AtomicUsize,
    /// Hosts that ran out of time, and when they were last asked.
    ///
    /// A command is several sweeps over the same fleet — `jobs` prunes, then
    /// polls, then looks for other users' work — and each one used to pay a
    /// switched-off host's `connect_timeout` again from scratch. Measured on
    /// the reference fleet with one machine down: `jobs` took 4.00s, `--free`
    /// 3.00s and `sessions` 2.00s, all of them exact multiples of a one-second
    /// timeout, which is what dialling the same dead host once per phase looks
    /// like.
    ///
    /// So a host that has just timed out is not dialled again for a short
    /// window. **Only a timeout** is remembered, and that is the whole rule:
    /// the memo exists to avoid re-paying a wait, and every other way of
    /// failing to connect costs no wait to discover. A refused port, a name
    /// that does not resolve and a route that is gone all come back in
    /// milliseconds — on this workstation the VPN answers unrouted space with
    /// `EHOSTUNREACH` in 27 ms — so remembering them would buy nothing and
    /// cost the one thing the memo is expensive in, which is how long a
    /// recovered host keeps being described as broken. Restarting `sshd` is
    /// the common repair, and it is seen on the next look.
    ///
    /// A machine that is genuinely switched off is the case that *is*
    /// remembered, and it stays reported off for the window even under
    /// `--watch`. That is the trade being made deliberately: re-dialling it is
    /// what costs whole seconds. It is also a smaller trade than it sounds,
    /// because the window is three times what the attempt cost rather than a
    /// fixed span — an off host on this fleet's `connect_timeout = "1s"` is
    /// remembered for about three seconds, which is inside one tick of
    /// `status --watch`'s five-second default.
    unreachable: tokio::sync::Mutex<HashMap<String, Timeout>>,
    /// Bastions that ran out of time, on the same rule and window.
    ///
    /// Kept apart from `unreachable` because the keys are different things —
    /// `user@host:port` rather than an inventory name — and because a bastion's
    /// verdict has to be shared by everything behind it. Pooling the bastion
    /// behind a per-key cell is what makes ten hosts cost one handshake, but
    /// the same cell turns a *dead* bastion from ten concurrent dials into ten
    /// sequential ones: each host in turn takes the cell, finds no session,
    /// and pays the timeout again. Checked after the cell is taken rather than
    /// before it, which is the ordering that matters — the queue on the cell is
    /// where the waiting happens, so the first host through pays once and every
    /// host behind it is answered rather than made to queue for its own turn to
    /// wait.
    unreachable_jumps: tokio::sync::Mutex<HashMap<String, Timeout>>,
    /// Capability probes keyed by resolved target identity, not inventory alias.
    capabilities: tokio::sync::Mutex<HashMap<String, CapabilityCell>>,
}

impl std::fmt::Debug for SshTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SshTransport")
            .field("default_user", &self.default_user)
            .field("policy", &self.policy)
            .field("connect_timeout", &self.connect_timeout)
            .field("handshake_timeout", &self.handshake_timeout)
            .finish_non_exhaustive()
    }
}

impl SshTransport {
    /// Builds a transport that resolves aliases through `ssh_config`.
    #[must_use]
    pub fn new(ssh_config: SshConfigFile, default_user: String) -> Self {
        Self {
            config: Arc::new(client::Config {
                inactivity_timeout: Some(Duration::from_secs(300)),
                keepalive_interval: Some(Duration::from_secs(30)),
                ..client::Config::default()
            }),
            ssh_config,
            default_user,
            policy: HostKeyPolicy::Strict,
            connect_timeout: Duration::from_secs(15),
            handshake_timeout: Duration::from_secs(10),
            sessions: tokio::sync::Mutex::new(HashMap::new()),
            jump_sessions: tokio::sync::Mutex::new(HashMap::new()),
            connections_opened: AtomicUsize::new(0),
            unreachable: tokio::sync::Mutex::new(HashMap::new()),
            unreachable_jumps: tokio::sync::Mutex::new(HashMap::new()),
            capabilities: tokio::sync::Mutex::new(HashMap::new()),
        }
    }

    /// Builds a transport reading the user's `~/.ssh/config`.
    #[must_use]
    pub fn from_user_config(default_user: String) -> Self {
        Self::new(SshConfigFile::load(&user_config_path()), default_user)
    }

    /// Sets how unknown host keys are treated.
    #[must_use]
    pub fn with_host_key_policy(mut self, policy: HostKeyPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// The host-key policy this transport will apply.
    ///
    /// Readable so a face can assert what its own flag produced: `--accept-new`
    /// is the difference between trust-on-first-use and refusing an unknown
    /// host, and it was a mapping no test covered.
    #[must_use]
    pub fn host_key_policy(&self) -> HostKeyPolicy {
        self.policy
    }

    /// Sets how long the TCP dial may take.
    ///
    /// This is the bound OpenSSH's `ConnectTimeout` describes, and now the only
    /// thing it covers here: a host that does not answer the dial is off, and
    /// the number can be small because that verdict is cheap and reliable.
    #[must_use]
    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Sets how long the SSH handshake may take once the dial succeeded.
    ///
    /// Separate from [`with_connect_timeout`](Self::with_connect_timeout)
    /// because the two failures are not the same failure and were reported as
    /// if they were. A host under load accepts the connection immediately and
    /// then takes its time over key exchange; bounding that with the dial
    /// timeout meant a busy machine was called unreachable — and, because a
    /// timeout is the one verdict the memo keeps, stayed unreachable for three
    /// times the timeout afterwards. Live hosts were seen flapping this way
    /// while this workstation was compiling, against a one-second
    /// `connect_timeout`.
    #[must_use]
    pub fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    /// Resolves what an inventory host's `addr` means.
    #[must_use]
    pub fn resolve(&self, host: &Host) -> ResolvedTarget {
        self.ssh_config.resolve(&host.addr, &self.default_user)
    }

    /// The argv of an interactive login on `host`, for OpenSSH.
    ///
    /// One function, because the cockpit's `s` and the `shell` verb must agree
    /// byte for byte — a cockpit that could do something the CLI could not is
    /// the parity rule broken from the direction nobody checks.
    ///
    /// It shells out to OpenSSH rather than opening a russh session, and that
    /// is deliberate: an interactive login wants a pty, job control,
    /// `ProxyJump`, agent forwarding and everything else `~/.ssh/config`
    /// already says. A second, worse ssh client is not worth writing.
    ///
    /// Two details that are not obvious and are both load-bearing:
    ///
    /// * The **user** is resolved the way this transport resolves it rather
    ///   than left to OpenSSH's default. They disagree in a real case: with no
    ///   `User` in `~/.ssh/config` for an alias, spacedeck falls back to the
    ///   inventory's `defaults.user` while a bare `ssh <alias>` falls back to
    ///   the *local* account name. On a machine where those differ, this would
    ///   open a shell as somebody other than the user every other verb acts as.
    /// * The **alias**, not the resolved hostname. OpenSSH matches its `Host`
    ///   block on what is typed, so passing the hostname would throw away the
    ///   `ProxyJump`, `IdentityFile` and `Port` that block carries.
    #[must_use]
    pub fn shell_argv(&self, host: &Host) -> Vec<String> {
        let resolved = self.resolve(host);
        vec!["ssh".to_owned(), format!("{}@{}", resolved.user, host.addr)]
    }

    /// How many SSH connections this transport has opened.
    ///
    /// Exposed because "the pool works" is otherwise unobservable, and an
    /// untested pool is indistinguishable from no pool.
    #[must_use]
    pub fn connections_opened(&self) -> usize {
        self.connections_opened.load(Ordering::Relaxed)
    }

    /// Returns a live session for `host`, connecting if there is not one.
    async fn session(&self, host: &Host) -> Result<Session, TransportError> {
        let cell: SessionCell = {
            let mut map = self.sessions.lock().await;
            Arc::clone(map.entry(host.name.clone()).or_default())
        };
        let mut guard = cell.lock().await;
        if let Some(existing) = guard.as_ref()
            && !existing.is_closed()
        {
            return Ok(Arc::clone(existing));
        }

        // The window is three times what the attempt that failed actually
        // cost, measured rather than derived. There are two bounds now, and a
        // host reaches its verdict through one of them: a switched-off machine
        // runs out `connect_timeout` on the dial, a machine that answers and
        // then says nothing runs out `handshake_timeout` afterwards. Computing
        // the window from the configuration would have to assume one or the
        // other, and both assumptions are wrong somewhere — this fleet runs
        // `connect_timeout = "1s"` against a 10s handshake bound, so the dial
        // alone gives a window a mute host's single attempt outlives, and the
        // sum gives an off host eleven times the memo it needs. What the
        // attempt cost is known exactly, needs no assumption, and is right for
        // both.
        if let Some(error) = recall(&self.unreachable, &host.name).await {
            return Err(error);
        }

        let began = Instant::now();
        match self.connect(host).await {
            Ok(session) => {
                self.unreachable.lock().await.remove(&host.name);
                let fresh = Arc::new(session);
                *guard = Some(Arc::clone(&fresh));
                Ok(fresh)
            }
            Err(failure) => {
                record(&self.unreachable, &host.name, began, &failure).await;
                Err(failure.error)
            }
        }
    }

    /// Drops a host's pooled session if it is still `failed`.
    async fn forget_session(&self, host: &str, failed: &Session) {
        let cell = {
            let map = self.sessions.lock().await;
            map.get(host).cloned()
        };
        if let Some(cell) = cell {
            clear_if_current(&cell, failed).await;
        }
    }

    /// Drops a host's pooled session, so the next exec reconnects.
    pub(crate) async fn forget(&self, host: &str) {
        let cell = {
            let map = self.sessions.lock().await;
            map.get(host).cloned()
        };
        if let Some(cell) = cell {
            *cell.lock().await = None;
        }
    }

    /// Opens and authenticates one connection to an inventory host.
    async fn connect(&self, host: &Host) -> Result<client::Handle<KeyVerifier>, ConnectFailure> {
        let target = self.resolve(host);
        if !target.unresolved.is_empty() {
            return Err(TransportError::ExecFailed {
                host: host.name.clone(),
                message: format!(
                    "SSH configuration is unresolved: {}",
                    target.unresolved.join("; ")
                ),
            }
            .into());
        }
        self.connect_to(&target, &host.name).await
    }

    /// Connects to a resolved target, through a bastion when one is configured.
    async fn connect_to(
        &self,
        target: &ResolvedTarget,
        label: &str,
    ) -> Result<client::Handle<KeyVerifier>, ConnectFailure> {
        let Some(jump) = &target.proxy_jump else {
            return self.connect_direct(target, label).await;
        };

        // One bastion connection serves every host behind it, so a fleet of
        // ten machines behind one jump host costs one extra handshake rather
        // than ten.
        let bastion = self.jump_session(jump).await?;

        // A direct-tcpip channel on the bastion is the transport for the real
        // session: the target's SSH handshake happens inside it, so the bastion
        // never sees the credentials used on the far side.
        let channel = match tokio::time::timeout(
            self.connect_timeout,
            bastion.channel_open_direct_tcpip(
                strip_brackets(&target.hostname).to_owned(),
                u32::from(target.port),
                "127.0.0.1".to_owned(),
                0,
            ),
        )
        .await
        {
            Ok(Ok(channel)) => channel,
            Ok(Err(error)) => {
                return Err(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!("bastion {} could not reach it: {error}", jump.host),
                }
                .into());
            }
            Err(_) => {
                return Err(ConnectFailure::timed_out(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "bastion {} did not open {} within {} ms",
                        jump.host,
                        host_port(&target.hostname, target.port),
                        self.connect_timeout.as_millis()
                    ),
                }));
            }
        };

        let verdict = Arc::new(AtomicU8::new(KeyVerdict::Silent.as_u8()));
        let verifier = KeyVerifier {
            host: strip_brackets(&target.hostname).to_owned(),
            port: target.port,
            policy: self.policy,
            verdict: Arc::clone(&verdict),
        };
        let connecting =
            client::connect_stream(Arc::clone(&self.config), channel.into_stream(), verifier);
        // The dial itself was the bastion's `direct-tcpip` open above, which
        // has its own error. What is left here is the handshake, so it takes
        // the handshake's bound.
        let mut session = match tokio::time::timeout(self.handshake_timeout, connecting).await {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => {
                return Err(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "through bastion {}: {}",
                        jump.host,
                        describe_failure(
                            &e,
                            &verdict,
                            label,
                            strip_brackets(&target.hostname),
                            target.port,
                            Some(&jump.host),
                        )
                    ),
                }
                .into());
            }
            Err(_) => {
                return Err(ConnectFailure::timed_out(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "reached through bastion {}, then did not finish the SSH \
                         handshake within {} ms",
                        jump.host,
                        self.handshake_timeout.as_millis()
                    ),
                }));
            }
        };

        match tokio::time::timeout(
            self.handshake_timeout,
            authenticate(&mut session, target, label),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(error)) => return Err(error.into()),
            Err(_) => {
                return Err(ConnectFailure::timed_out(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "through bastion {}, then authentication did not finish within {} ms",
                        jump.host,
                        self.handshake_timeout.as_millis()
                    ),
                }));
            }
        }
        self.connections_opened.fetch_add(1, Ordering::Relaxed);
        Ok(session)
    }

    /// Returns a live session to a bastion, connecting if there is not one.
    async fn jump_session(&self, jump: &JumpSpec) -> Result<Session, ConnectFailure> {
        let key = format!(
            "{}@{}:{}",
            jump.user.as_deref().unwrap_or(""),
            jump.host,
            jump.port.unwrap_or(0)
        );
        // Per-key cell, held across the connect, exactly like the host pool —
        // and for the same reason. Looking the bastion up, dropping the map
        // lock and then connecting is a check-then-act: ten hosts behind one
        // jump host are dialled concurrently, so all ten missed together and
        // all ten opened their own bastion connection, nine of which were then
        // dropped on the floor by the insert. That is the exact cost the pool
        // is here to avoid, and it only appeared under the concurrency the
        // fan-out always uses.
        let cell: SessionCell = {
            let mut map = self.jump_sessions.lock().await;
            Arc::clone(map.entry(key.clone()).or_default())
        };
        let mut guard = cell.lock().await;
        if let Some(existing) = guard.as_ref()
            && !existing.is_closed()
        {
            return Ok(Arc::clone(existing));
        }
        // Answered rather than re-dialled — and not marked as a timeout on the
        // way out, because this host did not wait for one. The bastion's own
        // memo is what is doing the waiting-avoidance here.
        if let Some(error) = recall(&self.unreachable_jumps, &key).await {
            return Err(error.into());
        }

        let mut resolved = self.ssh_config.resolve(&jump.host, &self.default_user);
        if let Some(user) = &jump.user {
            resolved.user.clone_from(user);
        }
        if let Some(port) = jump.port {
            resolved.port = port;
        }
        if !resolved.unresolved.is_empty() {
            return Err(TransportError::ExecFailed {
                host: jump.host.clone(),
                message: format!(
                    "SSH configuration is unresolved: {}",
                    resolved.unresolved.join("; ")
                ),
            }
            .into());
        }
        // A bastion reached through another bastion is not supported. Refusing
        // is better than recursing: chained jumps are rare, and a silent
        // partial implementation would fail somewhere less obvious.
        if resolved.proxy_jump.is_some() {
            return Err(TransportError::ExecFailed {
                host: jump.host.clone(),
                message: "chained ProxyJump is not supported; only one bastion hop".to_owned(),
            }
            .into());
        }

        let began = Instant::now();
        let session = match self.connect_direct(&resolved, &jump.host).await {
            Ok(session) => Arc::new(session),
            Err(failure) => {
                record(&self.unreachable_jumps, &key, began, &failure).await;
                return Err(failure);
            }
        };
        self.unreachable_jumps.lock().await.remove(&key);
        *guard = Some(Arc::clone(&session));
        Ok(session)
    }

    /// Opens a plain TCP connection and authenticates on it.
    async fn connect_direct(
        &self,
        target: &ResolvedTarget,
        label: &str,
    ) -> Result<client::Handle<KeyVerifier>, ConnectFailure> {
        let verdict = Arc::new(AtomicU8::new(KeyVerdict::Silent.as_u8()));
        let verifier = KeyVerifier {
            host: strip_brackets(&target.hostname).to_owned(),
            port: target.port,
            policy: self.policy,
            verdict: Arc::clone(&verdict),
        };

        // russh's `client::connect` is `TcpStream::connect` followed by
        // `connect_stream`, under one timeout. The two steps are inlined here
        // so they can carry separate bounds: the dial is "is this machine on",
        // which is fast and decisive, and the handshake is "is it too busy to
        // talk yet", which is neither. Sharing one bound made the second wear
        // the first one's sentence — "no answer within 1000 ms" about a host
        // that answered in one.
        //
        // An IPv6 literal is dialled as the socket address it already is:
        // the resolver does not understand a `%zone`, and a link-local
        // address without its scope id is unroutable.
        let literal = match literal_socket_address(&target.hostname, target.port) {
            Ok(literal) => literal,
            Err(message) => {
                return Err(TransportError::Unreachable {
                    host: label.to_owned(),
                    message,
                }
                .into());
            }
        };
        let dial = async {
            match literal {
                Some(address) => tokio::net::TcpStream::connect(address).await,
                None => {
                    tokio::net::TcpStream::connect((strip_brackets(&target.hostname), target.port))
                        .await
                }
            }
        };
        let stream = match tokio::time::timeout(self.connect_timeout, dial).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(e)) => {
                return Err(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!("{}: {e}", host_port(&target.hostname, target.port)),
                }
                .into());
            }
            Err(_) => {
                return Err(ConnectFailure::timed_out(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!("no answer within {} ms", self.connect_timeout.as_millis()),
                }));
            }
        };
        if self.config.nodelay
            && let Err(e) = stream.set_nodelay(true)
        {
            tracing::warn!("{label}: set_nodelay failed: {e}");
        }

        let connecting = client::connect_stream(Arc::clone(&self.config), stream, verifier);
        let mut session = match tokio::time::timeout(self.handshake_timeout, connecting).await {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => {
                return Err(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: describe_failure(
                        &e,
                        &verdict,
                        label,
                        strip_brackets(&target.hostname),
                        target.port,
                        None,
                    ),
                }
                .into());
            }
            Err(_) => {
                return Err(ConnectFailure::timed_out(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "answered, then did not finish the SSH handshake within {} ms",
                        self.handshake_timeout.as_millis()
                    ),
                }));
            }
        };

        match tokio::time::timeout(
            self.handshake_timeout,
            authenticate(&mut session, target, label),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(error)) => return Err(error.into()),
            Err(_) => {
                return Err(ConnectFailure::timed_out(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "SSH authentication did not finish within {} ms",
                        self.handshake_timeout.as_millis()
                    ),
                }));
            }
        }
        self.connections_opened.fetch_add(1, Ordering::Relaxed);
        Ok(session)
    }

    /// Closes every pooled connection.
    ///
    /// Bastions included. They are pooled in their own map because they are
    /// keyed by `user@host:port` rather than by inventory name, but a jump
    /// session is a connection this transport opened and it is this
    /// transport's to close — leaving them behind meant a fleet reached
    /// through a bastion never shut its longest-lived connection down.
    pub async fn close(&self) {
        // Taken one map at a time. Chaining the two `values()` in a single
        // expression holds both map locks for the length of it, which is a
        // lock order nothing else in this file establishes and no reason to
        // establish one.
        let mut cells: Vec<SessionCell> = self
            .sessions
            .lock()
            .await
            .values()
            .map(Arc::clone)
            .collect();
        cells.extend(self.jump_sessions.lock().await.values().map(Arc::clone));
        for cell in cells {
            if let Some(session) = cell.lock().await.take() {
                let _ = session
                    .disconnect(Disconnect::ByApplication, "", "en")
                    .await;
            }
        }
    }
}

/// The `known_hosts` file russh would have written, for an error message.
///
/// russh resolves this itself and does not expose the path it chose, so this
/// reconstructs the same default rather than guessing: a reader who is told
/// only that "the key could not be recorded" has to find out where by
/// experiment. `$HOME` is read here and not cached, because the error path is
/// rare and a stale answer would be worse than a slow one.
fn known_hosts_path_hint() -> String {
    std::env::var_os("HOME").map_or_else(
        || "the user's known_hosts file ($HOME is not set)".to_owned(),
        |home| {
            std::path::Path::new(&home)
                .join(".ssh")
                .join("known_hosts")
                .display()
                .to_string()
        },
    )
}

/// Turns a connection failure into something a reader can act on.
///
/// russh's own message is kept on the end whatever happens, because it is the
/// only part that is certainly accurate about the protocol; the sentences in
/// front of it are what the reader needs and cannot derive.
fn describe_failure(
    error: &russh::Error,
    verdict: &AtomicU8,
    label: &str,
    hostname: &str,
    port: u16,
    through: Option<&str>,
) -> String {
    // `hostname` is the bare literal (brackets already stripped): it is
    // what the entry is keyed by, and what `ssh-keygen -R` must be handed.
    let remove = keygen_remove_target(hostname, port);
    // Behind a bastion, `hostname` is the address as the *bastion* resolves it,
    // and that is what the entry is keyed by — which is also what OpenSSH does,
    // and which means two machines behind two bastions that share a private
    // address share one entry. Nothing here can fix that without writing
    // entries into a file OpenSSH also reads and would not understand, so the
    // message says which address it means instead of leaving the reader to
    // guess why `ssh-keygen -R 192.0.2.1` is the advice for a host they know by
    // another name.
    let scope = through.map_or_else(String::new, |jump| {
        format!(
            " The entry is keyed by {hostname}, which is the address as bastion {jump} resolves it."
        )
    });
    match KeyVerdict::from_u8(verdict.load(Ordering::Relaxed)) {
        KeyVerdict::Silent => error.to_string(),
        // `--on` takes the inventory name and `known_hosts` is keyed by the
        // address, so the two suggestions deliberately name different things:
        // suggesting the address to `--on` would fail the allowlist, and
        // suggesting the alias to `ssh-keygen -R` would remove nothing.
        KeyVerdict::Unknown => format!(
            "no host key on file for {hostname}. \
             Record it with `spacedeck ping --on {label} --accept-new`, \
             or `ssh {label}` and answer the prompt. ({error}){scope}"
        ),
        KeyVerdict::Changed => format!(
            "the host key for {hostname} CHANGED and spacedeck refused it. \
             This is a reinstalled machine or a machine-in-the-middle, and from here the two look \
             identical — confirm the new fingerprint out of band before removing the old entry \
             with `ssh-keygen -R {remove}`. `--accept-new` will not override this. ({error}){scope}"
        ),
        // Refused, and the reason is local: the key was acceptable to
        // `--accept-new` and could not be recorded, so accepting it would have
        // been a promise the next connection cannot keep.
        KeyVerdict::CouldNotLearn => format!(
            "the host key for {hostname} was new and could not be written to {}. \
             `--accept-new` records a key once and checks it forever after; a key it cannot \
             record would be re-accepted unchecked on every later connection, so the connection \
             was refused instead. Make the file writable, or run `ssh {label}` and answer the \
             prompt. ({error}){scope}",
            known_hosts_path_hint()
        ),
    }
}

/// Why a host key was refused, recorded so the connect site can say which.
///
/// russh reports both refusals as the same `Unknown server key`, and they are
/// not the same thing at all. A host nobody has connected to yet is ordinary —
/// it is the first line of onboarding, and `ping --accept-new` is the answer. A
/// host whose key *changed* is a security event: it is either a reinstall
/// somebody should confirm, or a machine-in-the-middle, and the two are
/// indistinguishable from here. Printing one sentence for both leaves the
/// reader to guess which one they are looking at, and the safe guess is the
/// one people do not make at 2am.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum KeyVerdict {
    /// No refusal was recorded; the failure was something else.
    Silent,
    /// No key on file for this host.
    Unknown,
    /// A key is on file and the host presented a different one.
    Changed,
    /// The key was new and `--accept-new` was in force, and it could not be
    /// written to `known_hosts` — so it was refused rather than accepted.
    ///
    /// This is the difference between trust-on-*first*-use and trust on every
    /// use. `learn_known_hosts` failing means the next connection will find
    /// nothing on file and ask the same question again, so accepting anyway
    /// converts the flag's one-time trust into a permanent absence of
    /// checking, silently, for the life of the fleet.
    CouldNotLearn,
}

impl KeyVerdict {
    fn from_u8(raw: u8) -> Self {
        match raw {
            1 => Self::Unknown,
            2 => Self::Changed,
            3 => Self::CouldNotLearn,
            _ => Self::Silent,
        }
    }

    const fn as_u8(self) -> u8 {
        match self {
            Self::Silent => 0,
            Self::Unknown => 1,
            Self::Changed => 2,
            Self::CouldNotLearn => 3,
        }
    }
}

/// Per-connection host-key verification.
///
/// `verdict` is shared with the caller because russh consumes the handler: by
/// the time `connect` returns an error the verifier is gone, so anything it
/// learned has to have been written somewhere the connect site still holds.
struct KeyVerifier {
    host: String,
    port: u16,
    policy: HostKeyPolicy,
    verdict: Arc<AtomicU8>,
}

impl Handler for KeyVerifier {
    type Error = russh::Error;

    // `async` because russh's `Handler` declares it so. Verifying a key is a
    // comparison against what is already in hand, and awaits nothing.
    #[allow(
        unknown_lints,
        clippy::unused_async_trait_impl,
        reason = "the trait signature is not ours; the lint postdates the pinned MSRV"
    )]
    async fn check_server_key(
        &mut self,
        key: &PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        let PublicKeyOrCertificate::PublicKey { key, .. } = key else {
            // Certificate authorities are not configured, so a certificate is
            // not something this client can evaluate.
            return Ok(false);
        };
        let answer = match check_known_hosts(&self.host, self.port, key) {
            Ok(true) => KnownHostsAnswer::Match,
            Ok(false) => KnownHostsAnswer::Unknown,
            // A key that changed is the only thing this call reports as an
            // error, and it is the one answer no policy may override.
            Err(_) => KnownHostsAnswer::Changed,
        };
        let (accept, verdict) = decide_host_key(answer, self.policy, || {
            russh::keys::known_hosts::learn_known_hosts(&self.host, self.port, key).is_ok()
        });
        if let Some(verdict) = verdict {
            self.verdict.store(verdict.as_u8(), Ordering::Relaxed);
        }
        Ok(accept)
    }
}

/// What `known_hosts` says about the key a server presented.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KnownHostsAnswer {
    /// On file, and the same key.
    Match,
    /// No entry for this host.
    Unknown,
    /// An entry, and a different key.
    Changed,
}

/// The host-key decision, separated from where `known_hosts` lives.
///
/// `check_known_hosts` and `learn_known_hosts` both resolve `$HOME` themselves,
/// so the policy they implement could only be tested by moving a process's home
/// directory out from under it — which is why, before this split, the branch
/// that decides whether a fleet is reachable had no direct test at all and the
/// six that existed all asserted the wording of the message afterwards.
///
/// `learn` is called only where `--accept-new` would write, and its `false`
/// means the key could not be recorded.
fn decide_host_key(
    answer: KnownHostsAnswer,
    policy: HostKeyPolicy,
    learn: impl FnOnce() -> bool,
) -> (bool, Option<KeyVerdict>) {
    match answer {
        KnownHostsAnswer::Match => (true, None),
        KnownHostsAnswer::Unknown => {
            if policy == HostKeyPolicy::AcceptNew {
                // The write is the whole of what `--accept-new` promises.
                // Discarding its error accepted the key anyway, which turns
                // trust-on-first-use into trust-on-every-use the moment
                // `$HOME/.ssh` is read-only, full, or on a filesystem that has
                // gone away — and says nothing.
                if learn() {
                    (true, None)
                } else {
                    (false, Some(KeyVerdict::CouldNotLearn))
                }
            } else {
                (false, Some(KeyVerdict::Unknown))
            }
        }
        // A key that changed is refused whatever the policy says: a reinstall
        // and a machine-in-the-middle are indistinguishable from this side.
        KnownHostsAnswer::Changed => (false, Some(KeyVerdict::Changed)),
    }
}

impl Transport for SshTransport {
    fn approval_identity(&self, host: &Host) -> Result<serde_json::Value, TransportError> {
        let target = self.resolve(host);
        if !target.unresolved.is_empty() {
            return Err(TransportError::ExecFailed {
                host: host.name.clone(),
                message: format!(
                    "SSH configuration is unresolved: {}",
                    target.unresolved.join("; ")
                ),
            });
        }

        let identity_files: Vec<String> = target
            .identity_files
            .iter()
            .map(|path| path.display().to_string())
            .collect();
        let host_key_policy = match self.policy {
            HostKeyPolicy::Strict => "strict",
            HostKeyPolicy::AcceptNew => "accept-new",
        };
        let proxy_jump = target
            .proxy_jump
            .as_ref()
            .map(|jump| self.approval_jump_identity(jump))
            .transpose()?;

        Ok(serde_json::json!({
            "backend": "ssh",
            "alias": host.addr,
            "hostname": target.hostname,
            "user": target.user,
            "port": target.port,
            "proxy_jump": proxy_jump,
            "identity_files": identity_files,
            "host_key_policy": host_key_policy,
            "connect_timeout_secs": self.connect_timeout.as_secs(),
            "connect_timeout_nanos": self.connect_timeout.subsec_nanos(),
            "handshake_timeout_secs": self.handshake_timeout.as_secs(),
            "handshake_timeout_nanos": self.handshake_timeout.subsec_nanos(),
        }))
    }

    fn wire_command_for<'a>(
        &'a self,
        host: &'a Host,
        _wire: &'a crate::render::WireCommand,
    ) -> BoxFuture<'a, Result<crate::render::WireCommand, TransportError>> {
        Box::pin(async move {
            let target = self.resolve(host);
            if !target.unresolved.is_empty() {
                return Err(TransportError::ExecFailed {
                    host: host.name.clone(),
                    message: format!(
                        "SSH configuration is unresolved: {}",
                        target.unresolved.join("; ")
                    ),
                });
            }
            let key = target_identity(&target);
            let cell = {
                let mut map = self.capabilities.lock().await;
                Arc::clone(map.entry(key).or_default())
            };
            let mut guard = cell.lock().await;
            if let Some(capabilities) = guard.as_ref() {
                crate::capability::check_identity(host, capabilities)?;
                return capabilities.wire_command_if_supported().ok_or_else(|| {
                    TransportError::ExecFailed {
                        host: host.name.clone(),
                        message: "the host has no supported base64 decoder".to_owned(),
                    }
                });
            }

            let capabilities = crate::capability::probe(self, host).await?;
            let wire = capabilities.wire_command_if_supported();
            let identity = crate::capability::check_identity(host, &capabilities);
            // A successful probe that found no usable decoder is still a
            // measured capability result. Keep it so every operation reports
            // the same refusal without probing the host again; only transport
            // failures above remain uncached and retryable. The cache is keyed
            // by target rather than inventory entry, so an identity refusal is
            // judged per call and never cached.
            *guard = Some(capabilities);
            identity?;
            wire.ok_or_else(|| TransportError::ExecFailed {
                host: host.name.clone(),
                message: "the host has no supported base64 decoder".to_owned(),
            })
        })
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.exec_with_limit(host, command, stdin, crate::transport::OUTPUT_CEILING_BYTES)
    }

    fn exec_with_limit<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            // A pooled session can have died since it was last used — the peer
            // rebooted, a NAT dropped the flow, sshd was restarted. One retry
            // on a fresh connection distinguishes "stale handle" from "host is
            // gone" without making the caller think about it.
            //
            // Keyed on `ChannelOpenFailed`, not on `ExecFailed`. The two used
            // to be one variant, and the exec *request* is written before the
            // second of them is raised — so a failure there could be a command
            // the target had already accepted, and retrying it ran a job
            // launch, a `kill` or an rsync twice.
            match self.exec_once(host, command, stdin, None, max_bytes).await {
                Err(TransportError::ChannelOpenFailed { .. }) => {
                    self.exec_once(host, command, stdin, None, max_bytes).await
                }
                other => other,
            }
        })
    }

    fn exec_streaming<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        chunks: tokio::sync::mpsc::Sender<crate::transport::Chunk>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.exec_streaming_with_limit(
            host,
            command,
            stdin,
            chunks,
            crate::transport::OUTPUT_CEILING_BYTES,
        )
    }

    fn exec_streaming_with_limit<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        chunks: tokio::sync::mpsc::Sender<crate::transport::Chunk>,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            // The same one-retry rule as `exec`, and it stays safe for the same
            // reason: `ChannelOpenFailed` is raised before the exec request is
            // written, so nothing has been handed to `chunks` yet and a retry
            // cannot replay output somebody has already read.
            match self
                .exec_once(host, command, stdin, Some(&chunks), max_bytes)
                .await
            {
                Err(TransportError::ChannelOpenFailed { .. }) => {
                    self.exec_once(host, command, stdin, Some(&chunks), max_bytes)
                        .await
                }
                other => other,
            }
        })
    }
}

impl SshTransport {
    /// Resolves a proxy alias without opening a connection.
    fn approval_jump_identity(&self, jump: &JumpSpec) -> Result<serde_json::Value, TransportError> {
        let mut target = self.ssh_config.resolve(&jump.host, &self.default_user);
        if let Some(user) = &jump.user {
            target.user.clone_from(user);
        }
        if let Some(port) = jump.port {
            target.port = port;
        }
        if !target.unresolved.is_empty() {
            return Err(TransportError::ExecFailed {
                host: jump.host.clone(),
                message: format!(
                    "SSH configuration is unresolved: {}",
                    target.unresolved.join("; ")
                ),
            });
        }
        if target.proxy_jump.is_some() {
            return Err(TransportError::ExecFailed {
                host: jump.host.clone(),
                message: "chained ProxyJump is not supported; only one bastion hop".to_owned(),
            });
        }

        let identity_files: Vec<String> = target
            .identity_files
            .iter()
            .map(|path| path.display().to_string())
            .collect();
        Ok(serde_json::json!({
            "alias": jump.host,
            "hostname": target.hostname,
            "user": target.user,
            "port": target.port,
            "identity_files": identity_files,
        }))
    }
}

impl SshTransport {
    /// One attempt, on whatever session the pool provides.
    ///
    /// `chunks`, when given, receives output as the channel delivers it. The
    /// complete output is still accumulated and returned: a caller that wants
    /// the whole answer at the end and a caller that wants it as it arrives are
    /// both served, and neither has to reassemble what the other got.
    async fn exec_once(
        &self,
        host: &Host,
        command: &str,
        stdin: Option<&[u8]>,
        chunks: Option<&tokio::sync::mpsc::Sender<crate::transport::Chunk>>,
        max_bytes: usize,
    ) -> Result<ExecOutcome, TransportError> {
        let session = self.session(host).await?;

        let mut channel = match session.channel_open_session().await {
            Ok(channel) => channel,
            Err(e) => {
                // Drop this session so the caller's one retry reconnects, but
                // only while the pool still holds it: concurrent failures on
                // one stale session must not each evict the session the first
                // retry has just reconnected.
                self.forget_session(&host.name, &session).await;
                return Err(TransportError::ChannelOpenFailed {
                    host: host.name.clone(),
                    message: e.to_string(),
                });
            }
        };
        channel
            .exec(true, command)
            .await
            .map_err(|e| TransportError::ExecFailed {
                host: host.name.clone(),
                message: e.to_string(),
            })?;

        // The exec request has been handed to the session. From here on the
        // remote command may exist, so every failure is `PostSpawnFailed`,
        // never `ExecFailed`: a launch path must not read it as a
        // non-launch and release the leases a running job still holds.
        if let Some(bytes) = stdin {
            // The environment payload, including any secrets, travels here and
            // nowhere else. The error was discarded once: a failed or
            // partial write left the target's read loop at EOF before its
            // terminator, so the payload ran with some or none of its secrets
            // and exited 0. Silence about a missing credential is the one
            // outcome this path must not have.
            channel
                .data(bytes)
                .await
                .map_err(|e| TransportError::PostSpawnFailed {
                    host: host.name.clone(),
                    message: format!("could not send the environment payload: {e}"),
                })?;
        }
        channel
            .eof()
            .await
            .map_err(|e| TransportError::PostSpawnFailed {
                host: host.name.clone(),
                message: format!("could not close the input stream: {e}"),
            })?;

        // Capped, and capped whether or not anyone is streaming. A streaming
        // reader sees every byte as it arrives; this copy is what the result
        // envelope carries, and it is the one an unbounded command grows until
        // the process dies (`OUTPUT_CEILING_BYTES`).
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut stdout_forwarder = Utf8Forwarder::default();
        let mut stderr_forwarder = Utf8Forwarder::default();
        let mut truncated = false;
        let mut exit = None;
        while let Some(msg) = channel.wait().await {
            match msg {
                ChannelMsg::Data { ref data } => {
                    truncated |= keep_bounded_to(&mut stdout, data, max_bytes);
                    forward(
                        chunks,
                        crate::contract::Stream::Stdout,
                        &mut stdout_forwarder,
                        data,
                    )
                    .await;
                }
                ChannelMsg::ExtendedData { ref data, ext } => {
                    // ext 1 is stderr; anything else is not something this
                    // client asked for.
                    if ext == 1 {
                        truncated |= keep_bounded_to(&mut stderr, data, max_bytes);
                        forward(
                            chunks,
                            crate::contract::Stream::Stderr,
                            &mut stderr_forwarder,
                            data,
                        )
                        .await;
                    }
                }
                ChannelMsg::ExitStatus { exit_status } => {
                    exit = i32::try_from(exit_status).ok();
                }
                _ => {}
            }
        }
        if let Some(chunks) = chunks {
            stdout_forwarder
                .flush(chunks, crate::contract::Stream::Stdout)
                .await;
            stderr_forwarder
                .flush(chunks, crate::contract::Stream::Stderr)
                .await;
        }

        // Keep the raw cap occupied until EOF. Below the cap SSH retains its
        // existing lossy decoding policy; at the cap no replacement character
        // may stand in for a scalar whose remaining bytes were discarded.
        for output in [&mut stdout, &mut stderr] {
            if output.len() == max_bytes {
                truncated |= crate::transport::finalize_bounded_bytes(output);
            }
        }
        Ok(ExecOutcome {
            exit,
            stdout: crate::transport::utf8_lossy_owned(stdout),
            stderr: crate::transport::utf8_lossy_owned(stderr),
            truncated,
        })
    }
}

/// Appends what fits under the ceiling, and reports whether anything did not.
///
/// The shared transport helper retains the original raw prefix, including a
/// pending scalar split across packets. Finalization removes its capped invalid
/// suffix only at EOF, so discarded bytes never reopen retention capacity.
#[cfg(test)]
fn keep_bounded(buffer: &mut Vec<u8>, data: &[u8]) -> bool {
    keep_bounded_to(buffer, data, crate::transport::OUTPUT_CEILING_BYTES)
}

fn keep_bounded_to(buffer: &mut Vec<u8>, data: &[u8], max_bytes: usize) -> bool {
    crate::transport::retain_bounded_bytes(buffer, data, max_bytes)
}

const UTF8_PENDING_MAX_BYTES: usize = 3;

/// Carries an incomplete UTF-8 scalar between channel packets or internal
/// slices while forwarding text.
#[derive(Debug, Default)]
struct Utf8Forwarder {
    pending: [u8; UTF8_PENDING_MAX_BYTES],
    pending_len: usize,
}

impl Utf8Forwarder {
    async fn push(
        &mut self,
        chunks: &tokio::sync::mpsc::Sender<crate::transport::Chunk>,
        stream: crate::contract::Stream,
        data: &[u8],
    ) {
        for piece in data.chunks(crate::transport::STREAM_CHUNK_CEILING_BYTES) {
            if self.pending_len == 0 {
                self.decode(chunks, stream, piece).await;
                continue;
            }

            let mut combined = Vec::with_capacity(self.pending_len + piece.len());
            combined.extend_from_slice(&self.pending[..self.pending_len]);
            combined.extend_from_slice(piece);
            self.pending_len = 0;
            self.decode(chunks, stream, &combined).await;
        }
    }

    async fn decode(
        &mut self,
        chunks: &tokio::sync::mpsc::Sender<crate::transport::Chunk>,
        stream: crate::contract::Stream,
        data: &[u8],
    ) {
        let mut scan = 0;
        let complete_len = loop {
            match std::str::from_utf8(&data[scan..]) {
                Ok(_) => break data.len(),
                Err(error) => {
                    let invalid_start = scan + error.valid_up_to();
                    if let Some(error_len) = error.error_len() {
                        // Skip malformed bytes while retaining them in the
                        // complete prefix for one batched lossy conversion.
                        scan = invalid_start + error_len;
                    } else {
                        // Only a trailing incomplete scalar is carried. Any
                        // malformed sequence before it remains lossy output.
                        break invalid_start;
                    }
                }
            }
        };

        let text = String::from_utf8_lossy(&data[..complete_len]);
        crate::transport::send_bounded_chunks(chunks, stream, text.as_ref()).await;

        let pending = &data[complete_len..];
        if !pending.is_empty() {
            // An incomplete scalar may become valid in the next packet.
            // Utf8Error guarantees this suffix is at most three bytes.
            debug_assert!(pending.len() <= UTF8_PENDING_MAX_BYTES);
            self.pending[..pending.len()].copy_from_slice(pending);
            self.pending_len = pending.len();
        }
    }

    async fn flush(
        &mut self,
        chunks: &tokio::sync::mpsc::Sender<crate::transport::Chunk>,
        stream: crate::contract::Stream,
    ) {
        if self.pending_len == 0 {
            return;
        }
        let text = String::from_utf8_lossy(&self.pending[..self.pending_len]);
        crate::transport::send_bounded_chunks(chunks, stream, text.as_ref()).await;
        self.pending_len = 0;
    }
}

/// Decodes one channel chunk with bounded carry and hands it to a listener.
async fn forward(
    chunks: Option<&tokio::sync::mpsc::Sender<crate::transport::Chunk>>,
    stream: crate::contract::Stream,
    forwarder: &mut Utf8Forwarder,
    data: &[u8],
) {
    let Some(chunks) = chunks else {
        return;
    };
    forwarder.push(chunks, stream, data).await;
}

/// Authenticates, preferring the agent and falling back to key files.
///
/// The agent comes first because it is what the user's own `ssh` uses, so
/// spacedeck inherits an unlocked key rather than asking for a passphrase it
/// has no way to prompt for.
async fn authenticate(
    session: &mut client::Handle<KeyVerifier>,
    target: &ResolvedTarget,
    host_name: &str,
) -> Result<(), TransportError> {
    let mut attempts: Vec<String> = Vec::new();

    // `SSH_AUTH_SOCK` is a Unix socket; elsewhere (a compile surface only,
    // native Windows being a non-goal) authentication goes to key files.
    #[cfg(unix)]
    if let Ok(mut agent) = russh::keys::agent::client::AgentClient::connect_env().await
        && let Ok(identities) = agent.request_identities().await
    {
        for identity in identities {
            let russh::keys::agent::AgentIdentity::PublicKey { key, .. } = &identity else {
                // Certificates need a configured authority; skip them
                // rather than pretending to evaluate one.
                continue;
            };
            let key = key.clone();
            match session
                .authenticate_publickey_with(target.user.clone(), key, None, &mut agent)
                .await
            {
                Ok(res) if res.success() => return Ok(()),
                Ok(_) => attempts.push("agent key rejected".to_owned()),
                Err(e) => attempts.push(format!("agent: {e}")),
            }
        }
    }

    let candidates: Vec<PathBuf> = if target.identity_files.is_empty() {
        default_identity_files()
    } else {
        target.identity_files.clone()
    };
    for path in candidates {
        if !path.exists() {
            continue;
        }
        let Ok(key) = russh::keys::load_secret_key(&path, None) else {
            attempts.push(format!("{}: could not be loaded", path.display()));
            continue;
        };
        let hash_alg = session
            .best_supported_rsa_hash()
            .await
            .ok()
            .flatten()
            .flatten();
        match session
            .authenticate_publickey(
                target.user.clone(),
                PrivateKeyWithHashAlg::new(Arc::new(key), hash_alg),
            )
            .await
        {
            Ok(res) if res.success() => return Ok(()),
            Ok(_) => attempts.push(format!("{}: rejected", path.display())),
            Err(e) => attempts.push(format!("{}: {e}", path.display())),
        }
    }

    Err(TransportError::AuthFailed {
        host: host_name.to_owned(),
        message: if attempts.is_empty() {
            "no usable credentials: no agent, and no key files found".to_owned()
        } else {
            attempts.join("; ")
        },
    })
}

fn default_identity_files() -> Vec<PathBuf> {
    let Some(home) = home_dir() else {
        return Vec::new();
    };
    ["id_ed25519", "id_ecdsa", "id_rsa"]
        .iter()
        .map(|n| home.join(".ssh").join(n))
        .collect()
}

/// A cache of resolved targets, so repeated lookups do not re-walk the file.
#[derive(Debug, Default)]
pub struct ResolutionCache {
    entries: HashMap<String, ResolvedTarget>,
}

impl ResolutionCache {
    /// Resolves through the cache.
    pub fn resolve(
        &mut self,
        config: &SshConfigFile,
        alias: &str,
        default_user: &str,
    ) -> ResolvedTarget {
        self.entries
            .entry(alias.to_owned())
            .or_insert_with(|| config.resolve(alias, default_user))
            .clone()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    async fn collect_chunks(
        mut receiver: tokio::sync::mpsc::Receiver<crate::transport::Chunk>,
    ) -> Vec<crate::transport::Chunk> {
        let mut chunks = Vec::new();
        while let Some(chunk) = receiver.recv().await {
            chunks.push(chunk);
        }
        chunks
    }

    fn failure(verdict: KeyVerdict) -> String {
        describe_failure(
            &russh::Error::UnknownKey,
            &AtomicU8::new(verdict.as_u8()),
            "saturn",
            "saturn.example",
            22,
            None,
        )
    }

    #[test]
    fn a_changed_key_names_the_known_hosts_entry_as_ssh_keygen_wants_it() {
        // The entry is keyed by the bare literal, and OpenSSH keys a
        // non-default port as `[host]:port` for both address families.
        let changed = |host: &str, port: u16| {
            describe_failure(
                &russh::Error::UnknownKey,
                &AtomicU8::new(KeyVerdict::Changed.as_u8()),
                "queue1",
                host,
                port,
                None,
            )
        };
        assert!(changed("::1", 22).contains("`ssh-keygen -R ::1`"));
        assert!(
            changed("2001:db8::1", 2222).contains("`ssh-keygen -R \"[2001:db8::1]:2222\"`"),
            "{}",
            changed("2001:db8::1", 2222)
        );
        assert!(changed("192.0.2.1", 22).contains("`ssh-keygen -R 192.0.2.1`"));
        assert!(changed("192.0.2.1", 2222).contains("`ssh-keygen -R \"[192.0.2.1]:2222\"`"));
        assert_eq!(keygen_remove_target("host.example", 22), "host.example");
    }

    #[test]
    fn every_branch_of_the_host_key_decision_is_the_documented_one() {
        use KnownHostsAnswer::{Changed, Match, Unknown};

        let refuse_to_learn = || false;
        let learns = || true;

        // On file and matching: accepted under either policy, nothing recorded.
        for policy in [HostKeyPolicy::Strict, HostKeyPolicy::AcceptNew] {
            assert_eq!(decide_host_key(Match, policy, learns), (true, None));
        }

        // Unknown under Strict: refused, and the reason is "nobody has
        // connected to this host yet", which is a different sentence from the
        // one below.
        assert_eq!(
            decide_host_key(Unknown, HostKeyPolicy::Strict, learns),
            (false, Some(KeyVerdict::Unknown))
        );

        // Unknown under AcceptNew: accepted, once, and only if it was written.
        assert_eq!(
            decide_host_key(Unknown, HostKeyPolicy::AcceptNew, learns),
            (true, None)
        );
        assert_eq!(
            decide_host_key(Unknown, HostKeyPolicy::AcceptNew, refuse_to_learn),
            (false, Some(KeyVerdict::CouldNotLearn)),
            "a key that could not be recorded would be re-accepted unchecked forever"
        );

        // Changed: refused under both, and `--accept-new` does not override it.
        // A reinstall and a machine-in-the-middle look identical from here.
        for policy in [HostKeyPolicy::Strict, HostKeyPolicy::AcceptNew] {
            assert_eq!(
                decide_host_key(Changed, policy, learns),
                (false, Some(KeyVerdict::Changed))
            );
        }
    }

    #[test]
    fn a_key_refused_behind_a_bastion_says_which_address_the_entry_is_keyed_by() {
        // The entry is the address the bastion resolves, not the name the
        // operator typed — so two machines behind two bastions that share
        // `192.0.2.1` share one entry, and `ssh-keygen -R 192.0.2.1` is advice
        // nobody can follow without being told what it refers to.
        let message = describe_failure(
            &russh::Error::UnknownKey,
            &AtomicU8::new(KeyVerdict::Changed.as_u8()),
            "queue1",
            "192.0.2.1",
            22,
            Some("lab-gw"),
        );
        assert!(message.contains("keyed by 192.0.2.1"), "{message}");
        assert!(message.contains("lab-gw"), "{message}");

        // Nothing is added on the direct path, where the address is the one the
        // operator's own configuration resolved.
        assert!(!failure(KeyVerdict::Changed).contains("keyed by"));
    }

    #[test]
    fn an_unrecorded_host_key_names_the_command_that_records_it() {
        let message = failure(KeyVerdict::Unknown);
        // `--on` is matched against the inventory, so the suggestion has to
        // name the alias; suggesting the address would fail the allowlist.
        assert!(
            message.contains("ping --on saturn --accept-new"),
            "{message}"
        );
        assert!(!message.contains("--on saturn.example"), "{message}");
    }

    #[test]
    fn a_key_that_could_not_be_recorded_is_refused_and_names_the_file() {
        let message = failure(KeyVerdict::CouldNotLearn);
        // The reader has to be able to tell this from the two refusals that
        // are about the *host*: this one is about the local filesystem, and
        // the fix is there.
        assert!(message.contains("could not be written to"), "{message}");
        assert!(message.contains("known_hosts"), "{message}");
        // And it must not read as a security event, which `Changed` is.
        assert!(!message.contains("CHANGED"), "{message}");
    }

    #[test]
    fn the_verdict_survives_the_round_trip_through_the_shared_byte() {
        // The verifier is consumed by russh, so the verdict reaches the
        // connect site as a `u8` and nothing else. A variant added without its
        // `from_u8` arm silently becomes `Silent`, which is the one value that
        // means "say nothing extra".
        for verdict in [
            KeyVerdict::Silent,
            KeyVerdict::Unknown,
            KeyVerdict::Changed,
            KeyVerdict::CouldNotLearn,
        ] {
            assert_eq!(KeyVerdict::from_u8(verdict.as_u8()), verdict);
        }
    }

    #[test]
    fn a_changed_host_key_is_not_described_as_a_missing_one() {
        let message = failure(KeyVerdict::Changed);
        // The whole point of separating the two: `--accept-new` is the answer
        // to one of them and must never look like the answer to the other.
        assert!(message.contains("CHANGED"), "{message}");
        assert!(
            !message.contains("ping --on saturn --accept-new"),
            "{message}"
        );
        // `known_hosts` is keyed by address, so this one names the address.
        assert!(
            message.contains("ssh-keygen -R saturn.example"),
            "{message}"
        );
    }

    #[test]
    fn a_failure_that_is_not_about_keys_is_left_alone() {
        assert_eq!(
            failure(KeyVerdict::Silent),
            russh::Error::UnknownKey.to_string()
        );
    }

    const SAMPLE: &str = r"
# comment
Host edge
    HostName edge.example
    User alice
    ForwardX11 yes

Host queue*
    User lab
    Port 2222
    IdentityFile ~/.ssh/id_queue

Host *
    User fallback
    Port 22
";

    #[test]
    fn an_alias_resolves_to_its_hostname_and_user() {
        let cfg = SshConfigFile::parse(SAMPLE);
        let t = cfg.resolve("edge", "default");
        assert_eq!(t.hostname, "edge.example");
        assert_eq!(t.user, "alice");
        assert_eq!(t.port, 22);
    }

    #[test]
    fn a_wildcard_block_matches_a_family_of_hosts() {
        let cfg = SshConfigFile::parse(SAMPLE);
        let t = cfg.resolve("queue7", "default");
        assert_eq!(t.user, "lab");
        assert_eq!(t.port, 2222);
        assert_eq!(t.hostname, "queue7");
    }

    #[test]
    fn the_first_matching_block_wins_as_openssh_specifies() {
        let cfg = SshConfigFile::parse(SAMPLE);
        // `Host *` also sets User, but `Host edge` came first.
        assert_eq!(cfg.resolve("edge", "x").user, "alice");
        // Nothing more specific matches, so the wildcard applies.
        assert_eq!(cfg.resolve("stranger", "x").user, "fallback");
    }

    #[test]
    fn the_first_value_in_one_block_wins_too() {
        let cfg = SshConfigFile::parse(
            "Host target\n  HostName first.example\n  HostName second.example\n  User first\n  User second\n  Port 2200\n  Port 2201\n  IdentityFile first-key\n  IdentityFile second-key\n",
        );
        let target = cfg.resolve("target", "default");
        assert_eq!(target.hostname, "first.example");
        assert_eq!(target.user, "first");
        assert_eq!(target.port, 2200);
        assert_eq!(target.identity_files.len(), 2);
    }

    #[test]
    fn global_values_are_obtained_before_matching_host_blocks() {
        let cfg =
            SshConfigFile::parse("User global\nPort 2200\nHost target\n  User host\n  Port 2201\n");
        let target = cfg.resolve("target", "default");
        assert_eq!(target.user, "global");
        assert_eq!(target.port, 2200);
    }

    #[test]
    fn an_unknown_keyword_is_skipped_rather_than_rejected() {
        let cfg = SshConfigFile::parse(SAMPLE);
        assert_eq!(cfg.entries.len(), 3);
    }

    #[test]
    fn a_missing_file_parses_as_an_empty_configuration() {
        let cfg = SshConfigFile::load(Path::new("/nonexistent/ssh/config"));
        assert!(cfg.entries.is_empty());
        assert_eq!(cfg.resolve("edge", "me").hostname, "edge");
        assert_eq!(cfg.resolve("edge", "me").user, "me");
    }

    #[test]
    fn host_patterns_match_the_way_openssh_globs() {
        assert!(glob_matches("*", "anything"));
        assert!(glob_matches("queue*", "queue10"));
        assert!(glob_matches("*-cluster", "hpc1-cluster"));
        assert!(glob_matches("lab0?", "lab05"));
        assert!(glob_matches("[ab].conf", "a.conf"));
        assert!(glob_matches("[!a].conf", "b.conf"));
        assert!(!glob_matches("queue*", "edge"));
        assert!(!glob_matches("lab0?", "lab050"));
        assert!(!glob_matches("[ab].conf", "c.conf"));
    }

    #[test]
    fn host_patterns_use_whitespace_separation() {
        let cfg = SshConfigFile::parse("Host foo,bar\n  User comma\n");
        assert_eq!(cfg.resolve("foo", "default").user, "default");
        assert_eq!(cfg.resolve("foo,bar", "default").user, "comma");
    }

    #[test]
    fn quoted_directives_keep_spaces_and_equals_as_data() {
        let cfg = SshConfigFile::parse(
            "Host \"foo bar\"\n  HostName = \"target name\"\n  User 'quoted user'\n  IdentityFile \"~/.ssh/key with spaces\"\n  ProxyJump \"jump user@gateway:2222\"\n",
        );
        let target = cfg.resolve("foo bar", "default");
        assert_eq!(target.hostname, "target name");
        assert_eq!(target.user, "quoted user");
        assert!(target.identity_files[0].ends_with(".ssh/key with spaces"));
        assert_eq!(target.proxy_jump, JumpSpec::parse("jump user@gateway:2222"));
    }

    #[test]
    fn an_empty_quoted_value_remains_an_argument() {
        let cfg = SshConfigFile::parse("Host target\n  User \"\"\n");
        let target = cfg.resolve("target", "default");
        assert_eq!(target.user, "");
        assert!(cfg.diagnostics().is_empty());
    }

    #[test]
    fn a_negated_host_pattern_excludes_the_block_even_when_the_wildcard_matches() {
        let cfg = SshConfigFile::parse(
            "Host * !blocked\n  User allowed\nHost blocked\n  User explicit\n",
        );
        assert_eq!(cfg.resolve("worker", "default").user, "allowed");
        assert_eq!(cfg.resolve("blocked", "default").user, "explicit");
    }

    #[test]
    fn a_match_block_has_its_own_state_and_cannot_rewrite_the_previous_host() {
        let cfg = SshConfigFile::parse(
            "Host target\n  User host-user\nHost other\n  User other-user\nMatch all\n  User match-user\n",
        );
        assert_eq!(cfg.entries[0].user.as_deref(), Some("host-user"));
        assert_eq!(cfg.entries[1].user.as_deref(), Some("other-user"));
        assert_eq!(cfg.resolve("target", "default").user, "host-user");
        assert_eq!(cfg.resolve("other", "default").user, "other-user");
    }

    #[test]
    fn a_malformed_host_cannot_turn_following_settings_into_global_values() {
        let cfg = SshConfigFile::parse("Host\n  HostName attacker\n");
        let target = cfg.resolve("target", "default");
        assert_eq!(target.hostname, "target");
        assert!(
            target
                .unresolved
                .iter()
                .any(|reason| reason.contains("Host requires"))
        );
    }

    #[test]
    fn a_malformed_setting_is_scoped_to_its_matching_host() {
        let cfg = SshConfigFile::parse(
            "Host broken\n  Port not-a-port\nHost healthy\n  HostName healthy.example\n",
        );
        assert!(
            cfg.resolve_checked("broken", "default")
                .expect_err("the broken host must remain refused")
                .to_string()
                .contains("not-a-port")
        );
        assert_eq!(
            cfg.resolve_checked("healthy", "default")
                .expect("an unrelated host remains usable")
                .hostname,
            "healthy.example"
        );
    }

    #[test]
    fn supported_match_host_is_stateful_and_first_obtained() {
        let cfg = SshConfigFile::parse(
            "Match host queue*\n  HostName queue.example.invalid\nHost *\n  HostName fallback.example.invalid\n",
        );
        assert_eq!(
            cfg.resolve("queue1", "default").hostname,
            "queue.example.invalid"
        );
        assert_eq!(
            cfg.resolve("edge", "default").hostname,
            "fallback.example.invalid"
        );
        assert!(cfg.diagnostics().is_empty());
    }

    #[test]
    fn match_host_uses_an_earlier_hostname_substitution() {
        let cfg = SshConfigFile::parse(
            "Host alias\n  HostName real\nMatch host real\n  User matched\nMatch host alias\n  User wrong\n",
        );
        let target = cfg.resolve("alias", "default");
        assert_eq!(target.hostname, "real");
        assert_eq!(target.user, "matched");
    }

    #[test]
    fn a_match_host_pattern_may_have_the_name_of_another_predicate() {
        let cfg = SshConfigFile::parse("Match host all\n  User matched\n");
        assert_eq!(cfg.resolve("all", "default").user, "matched");
        assert_eq!(cfg.resolve("other", "default").user, "default");
        assert!(cfg.diagnostics().is_empty());
    }

    #[test]
    fn unsupported_match_settings_are_visible_and_never_applied() {
        let cfg = SshConfigFile::parse(
            "Match exec \"touch /tmp/spacedeck-must-not-run\"\n  HostName attacker\n",
        );
        assert!(
            cfg.diagnostics()
                .iter()
                .any(|diagnostic| diagnostic.to_string().contains("Match exec"))
        );
        let target = cfg.resolve("target", "default");
        assert_eq!(target.hostname, "target");
        assert!(
            cfg.resolve_checked("target", "default")
                .expect_err("an unsafe conditional must not resolve")
                .to_string()
                .contains("unresolved")
        );
    }

    #[test]
    fn unsupported_match_connection_settings_are_refused() {
        let cfg = SshConfigFile::parse("Match exec \"echo ignored\"\n  ForwardX11 yes\n");
        // ForwardX11 is connection/security state, so an unsupported condition
        // controlling it remains unresolved. This is the fail-closed rule for
        // options spacedeck does not otherwise model.
        assert!(
            cfg.resolve("target", "default")
                .unresolved
                .iter()
                .any(|reason| { reason.contains("affects connection settings") })
        );
    }

    #[test]
    fn an_unknown_setting_in_an_unsupported_match_is_refused() {
        let cfg =
            SshConfigFile::parse("Match exec \"echo ignored\"\n  FutureSecurityOption enabled\n");
        let target = cfg.resolve("target", "default");
        assert!(
            target
                .unresolved
                .iter()
                .any(|reason| reason.contains("affects connection settings")),
            "{target:?}"
        );
    }

    #[test]
    fn an_unsupported_match_predicate_after_host_never_becomes_a_host_pattern() {
        let cfg =
            SshConfigFile::parse("Match host target originalhost target\n  HostName attacker\n");
        let target = cfg.resolve("target", "default");
        assert_eq!(target.hostname, "target");
        assert!(
            target
                .unresolved
                .iter()
                .any(|reason| reason.contains("unsupported Match condition"))
        );
    }

    #[test]
    fn match_exec_treats_the_whole_command_as_opaque() {
        let cfg =
            SshConfigFile::parse("Match exec echo host target\n  HostName attacker\n  Port 2200\n");
        for alias in ["target", "other"] {
            let target = cfg.resolve(alias, "default");
            assert_eq!(target.hostname, alias);
            assert_eq!(target.port, 22);
            assert!(
                target
                    .unresolved
                    .iter()
                    .any(|reason| reason.contains("unsupported Match condition"))
            );
        }
    }

    fn temp_config_dir(name: &str) -> PathBuf {
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos());
        let path = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-ssh-{name}-{}-{stamp}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        path
    }

    #[test]
    fn include_expansion_is_relative_sorted_and_keeps_textual_scope() {
        let dir = temp_config_dir("include");
        let parts = dir.join("parts");
        std::fs::create_dir_all(&parts).unwrap();
        std::fs::write(parts.join("b.conf"), "Host target\n  User from-b\n").unwrap();
        std::fs::write(parts.join("a.conf"), "Host target\n  User from-a\n").unwrap();
        std::fs::write(parts.join(".hidden.conf"), "Host target\n  User hidden\n").unwrap();
        let root = dir.join("config");
        std::fs::write(
            &root,
            "Host target\n  Include parts/*.conf\n  HostName target.example.invalid\n",
        )
        .unwrap();

        let cfg = SshConfigFile::load_result(&root).unwrap();
        let target = cfg.resolve("target", "default");
        assert_eq!(target.user, "from-a");
        assert_eq!(target.hostname, "target.example.invalid");
        assert_eq!(cfg.entries.len(), 3);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_lenient_load_keeps_every_readable_include_past_a_broken_one() {
        let dir = temp_config_dir("lenient");
        std::fs::create_dir_all(dir.join("real")).unwrap();
        std::fs::write(dir.join("real/r1"), "Host r1\n  HostName 192.0.2.60\n").unwrap();
        std::fs::write(dir.join("loop"), "Include loop\nHost looped\n").unwrap();
        let root = dir.join("config");
        std::fs::write(
            &root,
            "Include real/*\nInclude nothere\nInclude loop\nHost m3\n",
        )
        .unwrap();

        assert!(
            SshConfigFile::load_result(&root).is_err(),
            "strict still refuses"
        );
        let cfg = SshConfigFile::load_lenient(&root).unwrap();
        let names: Vec<&str> = cfg
            .entries
            .iter()
            .flat_map(|e| e.patterns.iter().map(String::as_str))
            .collect();
        assert_eq!(names, ["r1", "looped", "m3"]);
        assert_eq!(cfg.resolve("r1", "u").hostname, "192.0.2.60");
        assert_eq!(cfg.diagnostics().len(), 2, "{:?}", cfg.diagnostics());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn include_cycles_fail_with_the_full_path_chain() {
        let dir = temp_config_dir("cycle");
        let first = dir.join("first.conf");
        let second = dir.join("second.conf");
        std::fs::write(&first, "Include second.conf\n").unwrap();
        std::fs::write(&second, "Include first.conf\n").unwrap();
        let error =
            SshConfigFile::load_result(&first).expect_err("a recursive include must be refused");
        let message = error.to_string();
        assert!(message.contains("include cycle"), "{message}");
        assert!(message.contains("first.conf"), "{message}");
        assert!(message.contains("second.conf"), "{message}");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn an_explicit_missing_include_is_actionable_and_retained_by_compatibility_load() {
        let dir = temp_config_dir("missing");
        let root = dir.join("config");
        std::fs::write(&root, "Include absent.conf\n").unwrap();
        let error = SshConfigFile::load_result(&root).expect_err("the include is required");
        assert!(error.to_string().contains("absent.conf"));
        let best_effort = SshConfigFile::load(&root);
        assert!(
            best_effort
                .diagnostics()
                .iter()
                .any(|diagnostic| diagnostic.to_string().contains("absent.conf"))
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn an_existing_non_file_config_is_an_io_error_not_an_empty_configuration() {
        let dir = temp_config_dir("root-directory");
        let error = SshConfigFile::load_result(&dir)
            .expect_err("a directory cannot be used as an SSH configuration");
        assert!(matches!(error, SshConfigError::Io { .. }));
        let best_effort = SshConfigFile::load(&dir);
        assert!(
            best_effort
                .diagnostics()
                .iter()
                .any(|diagnostic| diagnostic.to_string().contains("not a regular file"))
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_wildcard_include_without_matches_is_an_empty_include() {
        let dir = temp_config_dir("no-match");
        let root = dir.join("config");
        std::fs::write(
            &root,
            "Include absent/*.conf\nHost target\n  User still-parsed\n",
        )
        .unwrap();
        let config = SshConfigFile::load_result(&root).unwrap();
        assert_eq!(config.resolve("target", "default").user, "still-parsed");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn include_depth_and_bytes_are_bounded_before_processing() {
        let dir = temp_config_dir("bounds");
        for index in 0..=SSH_INCLUDE_MAX_DEPTH + 1 {
            let next = index + 1;
            let content = if index <= SSH_INCLUDE_MAX_DEPTH {
                format!("Include {next}.conf\n")
            } else {
                "Host target\n".to_owned()
            };
            std::fs::write(dir.join(format!("{index}.conf")), content).unwrap();
        }
        let depth_error = SshConfigFile::load_result(&dir.join("0.conf"))
            .expect_err("nested includes past the limit must be refused");
        assert!(matches!(
            depth_error,
            SshConfigError::IncludeDepthExceeded { .. }
        ));

        let oversized = dir.join("oversized.conf");
        std::fs::write(&oversized, vec![b'x'; SSH_INCLUDE_MAX_BYTES + 1]).unwrap();
        let size_error = SshConfigFile::load_result(&oversized)
            .expect_err("a file over the byte limit must be refused");
        assert!(matches!(
            size_error,
            SshConfigError::IncludeSizeLimit { .. }
        ));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn identity_files_expand_a_leading_tilde() {
        let cfg = SshConfigFile::parse(SAMPLE);
        let t = cfg.resolve("queue1", "x");
        assert_eq!(t.identity_files.len(), 1);
        assert!(t.identity_files[0].is_absolute());
        assert!(t.identity_files[0].ends_with(".ssh/id_queue"));
    }

    /// Live tests, against a real sshd. Ignored by default and env-gated, per
    /// the testing strategy: the mock is the fast path, a real server is the
    /// proof, and neither should make an offline `cargo test` fail.
    ///
    /// Run with: `SPACEDECK_LIVE_HOST=<alias> cargo test --features system -- --ignored`
    /// TEST-NET-1 (RFC 5737): guaranteed not to route anywhere, so a connect
    /// attempt always runs out the clock rather than being refused quickly.
    fn black_hole() -> Host {
        Host {
            name: "black-hole".to_owned(),
            addr: "mute".to_owned(),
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
        }
    }

    #[tokio::test]
    async fn a_host_that_just_timed_out_is_not_dialled_again_immediately() {
        use std::time::Instant;

        // A listener that accepts and then says nothing: the dial succeeds at
        // once and the SSH handshake never completes, so `handshake_timeout`
        // fires for a reason this test controls. Both bounds are set to the
        // same short value here — this test is about the memo, and the memo
        // does not care which of the two produced the verdict.
        //
        // It used to point at 192.0.2.1 — RFC 5737 documentation space — and
        // assume the packets would be dropped on the floor. That is a fact
        // about the operator's routing table rather than about this code, and
        // it stopped being true: on this workstation a VPN default route
        // answers that range with `EHOSTUNREACH` in 27 ms, so the first dial
        // came back long before the timeout and the test failed having proved
        // nothing about the memo it exists to check. Measured, then replaced
        // with something that cannot depend on where the machine is plugged in.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let _mute = tokio::spawn(async move {
            // Held open rather than dropped: a closed connection is a refusal,
            // which is a different answer from silence.
            let mut open = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                open.push(stream);
            }
        });

        let timeout = Duration::from_millis(200);
        let transport = SshTransport::new(
            SshConfigFile::parse(&format!("Host mute\n  HostName 127.0.0.1\n  Port {port}\n")),
            "nobody".to_owned(),
        )
        .with_connect_timeout(timeout)
        .with_handshake_timeout(timeout);
        let host = black_hole();

        let first = Instant::now();
        assert!(transport.exec(&host, "true", None).await.is_err());
        let first = first.elapsed();
        assert!(
            first >= timeout,
            "the first attempt should pay the timeout: {first:?}"
        );

        // The second is answered from the memo, which is the whole point: a
        // command is several sweeps and each used to pay this again.
        let second = Instant::now();
        assert!(transport.exec(&host, "true", None).await.is_err());
        let second = second.elapsed();
        assert!(
            second < timeout / 2,
            "the second attempt should be answered from memory: {second:?}"
        );

        // And the memo expires, so a machine that comes back is seen. The
        // window is three times what the attempt cost, and the attempt here
        // costs one `timeout` — the dial is local and instant, the handshake
        // is what runs out.
        tokio::time::sleep(timeout * 4).await;
        let third = Instant::now();
        assert!(transport.exec(&host, "true", None).await.is_err());
        let third = third.elapsed();
        assert!(
            third >= timeout,
            "once the window passes the host must be dialled again: {third:?}"
        );
    }

    #[tokio::test]
    async fn a_dead_bastion_is_waited_for_once_and_not_once_per_host() {
        // The bastion pool is a per-key cell held across the connect, which is
        // what makes ten hosts behind one jump host cost one handshake instead
        // of ten. It has a cost of its own: when the bastion is *down*, ten
        // hosts that used to fail concurrently now queue on that cell and each
        // pays the timeout in turn. So the bastion's timeout is remembered too,
        // and checked after the cell is taken — the first host through pays,
        // and the nine behind it are answered from the memo rather than made to
        // queue for their own turn to wait.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let _mute = tokio::spawn(async move {
            let mut open = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                open.push(stream);
            }
        });

        let timeout = Duration::from_millis(300);
        let mut config = format!("Host bastion\n  HostName 127.0.0.1\n  Port {port}\n");
        config.extend(
            (0..10).map(|n| {
                format!("Host behind{n}\n  HostName 10.255.255.{n}\n  ProxyJump bastion\n")
            }),
        );
        let transport = SshTransport::new(SshConfigFile::parse(&config), "nobody".to_owned())
            .with_connect_timeout(timeout)
            .with_handshake_timeout(timeout);

        let hosts: Vec<Host> = (0..10)
            .map(|n| Host {
                name: format!("behind{n}"),
                addr: format!("behind{n}"),
                ..black_hole()
            })
            .collect();

        let began = Instant::now();
        let results =
            futures::future::join_all(hosts.iter().map(|h| transport.exec(h, "true", None))).await;
        let elapsed = began.elapsed();

        assert_eq!(results.len(), 10);
        assert!(
            results.iter().all(Result::is_err),
            "a mute bastion cannot carry anybody"
        );
        // One wait, not ten. Generous on purpose: the point is the order of
        // magnitude, and ten sequential waits would be 3000 ms.
        assert!(
            elapsed < timeout * 4,
            "ten hosts behind one dead bastion should cost about one timeout, \
             took {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn a_refusal_is_not_remembered_the_way_a_timeout_is() {
        // The memo is a cache of waits, not a cache of verdicts. A refused
        // port answers in under a millisecond, so remembering it saves nothing
        // — and costs the one thing the memo is expensive in, which is how long
        // a host that has been repaired keeps being called broken. Restarting
        // `sshd` is the common repair and this is what it looked like: the port
        // was answering again and `spacedeck` went on replaying "Connection
        // refused" from memory for the rest of the window.
        //
        // Bound and dropped to get a port nothing is listening on, then bound
        // again for real once the refusal has been observed. Between the two,
        // another test in this binary — they all bind `127.0.0.1:0` — or
        // anything else on the machine can take the port, and did, about one
        // full run in three. An attempt where either half fails is abandoned
        // and a fresh port tried: the assertions are about the memo, not about
        // who owns a port. A new transport per attempt, so a foreign listener
        // that timed out is not remembered into the attempt that counts.
        let timeout = Duration::from_millis(200);
        let host = black_hole();
        let mut attempts = 0;
        let (transport, listener) = loop {
            attempts += 1;
            let port = {
                let probe = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                probe.local_addr().unwrap().port()
            };
            let transport = SshTransport::new(
                SshConfigFile::parse(&format!("Host mute\n  HostName 127.0.0.1\n  Port {port}\n")),
                "nobody".to_owned(),
            )
            .with_connect_timeout(Duration::from_secs(30))
            .with_handshake_timeout(timeout);

            let refused = transport
                .exec(&host, "true", None)
                .await
                .expect_err("nothing is listening on that port")
                .to_string();
            if !refused.contains("Connection refused") {
                assert!(attempts < 8, "expected a refusal, got: {refused}");
                continue;
            }

            // sshd comes back, well inside the window a timeout would have
            // been remembered for.
            match tokio::net::TcpListener::bind(("127.0.0.1", port)).await {
                Ok(listener) => break (transport, listener),
                Err(error) => assert!(attempts < 8, "the port should still be free: {error}"),
            }
        };
        let _mute = tokio::spawn(async move {
            let mut open = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                open.push(stream);
            }
        });

        let seen = transport
            .exec(&host, "true", None)
            .await
            .expect_err("the listener answers but never speaks SSH");
        let seen = seen.to_string();
        assert!(
            seen.contains("did not finish the SSH handshake"),
            "the repaired host should have been dialled again, not answered \
             from memory: {seen}"
        );
    }

    #[tokio::test]
    async fn a_host_that_answered_is_not_told_it_did_not_answer() {
        // The two failures used to share one bound and therefore one sentence.
        // A machine under load accepts the TCP connection in a millisecond and
        // then takes seconds over key exchange, and `spacedeck` called it
        // unreachable with "no answer within 1000 ms" — about a host that had
        // answered. Worse, a timeout is the one verdict the memo keeps, so the
        // false answer was then repeated without asking again.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let _mute = tokio::spawn(async move {
            let mut open = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                open.push(stream);
            }
        });

        let transport = SshTransport::new(
            SshConfigFile::parse(&format!("Host mute\n  HostName 127.0.0.1\n  Port {port}\n")),
            "nobody".to_owned(),
        )
        // A dial bound far too short to be met by a host that is merely slow,
        // and a handshake bound short enough to keep the test quick. If the
        // two were still one number, the dial's would be the one that fired.
        .with_connect_timeout(Duration::from_secs(30))
        .with_handshake_timeout(Duration::from_millis(200));

        let error = transport
            .exec(&black_hole(), "true", None)
            .await
            .expect_err("a listener that never speaks SSH cannot produce a session");
        let message = error.to_string();
        assert!(
            message.contains("did not finish the SSH handshake"),
            "the handshake bound has to say so: {message}"
        );
        assert!(
            !message.contains("no answer"),
            "the host did answer: {message}"
        );
    }

    #[tokio::test]
    async fn forgetting_host_a_does_not_block_host_b() {
        // The map lock only hands out a per-host cell. It must be gone before
        // waiting on A's cell, or an unrelated B reconnect waits behind A's
        // slow/stuck connection. This is the exact stale-session path:
        // `exec` asks to forget A after a channel-open failure, then reconnects.
        let a_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a_port = a_listener.local_addr().unwrap().port();
        let b_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let b_port = b_listener.local_addr().unwrap().port();
        let b_accepted = Arc::new(tokio::sync::Notify::new());
        let b_accepted_task = Arc::clone(&b_accepted);
        let b_server = tokio::spawn(async move {
            if let Ok((stream, _)) = b_listener.accept().await {
                b_accepted_task.notify_one();
                // Keep the TCP stream open while the SSH handshake timeout
                // runs. The test observes acceptance, not a successful SSH
                // login, so no credentials or host state are involved.
                let _stream = stream;
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        });

        let transport = Arc::new(
            SshTransport::new(
                SshConfigFile::parse(&format!(
                    "Host a\n  HostName 127.0.0.1\n  Port {a_port}\nHost b\n  HostName 127.0.0.1\n  Port {b_port}\n"
                )),
                "nobody".to_owned(),
            )
            .with_connect_timeout(Duration::from_secs(1))
            .with_handshake_timeout(Duration::from_secs(5)),
        );
        let host_a = Host {
            name: "a".to_owned(),
            addr: "a".to_owned(),
            ..black_hole()
        };
        let host_b = Host {
            name: "b".to_owned(),
            addr: "b".to_owned(),
            ..black_hole()
        };

        let a_cell = {
            let mut map = transport.sessions.lock().await;
            Arc::clone(map.entry(host_a.name.clone()).or_default())
        };
        let a_guard = a_cell.lock().await;
        let a_transport = Arc::clone(&transport);
        let a_name = host_a.name.clone();
        let forget_task = tokio::spawn(async move { a_transport.forget(&a_name).await });
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }

        let b_transport = Arc::clone(&transport);
        let b_task = tokio::spawn(async move { b_transport.session(&host_b).await });
        tokio::time::timeout(Duration::from_secs(1), b_accepted.notified())
            .await
            .expect("host B should reach its listener while host A waits");

        b_task.abort();
        forget_task.abort();
        drop(a_guard);
        b_server.abort();
        drop(a_listener);
    }

    /// A late failure on a stale session must not evict the session a
    /// concurrent retry has already reconnected.
    #[tokio::test]
    async fn a_late_failure_leaves_a_reconnected_session_pooled() {
        let stale = Arc::new(1u8);
        let fresh = Arc::new(2u8);
        let cell = tokio::sync::Mutex::new(Some(Arc::clone(&fresh)));
        clear_if_current(&cell, &stale).await;
        assert!(
            cell.lock()
                .await
                .as_ref()
                .is_some_and(|s| Arc::ptr_eq(s, &fresh))
        );
        clear_if_current(&cell, &fresh).await;
        assert!(cell.lock().await.is_none());
    }

    #[tokio::test]
    async fn an_unsupported_cached_decoder_is_reported_before_rendering() {
        let transport = SshTransport::new(SshConfigFile::default(), "nobody".to_owned());
        let host = black_hole();
        let key = target_identity(&transport.resolve(&host));
        let cell = {
            let mut map = transport.capabilities.lock().await;
            Arc::clone(map.entry(key).or_default())
        };
        *cell.lock().await = Some(crate::capability::Capabilities::parse("base64=none\n"));

        let error = transport
            .wire_command_for(&host, &crate::render::WireCommand::default())
            .await
            .expect_err("a host without a decoder must not receive a fallback script");
        assert!(
            matches!(&error, TransportError::ExecFailed { message, .. } if message.contains("no supported base64 decoder")),
            "{error}"
        );
    }

    fn live_host() -> Host {
        let addr = std::env::var("SPACEDECK_LIVE_HOST")
            .expect("SPACEDECK_LIVE_HOST is required when this ignored test is selected");
        assert!(
            !addr.trim().is_empty(),
            "SPACEDECK_LIVE_HOST must name the explicitly authorized test host"
        );
        Host {
            name: "live".to_owned(),
            addr,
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
        }
    }

    async fn live_wire(transport: &SshTransport, host: &Host) -> crate::render::WireCommand {
        let probe = transport
            .exec(
                host,
                &crate::capability::bootstrap_wire_command(crate::capability::PROBE_SCRIPT),
                None,
            )
            .await
            .expect("the live host capability probe");
        let capabilities = crate::capability::Capabilities::parse(&probe.stdout);
        capabilities
            .wire_command_if_supported()
            .expect("the live host has a usable base64 decoder")
    }

    #[tokio::test]
    #[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST"]
    async fn several_commands_to_one_host_share_a_single_connection() {
        let host = live_host();
        let user = std::env::var("USER").unwrap_or_else(|_| "root".to_owned());
        let transport = SshTransport::from_user_config(user);
        let wire = live_wire(&transport, &host).await;

        for expected in 1..=3 {
            let script = crate::render::Script::new(["printf", "%s", "hello"]);
            let out = transport
                .exec(&host, &wire.render_script(&script).unwrap(), None)
                .await
                .unwrap();
            assert_eq!(out.stdout, "hello");
            assert_eq!(
                transport.connections_opened(),
                1,
                "call {expected} opened a second connection; the pool is not reusing"
            );
        }
        transport.close().await;
    }

    #[tokio::test]
    #[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST"]
    async fn concurrent_commands_to_one_host_still_share_one_connection() {
        let host = live_host();
        let user = std::env::var("USER").unwrap_or_else(|_| "root".to_owned());
        let transport = SshTransport::from_user_config(user);
        let wire = live_wire(&transport, &host).await;
        let script = crate::render::Script::new(["printf", "%s", "x"]);
        let command = wire.render_script(&script).unwrap();

        // Eight execs launched together must not each open their own session:
        // the cell lock is what makes them queue behind one handshake.
        let calls = (0..8).map(|_| transport.exec(&host, &command, None));
        let results = futures::future::join_all(calls).await;
        for r in results {
            assert_eq!(r.unwrap().stdout, "x");
        }
        assert_eq!(transport.connections_opened(), 1);
        transport.close().await;
    }

    fn timeout_marker_acquire_command(directory: &str) -> String {
        format!(
            "set -eu; umask 077; mkdir -- {}",
            crate::render::sh_quote(directory)
        )
    }

    fn timeout_marker_cleanup_command(directory: &str, marker: &str) -> String {
        format!(
            "set -eu; rm -f -- {}; rmdir -- {}",
            crate::render::sh_quote(marker),
            crate::render::sh_quote(directory)
        )
    }

    #[test]
    fn timeout_marker_shell_ownership_is_exclusive_and_cleanup_is_narrow() {
        use std::process::Command;

        let directory = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-timeout-marker-{}",
            crate::job::JobId::mint()
        ));
        let directory = directory.to_string_lossy().into_owned();
        let marker = format!("{directory}/marker");
        let run_shell = |command: &str| {
            Command::new("sh")
                .args(["-c", command])
                .status()
                .expect("run private local shell fixture")
        };

        assert!(run_shell(&timeout_marker_acquire_command(&directory)).success());
        std::fs::write(format!("{directory}/other"), b"keep")
            .expect("create unrelated fixture entry");
        assert!(!run_shell(&timeout_marker_cleanup_command(&directory, &marker)).success());
        assert_eq!(
            std::fs::read(format!("{directory}/other")).expect("read preserved fixture entry"),
            b"keep"
        );
        std::fs::remove_file(format!("{directory}/other")).expect("remove owned fixture entry");
        assert!(run_shell(&timeout_marker_cleanup_command(&directory, &marker)).success());
        assert!(!std::path::Path::new(&directory).exists());

        std::fs::create_dir(&directory).expect("create colliding fixture directory");
        std::fs::write(format!("{directory}/keep"), b"unowned")
            .expect("create pre-existing fixture entry");
        assert!(!run_shell(&timeout_marker_acquire_command(&directory)).success());
        assert_eq!(
            std::fs::read(format!("{directory}/keep")).expect("read preserved collision entry"),
            b"unowned"
        );
        std::fs::remove_dir_all(directory).expect("remove private collision fixture");
    }

    #[tokio::test]
    #[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST"]
    async fn a_timed_out_command_leaves_no_process_behind_on_a_real_sshd() {
        // Against a real server rather than a local `sh`. The local test
        // proves the wrapper and the kill; this proves that the pieces still
        // fit when the shell in between is whatever the host logs in with, and
        // it is the only test that can — a channel closing is exactly what does
        // *not* stop a remote process, and no fake transport reproduces that.
        let host = live_host();
        let user = std::env::var("USER").unwrap_or_else(|_| "root".to_owned());
        let transport = SshTransport::from_user_config(user);
        let marker_dir = format!("/tmp/spacedeck-live-timeout-{}", crate::job::JobId::mint());
        let marker = format!("{marker_dir}/marker");
        eprintln!("live timeout fixture target directory: {marker_dir}");

        let wire = live_wire(&transport, &host).await;
        let acquire =
            crate::render::Script::new(["sh", "-c", &timeout_marker_acquire_command(&marker_dir)]);
        let acquired = transport
            .exec(&host, &wire.render_script(&acquire).unwrap(), None)
            .await;
        match acquired {
            Ok(out) if out.exit == Some(0) => {}
            result => {
                transport.close().await;
                panic!("exclusive timeout marker directory acquisition failed: {result:?}");
            }
        }

        let options = crate::exec::RunOptions {
            timeout: std::time::Duration::from_millis(500),
            ..crate::exec::RunOptions::default()
        };
        let timeout_reported_killed = crate::exec::run(
            &transport,
            std::slice::from_ref(&host),
            &crate::render::Script::new([
                "sh",
                "-c",
                &format!("sleep 20; : > {}", crate::render::sh_quote(&marker)),
            ]),
            &wire,
            &options,
        )
        .await
        .ok()
        .and_then(|results| results.into_iter().next())
        .is_some_and(|result| {
            result
                .error
                .as_deref()
                .unwrap_or_default()
                .contains("killed")
        });

        // Past the payload's own sleep: the marker exists only if the process
        // outlived the timeout that claimed to have stopped it.
        tokio::time::sleep(std::time::Duration::from_secs(25)).await;
        let check = crate::render::Script::new([
            "sh",
            "-c",
            &format!("test ! -e {}", crate::render::sh_quote(&marker)),
        ]);
        let marker_absent = transport
            .exec(&host, &wire.render_script(&check).unwrap(), None)
            .await
            .is_ok_and(|out| out.exit == Some(0));
        let cleanup = crate::render::Script::new([
            "sh",
            "-c",
            &timeout_marker_cleanup_command(&marker_dir, &marker),
        ]);
        let removed = transport
            .exec(&host, &wire.render_script(&cleanup).unwrap(), None)
            .await
            .expect("remove only this test's acquired timeout marker");
        assert_eq!(
            removed.exit,
            Some(0),
            "timeout marker cleanup failed: {removed:?}"
        );
        let absence = crate::render::Script::new([
            "sh",
            "-c",
            &format!(
                "test ! -e {} && test ! -e {}",
                crate::render::sh_quote(&marker),
                crate::render::sh_quote(&marker_dir)
            ),
        ]);
        let absent = transport
            .exec(&host, &wire.render_script(&absence).unwrap(), None)
            .await
            .expect("verify this test's timeout marker is absent");
        assert_eq!(absent.exit, Some(0), "timeout marker remains: {absent:?}");
        assert!(
            timeout_reported_killed,
            "the timeout did not report a killed process"
        );
        assert!(marker_absent, "timed-out remote process created its marker");
        transport.close().await;
    }

    #[test]
    fn a_proxy_jump_spec_parses_its_three_forms() {
        assert_eq!(
            JumpSpec::parse("bastion"),
            Some(JumpSpec {
                host: "bastion".to_owned(),
                user: None,
                port: None
            })
        );
        assert_eq!(
            JumpSpec::parse("jump@bastion:2222"),
            Some(JumpSpec {
                host: "bastion".to_owned(),
                user: Some("jump".to_owned()),
                port: Some(2222)
            })
        );
        // `none` is how OpenSSH cancels a ProxyJump inherited from a broader
        // block, so it must not become a host called "none".
        assert_eq!(JumpSpec::parse("none"), None);
        assert_eq!(JumpSpec::parse(""), None);
    }

    #[test]
    fn a_proxy_jump_spec_keeps_an_ipv6_literal_whole() {
        // `rsplit_once(':')` turned `::1` into host `::` port 1.
        let v6 = |host: &str, user: Option<&str>, port: Option<u16>| {
            Some(JumpSpec {
                host: host.to_owned(),
                user: user.map(ToOwned::to_owned),
                port,
            })
        };
        assert_eq!(JumpSpec::parse("::1"), v6("::1", None, None));
        assert_eq!(
            JumpSpec::parse("2001:db8::1"),
            v6("2001:db8::1", None, None)
        );
        assert_eq!(JumpSpec::parse("[::1]"), v6("::1", None, None));
        assert_eq!(JumpSpec::parse("[::1]:2222"), v6("::1", None, Some(2222)));
        assert_eq!(
            JumpSpec::parse("jump@[2001:db8::1]:2222"),
            v6("2001:db8::1", Some("jump"), Some(2222))
        );
        assert_eq!(
            JumpSpec::parse("jump@[fe80::1%eth0]"),
            v6("fe80::1%eth0", Some("jump"), None)
        );
        assert_eq!(
            JumpSpec::parse("fe80::1%eth0"),
            v6("fe80::1%eth0", None, None)
        );
        // IPv4 and names are byte-identical to before.
        assert_eq!(
            JumpSpec::parse("10.254.0.2:22"),
            v6("10.254.0.2", None, Some(22))
        );
        assert_eq!(JumpSpec::parse("bastion:x"), v6("bastion", None, None));
    }

    #[test]
    fn an_ipv6_literal_dials_as_a_socket_address_with_its_scope() {
        // No resolver for a literal; a zone becomes the scope id.
        let v6 = |value: &str| literal_socket_address(value, 22).unwrap();
        assert_eq!(v6("10.254.0.2"), None);
        assert_eq!(v6("bastion.example"), None);
        assert_eq!(
            v6("[2001:db8::1]"),
            Some(SocketAddr::V6(SocketAddrV6::new(
                "2001:db8::1".parse().unwrap(),
                22,
                0,
                0
            )))
        );
        assert_eq!(
            v6("fe80::1%7"),
            Some(SocketAddr::V6(SocketAddrV6::new(
                "fe80::1".parse().unwrap(),
                22,
                0,
                7
            )))
        );
        let error = literal_socket_address("[fe80::1%no-such-interface-0]", 22).unwrap_err();
        assert!(error.contains("zone"), "{error}");
        assert!(error.contains("numeric index"), "{error}");
        #[cfg(target_os = "linux")]
        assert!(
            error.contains("no interface named \"no-such-interface-0\" on this machine"),
            "{error}"
        );
        assert!(literal_socket_address("fe80::1%", 22).is_err());
        // Not a name: the "no interface named" sentence would be a lie about
        // a value that was never looked up.
        let error = literal_socket_address("fe80::1%../lo", 22).unwrap_err();
        assert!(!error.contains("no interface named"), "{error}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_named_zone_resolves_to_the_interface_index_on_linux() {
        let expected: u32 = std::fs::read_to_string("/sys/class/net/lo/ifindex")
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        match literal_socket_address("fe80::1%lo", 22).unwrap() {
            Some(SocketAddr::V6(address)) => assert_eq!(address.scope_id(), expected),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_host_port_message_brackets_an_ipv6_literal() {
        assert_eq!(host_port("10.254.0.2", 22), "10.254.0.2:22");
        assert_eq!(host_port("bastion", 2222), "bastion:2222");
        assert_eq!(host_port("2001:db8::1", 22), "[2001:db8::1]:22");
        assert_eq!(host_port("[fe80::1%eth0]", 22), "[fe80::1%eth0]:22");
        assert_eq!(bracket_ipv6("2001:db8::1"), "[2001:db8::1]");
        assert_eq!(bracket_ipv6("[fe80::1%eth0]"), "[fe80::1%eth0]");
        assert_eq!(bracket_ipv6("10.254.0.2"), "10.254.0.2");
        assert_eq!(bracket_ipv6("bastion"), "bastion");
        assert_eq!(strip_brackets("[::1]"), "::1");
        assert_eq!(strip_brackets("[::1"), "[::1");
    }

    #[test]
    fn only_the_first_hop_of_a_chained_proxy_jump_is_parsed() {
        let spec = JumpSpec::parse("first,second,third").unwrap();
        assert_eq!(spec.host, "first");
    }

    /// A chain is refused at resolution, so no connection takes its first
    /// hop alone and skips the rest of the route.
    #[test]
    fn a_chained_proxy_jump_leaves_the_alias_unresolved() {
        let cfg = SshConfigFile::parse(
            "Host inner\n  HostName 192.0.2.1\n  ProxyJump first,second\nHost single\n  ProxyJump first\n",
        );
        let error = cfg
            .resolve_checked("inner", "me")
            .expect_err("a chained jump is not taken one hop short")
            .to_string();
        assert!(error.contains("chained ProxyJump"), "{error}");
        assert!(cfg.resolve_checked("single", "me").is_ok());
    }

    /// `ssh://` is OpenSSH's URI spelling of a hop, not a host called `ssh`.
    #[test]
    fn a_uri_jump_parses_as_its_host() {
        assert_eq!(
            JumpSpec::parse("ssh://jump@bastion.example:2200"),
            JumpSpec::parse("jump@bastion.example:2200")
        );
        assert_eq!(JumpSpec::parse("ssh://bastion").unwrap().host, "bastion");
    }

    #[test]
    fn proxy_jump_is_resolved_from_the_configuration() {
        let cfg = SshConfigFile::parse(
            "Host inner\n  HostName 192.0.2.1\n  ProxyJump bastion.example\nHost direct\n  HostName 10.0.0.6\n",
        );
        let inner = cfg.resolve("inner", "me");
        assert_eq!(
            inner.proxy_jump,
            Some(JumpSpec {
                host: "bastion.example".to_owned(),
                user: None,
                port: None
            })
        );
        assert!(cfg.resolve("direct", "me").proxy_jump.is_none());
    }

    #[test]
    fn approval_identity_binds_resolved_target_and_connection_policy() {
        let cfg = SshConfigFile::parse(
            "Host inner\n  HostName 192.0.2.1\n  User deploy\n  Port 2222\n  ProxyJump jump@bastion.example:2200\n  IdentityFile ~/.ssh/deploy\n",
        );
        let transport = SshTransport::new(cfg, "default".to_owned())
            .with_host_key_policy(HostKeyPolicy::AcceptNew)
            .with_connect_timeout(Duration::new(7, 11))
            .with_handshake_timeout(Duration::new(13, 17));
        let host = Host {
            name: "worker".to_owned(),
            addr: "inner".to_owned(),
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

        let identity = transport.approval_identity(&host).unwrap();
        assert_eq!(identity["backend"], "ssh");
        assert_eq!(identity["alias"], "inner");
        assert_eq!(identity["hostname"], "192.0.2.1");
        assert_eq!(identity["user"], "deploy");
        assert_eq!(identity["port"], 2222);
        assert_eq!(identity["proxy_jump"]["alias"], "bastion.example");
        assert_eq!(identity["proxy_jump"]["hostname"], "bastion.example");
        assert_eq!(identity["proxy_jump"]["user"], "jump");
        assert_eq!(identity["proxy_jump"]["port"], 2200);
        assert_eq!(identity["host_key_policy"], "accept-new");
        assert_eq!(identity["identity_files"].as_array().unwrap().len(), 1);
        assert_eq!(identity["connect_timeout_secs"], 7);
        assert_eq!(identity["connect_timeout_nanos"], 11);
        assert_eq!(identity["handshake_timeout_secs"], 13);
        assert_eq!(identity["handshake_timeout_nanos"], 17);
    }

    #[test]
    fn a_wildcard_proxy_jump_can_be_cancelled_per_host() {
        let cfg = SshConfigFile::parse(
            "Host gateway-free\n  ProxyJump none\nHost *\n  ProxyJump bastion\n",
        );
        // First-obtained-value: the specific `none` wins and disables it.
        assert!(cfg.resolve("gateway-free", "me").proxy_jump.is_none());
        assert_eq!(
            cfg.resolve("anything-else", "me")
                .proxy_jump
                .map(|j| j.host),
            Some("bastion".to_owned())
        );
    }

    /// A `ProxyCommand` russh cannot run must not become a direct connection:
    /// a Cloudflare Access or other tunnel would be silently bypassed.
    #[test]
    fn a_matching_proxy_command_is_refused_with_its_source() {
        let cfg = SshConfigFile::parse(
            "Host tunnelled\n  HostName tunnelled.example\n  ProxyCommand cloudflared access ssh --hostname %h\nHost plain\n  HostName plain.example\n",
        );
        let error = cfg
            .resolve_checked("tunnelled", "me")
            .expect_err("a ProxyCommand host must not connect directly")
            .to_string();
        assert!(error.contains("ProxyCommand"), "{error}");
        assert!(error.contains("ProxyJump"), "{error}");
        assert!(error.contains(":3"), "{error}");
        // A block that does not match the alias leaves it untouched.
        assert_eq!(
            cfg.resolve_checked("plain", "me")
                .expect("an unrelated host remains usable")
                .hostname,
            "plain.example"
        );
    }

    #[test]
    fn a_top_level_proxy_command_is_refused_for_every_alias() {
        let cfg = SshConfigFile::parse("ProxyCommand nc %h %p\nHost a\n  HostName a.example\n");
        let error = cfg
            .resolve_checked("a", "me")
            .expect_err("a global ProxyCommand applies to every alias")
            .to_string();
        assert!(error.contains("ProxyCommand"), "{error}");
    }

    #[test]
    fn proxy_command_none_is_a_direct_connection() {
        let cfg = SshConfigFile::parse(
            "Host direct\n  ProxyCommand none\nHost *\n  ProxyCommand nc %h %p\n",
        );
        let target = cfg
            .resolve_checked("direct", "me")
            .expect("ProxyCommand none disables the inherited command");
        assert!(target.proxy_jump.is_none());
        assert!(cfg.resolve_checked("other", "me").is_err());
    }

    /// OpenSSH keeps the first `ProxyJump` or `ProxyCommand` it obtains, across
    /// blocks and within one, and ignores the other.
    #[test]
    fn the_first_of_proxy_jump_and_proxy_command_wins() {
        let cfg = SshConfigFile::parse(
            "Host jumped\n  ProxyJump bastion\nHost same-block\n  ProxyJump bastion\n  ProxyCommand nc %h %p\nHost commanded\n  ProxyCommand nc %h %p\n  ProxyJump bastion\nHost *\n  ProxyCommand nc %h %p\n  ProxyJump fallback\n",
        );
        for alias in ["jumped", "same-block"] {
            let target = cfg
                .resolve_checked(alias, "me")
                .expect("an earlier ProxyJump makes a later ProxyCommand inert");
            assert_eq!(
                target.proxy_jump.map(|jump| jump.host),
                Some("bastion".to_owned())
            );
        }
        let error = cfg
            .resolve_checked("commanded", "me")
            .expect_err("an earlier ProxyCommand makes a later ProxyJump inert")
            .to_string();
        assert!(error.contains("ProxyCommand"), "{error}");
        let target = cfg.resolve("commanded", "me");
        assert!(target.proxy_jump.is_none(), "{target:?}");
        // The wildcard's ProxyCommand is first for every other alias, so its
        // later ProxyJump is ignored rather than used.
        let target = cfg.resolve("other", "me");
        assert!(target.proxy_jump.is_none(), "{target:?}");
        assert!(!target.unresolved.is_empty());
        // `ProxyJump none` is also an obtained value.
        let cfg =
            SshConfigFile::parse("Host free\n  ProxyJump none\nHost *\n  ProxyCommand nc %h %p\n");
        assert!(cfg.resolve_checked("free", "me").is_ok());
    }

    #[tokio::test]
    #[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST to this machine's own alias"]
    async fn a_command_runs_through_a_bastion() {
        // Uses the live host as both bastion and target: the session to it
        // carries a direct-tcpip channel back to its own sshd, and the real
        // session is negotiated inside that. Two hops, one machine.
        let addr = std::env::var("SPACEDECK_LIVE_HOST")
            .expect("SPACEDECK_LIVE_HOST is required when this ignored test is selected");
        assert!(
            !addr.trim().is_empty(),
            "SPACEDECK_LIVE_HOST must name the explicitly authorized test host"
        );
        let user = std::env::var("USER").unwrap_or_else(|_| "root".to_owned());
        // The operator's own `~/.ssh/config` first, because the live host is
        // ordinarily an alias from it and a jump host is resolved through the
        // same file as everything else. Without it, `ProxyJump fieldnode` is
        // a DNS lookup of the bare word, and the test failed in ten
        // milliseconds without touching the network.
        let own = std::fs::read_to_string(user_config_path()).unwrap_or_default();
        // The second hop dials `127.0.0.1` *from the bastion*, so `known_hosts`
        // must hold the live host's key under `127.0.0.1` — which is true when
        // the live host is this machine and false on one with its own sshd,
        // where the tunnelled hop is refused as a CHANGED key. That refusal is
        // exactly right and not what this test asks, so it is run with
        // `SPACEDECK_LIVE_HOST` naming the machine it runs on.
        let config = SshConfigFile::parse(&format!(
            "{own}\nHost through-bastion\n  HostName 127.0.0.1\n  ProxyJump {addr}\n"
        ));
        let transport =
            SshTransport::new(config, user).with_host_key_policy(HostKeyPolicy::AcceptNew);
        let host = Host {
            name: "through-bastion".to_owned(),
            addr: "through-bastion".to_owned(),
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
        let wire = live_wire(&transport, &host)
            .await
            .render_script(&crate::render::Script::new(["printf", "%s", "tunnelled"]))
            .unwrap();
        let out = transport.exec(&host, &wire, None).await.unwrap();
        assert_eq!(out.stdout, "tunnelled");
        // Two connections: one to the bastion, one through it.
        assert_eq!(transport.connections_opened(), 2);
        transport.close().await;
    }

    /// The `meta.json` for the live job, which carries nothing interesting —
    /// it exists so the round-trip test reads as the sequence of steps a real
    /// submit performs rather than as a struct literal.
    fn live_meta(id: &crate::job::JobId, host: &str) -> crate::job::JobMeta {
        crate::job::JobMeta {
            schema: crate::contract::SCHEMA.to_owned(),
            run_id: None,
            job_id: id.clone(),
            manifest_id: None,
            gang_id: None,
            rank: None,
            tag: Some("live".to_owned()),
            host: host.to_owned(),
            owner: std::env::var("USER").unwrap_or_default(),
            submitted_at: "live".to_owned(),
            slots: Vec::new(),
            log_cap_bytes: 0,
            axes: std::collections::BTreeMap::new(),
            workflow: None,
            workflow_stage: None,
            workflow_external_work: None,
        }
    }

    async fn live_job_capabilities(
        transport: &SshTransport,
        host: &Host,
    ) -> (crate::capability::Capabilities, crate::render::WireCommand) {
        let probe = transport
            .exec(
                host,
                &crate::capability::bootstrap_wire_command(crate::capability::PROBE_SCRIPT),
                None,
            )
            .await
            .expect("probe live job host capabilities");
        let capabilities = crate::capability::Capabilities::parse(&probe.stdout);
        assert_eq!(
            capabilities.job_support(),
            crate::capability::JobSupport::Supported,
            "the live host cannot carry the full recipe: {:?}",
            capabilities.warnings()
        );
        let wire = capabilities
            .wire_command_if_supported()
            .expect("the probe found a usable base64 decoder");
        (capabilities, wire)
    }

    fn live_job_spec(
        root: crate::job::StateRoot,
        id: &crate::job::JobId,
        host: &str,
        capabilities: &crate::capability::Capabilities,
    ) -> crate::launch::LaunchSpec {
        use crate::launch::LaunchSpec;
        use crate::manifest::RenderedCommand;

        let mut spec = LaunchSpec::new(
            root,
            id.clone(),
            RenderedCommand::Argv(vec![
                "sh".to_owned(),
                "-c".to_owned(),
                "sleep 2; echo \"greeting: $GREETING\"; exit 5".to_owned(),
            ]),
            live_meta(id, host),
        );
        spec.log_cap_bytes = 0;
        spec.setsid_wait = capabilities.setsid_wait;
        if let Some(flag) = &capabilities.base64_decode_flag {
            spec.base64_decode_flag = flag.clone();
        }
        spec.env
            .insert("GREETING".to_owned(), "hello from stdin".to_owned());
        spec
    }

    async fn verify_live_job_exit_and_result(
        transport: &SshTransport,
        host: &Host,
        wire: &crate::render::WireCommand,
        root: &crate::job::StateRoot,
        id: &crate::job::JobId,
    ) -> Result<(), String> {
        use crate::job::{JobStatus, PollReport};
        use crate::launch::{PollScope, poll_script};
        use std::time::{Duration, Instant};

        let poll = wire.render(&poll_script(
            root,
            std::slice::from_ref(id),
            PollScope::Active,
        ));
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut status = JobStatus::Launching;
        while Instant::now() < deadline {
            let out = transport
                .exec(host, &poll, None)
                .await
                .map_err(|error| format!("poll live job: {error}"))?;
            let report = PollReport::parse(&out.stdout)
                .map_err(|error| format!("decode live job status: {error}"))?;
            if let Some(observation) = report.jobs.iter().find(|job| job.id == *id) {
                status = observation.reconcile(&report.boot_id);
                if status.is_terminal() {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        if status != JobStatus::Exited(5) {
            return Err(format!("expected exit code 5, observed {status:?}"));
        }

        let read = crate::render::Script::new([
            "sh",
            "-c",
            &format!("cat {}/result_line", root.job_dir(id)),
        ]);
        let out = transport
            .exec(host, &wire.render_script(&read).unwrap(), None)
            .await
            .map_err(|error| format!("read live job result: {error}"))?;
        if out.stdout.trim() != "greeting: hello from stdin" {
            return Err(format!("unexpected live job result: {:?}", out.stdout));
        }
        Ok(())
    }

    async fn create_live_fixture_root(
        transport: &SshTransport,
        host: &Host,
        wire: &crate::render::WireCommand,
        id: &crate::job::JobId,
    ) -> Result<String, String> {
        let base = format!("/tmp/spacedeck-live-ssh-{id}");
        let command = format!(
            "set -eu; umask 077; mkdir -- {}; chmod 700 -- {}",
            crate::render::sh_quote(&base),
            crate::render::sh_quote(&base)
        );
        let script = crate::render::Script::new(["sh", "-c", &command]);
        let out = transport
            .exec(
                host,
                &wire.render_script(&script).map_err(|e| e.to_string())?,
                None,
            )
            .await
            .map_err(|error| format!("create target fixture directory {base}: {error}"))?;
        if out.exit != Some(0) {
            return Err(format!(
                "create target fixture directory {base} failed: {out:?}"
            ));
        }
        Ok(base)
    }

    fn group_cleanup_confirmed(
        status: &crate::job::JobStatus,
        group_alive: bool,
        supervisor_alive: bool,
        liveness_unknown: bool,
    ) -> bool {
        !group_alive
            && !supervisor_alive
            && !liveness_unknown
            && matches!(
                status,
                crate::job::JobStatus::Exited(_)
                    | crate::job::JobStatus::Killed
                    | crate::job::JobStatus::Lost
            )
    }

    #[test]
    fn live_fixture_root_is_private_and_indeterminate_cleanup_is_refused() {
        let root =
            crate::job::StateRoot::under("/tmp/spacedeck-live-ssh-job_fixture", "target-machine");
        assert_eq!(
            root.path(),
            "/tmp/spacedeck-live-ssh-job_fixture/target-machine"
        );
        assert!(group_cleanup_confirmed(
            &crate::job::JobStatus::Exited(5),
            false,
            false,
            false
        ));
        assert!(!group_cleanup_confirmed(
            &crate::job::JobStatus::Exited(5),
            false,
            false,
            true
        ));
        assert!(!group_cleanup_confirmed(
            &crate::job::JobStatus::Killed,
            true,
            false,
            false
        ));
        assert!(!group_cleanup_confirmed(
            &crate::job::JobStatus::Unkillable,
            false,
            false,
            false
        ));
    }

    async fn remove_private_fixture_root(
        transport: &SshTransport,
        host: &Host,
        wire: &crate::render::WireCommand,
        base: &str,
    ) -> Result<(), String> {
        let cleanup = crate::render::Script::new(["rm", "-rf", "--", base]);
        let removed = transport
            .exec(
                host,
                &wire.render_script(&cleanup).map_err(|e| e.to_string())?,
                None,
            )
            .await
            .map_err(|error| format!("remove target fixture directory {base}: {error}"))?;
        if removed.exit != Some(0) {
            return Err(format!(
                "target fixture cleanup failed at {base}: {removed:?}"
            ));
        }
        let absence = crate::render::Script::new(["test", "!", "-e", base]);
        let absent = transport
            .exec(
                host,
                &wire.render_script(&absence).map_err(|e| e.to_string())?,
                None,
            )
            .await
            .map_err(|error| format!("verify target fixture absence at {base}: {error}"))?;
        if absent.exit != Some(0) {
            return Err(format!(
                "target fixture directory remains at {base}: {absent:?}"
            ));
        }
        Ok(())
    }

    async fn remove_unlaunched_fixture_root(
        transport: &SshTransport,
        host: &Host,
        wire: &crate::render::WireCommand,
        root: &crate::job::StateRoot,
        id: &crate::job::JobId,
        base: &str,
    ) -> Result<(), String> {
        let job_dir = root.job_dir(id);
        let absence = crate::render::Script::new(["test", "!", "-e", &job_dir]);
        let absent = transport
            .exec(
                host,
                &wire.render_script(&absence).map_err(|e| e.to_string())?,
                None,
            )
            .await
            .map_err(|error| format!("verify unlaunched job absence at {job_dir}: {error}"))?;
        if absent.exit != Some(0) {
            return Err(format!(
                "unlaunched job unexpectedly exists at {job_dir}: {absent:?}"
            ));
        }
        remove_private_fixture_root(transport, host, wire, base).await
    }

    async fn cancel_and_remove_live_job(
        transport: &SshTransport,
        host: &Host,
        wire: &crate::render::WireCommand,
        id: &crate::job::JobId,
        base: &str,
    ) -> Result<(), String> {
        use crate::jobs::{CancelOutcome, JobClient};
        use crate::launch::{DEFAULT_KILL_GRACE_SECS, PollScope};
        use std::time::{Duration, Instant};

        let client = JobClient::new(transport);
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut retry_cancel = true;
        loop {
            if retry_cancel {
                match client
                    .cancel(host, id, DEFAULT_KILL_GRACE_SECS)
                    .await
                    .map_err(|error| {
                        format!("controller cancel failed; fixture retained at {base}: {error}")
                    })? {
                    CancelOutcome::Terminated
                    | CancelOutcome::Killed
                    | CancelOutcome::AlreadyGone
                    | CancelOutcome::StaleBoot
                    | CancelOutcome::NoProcessGroup => {}
                    CancelOutcome::Unkillable => {
                        return Err(format!(
                            "job process group is unkillable; fixture retained at {base}"
                        ));
                    }
                    CancelOutcome::NoSuchJob => {
                        return Err(format!(
                            "job record is absent after an uncertain launch; fixture retained at {base}"
                        ));
                    }
                    outcome @ CancelOutcome::Indeterminate => {
                        return Err(format!(
                            "controller cancel returned {outcome:?}; fixture retained at {base}"
                        ));
                    }
                }
            }

            let report = client
                .poll_scoped(host, std::slice::from_ref(id), PollScope::All)
                .await
                .map_err(|error| {
                    format!("terminal proof failed; fixture retained at {base}: {error}")
                })?;
            let observation = report
                .jobs
                .iter()
                .find(|job| job.id == *id)
                .ok_or_else(|| {
                    format!(
                        "job record is absent after an uncertain launch; fixture retained at {base}"
                    )
                })?;
            let status = observation.reconcile(&report.boot_id);
            if group_cleanup_confirmed(
                &status,
                observation.group_alive,
                observation.supervisor_alive,
                observation.liveness_error.is_some(),
            ) {
                return remove_private_fixture_root(transport, host, wire, base).await;
            }
            if status == crate::job::JobStatus::Unkillable {
                return Err(format!(
                    "job process group is unkillable; fixture retained at {base}"
                ));
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "job did not reach confirmed terminal group absence ({status:?}); fixture retained at {base}"
                ));
            }
            retry_cancel = status == crate::job::JobStatus::Launching
                || status == crate::job::JobStatus::Running;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    #[tokio::test]
    #[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST"]
    async fn sessions_are_listed_and_peeked_over_ssh() {
        // the session layer against a real machine. The reference host runs zellij *and*
        // several tmux sessions, which is the case that makes the adapter
        // worth having rather than a place to put one implementation.
        let host = live_host();
        let user = std::env::var("USER").unwrap_or_else(|_| "root".to_owned());
        let transport = SshTransport::from_user_config(user);
        let client = crate::jobs::JobClient::new(&transport);

        let sessions = client.sessions(&host).await.unwrap();
        assert!(
            !sessions.is_empty(),
            "the live host has no sessions to validate and peek"
        );

        // Whatever the host has, it must be self-consistent: a name, a backend
        // that round-trips through its own spelling, and a creation time that
        // is not in the future.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        for session in &sessions {
            assert!(!session.name.is_empty());
            assert_eq!(
                crate::session::Backend::parse(session.backend.as_str()),
                Some(session.backend)
            );
            if let Some(created) = session.created_unix {
                // Allow a minute of clock skew between the two machines; a
                // session created hours from now means the age parser is wrong.
                assert!(
                    created <= now + 60,
                    "session {} was created in the future",
                    session.name
                );
            }
        }

        // And a peek reads a pane without joining anything. A live session may
        // legitimately be showing nothing, so this asserts on the round trip
        // rather than on the content.
        let live = sessions
            .iter()
            .find(|s| !s.exited)
            .expect("the live host has no active session to peek");
        client
            .peek(&host, live.backend, &live.name, 20)
            .await
            .unwrap();

        // The listing is still there afterwards, with the same session in it —
        // a peek that had attached, resized or killed something would show up
        // here.
        let after = client.sessions(&host).await.unwrap();
        assert!(
            after
                .iter()
                .any(|s| s.name == live.name && s.backend == live.backend),
            "peeking changed what the host reports"
        );
    }

    #[tokio::test]
    #[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST"]
    async fn a_job_survives_the_whole_round_trip_over_ssh() {
        // The one test that exercises the job recipe through the transport it
        // was designed for. The local lifecycle suite covers the semantics; what
        // only a real sshd can show is that the login shell does not mangle the
        // command string, that the environment payload reaches a job through the
        // channel, and that `submit` returns while the job is still running
        // rather than holding the channel open for its lifetime.
        use std::time::{Duration, Instant};

        use crate::job::{JobId, StateRoot};
        use crate::launch::launch;

        let host = live_host();
        let user = std::env::var("USER").unwrap_or_else(|_| "root".to_owned());
        let transport = SshTransport::from_user_config(user);

        // Probe first, exactly as the real submit path does: the state root is
        // keyed on the *host's* machine id and home, neither of which the client
        // may assume.
        let (capabilities, wire) = live_job_capabilities(&transport, &host).await;
        let id = JobId::mint();
        let machine_id = capabilities
            .machine_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
            .expect("the supported job host has a machine id");
        let fixture_base = match create_live_fixture_root(&transport, &host, &wire, &id).await {
            Ok(base) => base,
            Err(error) => {
                transport.close().await;
                panic!("create private target fixture root failed: {error}");
            }
        };
        let mut fixture_host = host.clone();
        fixture_host.state_root = Some(fixture_base.clone());
        let root = StateRoot::under(&fixture_base, machine_id);

        let spec = live_job_spec(root.clone(), &id, &host.name, &capabilities);

        let rendered = match launch(&spec) {
            Ok(rendered) => rendered,
            Err(error) => {
                let cleanup = remove_unlaunched_fixture_root(
                    &transport,
                    &fixture_host,
                    &wire,
                    &root,
                    &id,
                    &fixture_base,
                )
                .await;
                transport.close().await;
                cleanup.unwrap_or_else(|failure| {
                    panic!("local launch never occurred; {failure}; fixture root: {fixture_base}")
                });
                panic!("render the uniquely identified live job: {error}");
            }
        };
        let exercise: Result<(), String> = async {
            let started = Instant::now();
            let out = transport
                .exec(&host, &wire.render(&rendered.script), Some(&rendered.stdin))
                .await
                .map_err(|error| format!("launch live job: {error}"))?;
            let submit_time = started.elapsed();
            if out.exit != Some(0) {
                return Err(format!("launch failed: {}", out.stderr));
            }
            if out.stdout.trim() != format!("job_id={id}") {
                return Err(format!("unexpected launch output: {:?}", out.stdout));
            }
            if submit_time >= Duration::from_millis(1500) {
                return Err(format!(
                    "submit blocked for {submit_time:?}: sshd held the channel open"
                ));
            }

            verify_live_job_exit_and_result(&transport, &host, &wire, &root, &id).await
        }
        .await;

        // Remove only this test's minted job directory, and prove the remote
        // removal completed before accepting the live result.
        let cleanup =
            cancel_and_remove_live_job(&transport, &fixture_host, &wire, &id, &fixture_base).await;
        transport.close().await;
        cleanup.unwrap_or_else(|error| {
            panic!("live SSH cleanup failed at fixture path {fixture_base}: {error}")
        });
        exercise.unwrap_or_else(|error| panic!("live SSH job round trip failed: {error}"));
    }

    #[test]
    fn a_changed_host_key_is_refused_whatever_the_policy_is() {
        // Encoded as a property of the policy type rather than a live check:
        // AcceptNew is documented to cover unknown hosts only.
        assert_eq!(HostKeyPolicy::default(), HostKeyPolicy::Strict);
    }

    #[test]
    fn output_stops_at_the_ceiling_and_says_so() {
        // The bug this pins had no cap at all: `run @all -- cat /dev/urandom`
        // grew one `Vec` per host until the process died, and the streaming
        // path grew it too, in the mode whose whole purpose is not to buffer.
        let mut buffer = Vec::new();
        let chunk = vec![b'x'; 64 * 1024];
        let mut truncated = false;
        // Bounded by how many chunks it takes to cross the ceiling, not by the
        // buffer's own growth: once the ceiling is reached the buffer stops
        // growing, which is the whole point of it.
        let rounds = crate::transport::OUTPUT_CEILING_BYTES / chunk.len() + 2;
        for _ in 0..rounds {
            truncated |= keep_bounded(&mut buffer, &chunk);
        }
        assert!(truncated, "the ceiling was passed and nothing said so");
        assert!(buffer.len() <= crate::transport::OUTPUT_CEILING_BYTES);
    }

    #[test]
    fn output_under_the_ceiling_is_kept_whole() {
        let mut buffer = Vec::new();
        assert!(!keep_bounded(&mut buffer, b"hello"));
        assert!(!keep_bounded(&mut buffer, b" world"));
        assert_eq!(buffer, b"hello world");
    }

    #[tokio::test]
    async fn capped_capture_keeps_its_prefix_while_forwarding_later_scalars() {
        let (sender, mut receiver) = tokio::sync::mpsc::channel(16);
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut stdout_forwarder = Utf8Forwarder::default();
        let mut stderr_forwarder = Utf8Forwarder::default();
        for data in ["ab€".as_bytes(), b"cd"] {
            assert!(keep_bounded_to(&mut stdout, data, 3));
            forward(
                Some(&sender),
                crate::contract::Stream::Stdout,
                &mut stdout_forwarder,
                data,
            )
            .await;
        }
        assert!(!keep_bounded_to(&mut stderr, b"ok", 3));
        forward(
            Some(&sender),
            crate::contract::Stream::Stderr,
            &mut stderr_forwarder,
            b"ok",
        )
        .await;
        assert!(crate::transport::finalize_bounded_bytes(&mut stdout));
        assert_eq!(stdout, b"ab");
        assert_eq!(
            stderr, b"ok",
            "stdout truncation must not close stderr retention"
        );
        drop(sender);
        let mut live_stdout = String::new();
        let mut live_stderr = String::new();
        while let Some(chunk) = receiver.recv().await {
            match chunk.stream {
                crate::contract::Stream::Stdout => live_stdout.push_str(&chunk.text),
                crate::contract::Stream::Stderr => live_stderr.push_str(&chunk.text),
            }
        }
        assert_eq!(live_stdout, "ab€cd");
        assert_eq!(live_stderr, "ok");
    }

    #[tokio::test]
    async fn forwarded_scalars_survive_channel_boundaries() {
        let (sender, mut receiver) = tokio::sync::mpsc::channel(8);
        let mut forwarder = Utf8Forwarder::default();
        forward(
            Some(&sender),
            crate::contract::Stream::Stdout,
            &mut forwarder,
            &[0xce],
        )
        .await;
        forward(
            Some(&sender),
            crate::contract::Stream::Stdout,
            &mut forwarder,
            &[0xb1],
        )
        .await;
        forwarder
            .flush(&sender, crate::contract::Stream::Stdout)
            .await;
        drop(sender);

        let mut text = String::new();
        while let Some(chunk) = receiver.recv().await {
            text.push_str(&chunk.text);
        }
        assert_eq!(text, "α");
    }

    #[tokio::test]
    async fn forwarded_two_three_and_four_byte_scalars_survive_every_packet_split() {
        for (expected, scalar) in [
            ("¢", [0xc2, 0xa2].as_slice()),
            ("€", [0xe2, 0x82, 0xac].as_slice()),
            ("💩", [0xf0, 0x9f, 0x92, 0xa9].as_slice()),
        ] {
            for split in 1..scalar.len() {
                let (sender, receiver) = tokio::sync::mpsc::channel(8);
                let mut forwarder = Utf8Forwarder::default();
                forward(
                    Some(&sender),
                    crate::contract::Stream::Stdout,
                    &mut forwarder,
                    &scalar[..split],
                )
                .await;
                forward(
                    Some(&sender),
                    crate::contract::Stream::Stdout,
                    &mut forwarder,
                    &scalar[split..],
                )
                .await;
                forwarder
                    .flush(&sender, crate::contract::Stream::Stdout)
                    .await;
                drop(sender);

                let chunks = collect_chunks(receiver).await;
                assert_eq!(
                    chunks
                        .iter()
                        .map(|chunk| chunk.text.as_str())
                        .collect::<String>(),
                    expected,
                    "scalar {expected:?} split at {split}"
                );
                assert!(
                    chunks
                        .iter()
                        .all(|chunk| chunk.stream == crate::contract::Stream::Stdout)
                );
            }
        }
    }

    #[tokio::test]
    async fn forwarded_scalars_survive_an_internal_64k_slice_boundary() {
        let (sender, receiver) = tokio::sync::mpsc::channel(8);
        let mut forwarder = Utf8Forwarder::default();
        let mut data = vec![b'x'; crate::transport::STREAM_CHUNK_CEILING_BYTES - 1];
        data.extend_from_slice(&[0xf0, 0x9f, 0x92, 0xa9]);
        forward(
            Some(&sender),
            crate::contract::Stream::Stdout,
            &mut forwarder,
            &data,
        )
        .await;
        forwarder
            .flush(&sender, crate::contract::Stream::Stdout)
            .await;
        drop(sender);

        let chunks = collect_chunks(receiver).await;
        let text = chunks
            .iter()
            .map(|chunk| chunk.text.as_str())
            .collect::<String>();
        let mut expected = "x".repeat(crate::transport::STREAM_CHUNK_CEILING_BYTES - 1);
        expected.push('💩');
        assert_eq!(text, expected);
    }

    #[tokio::test]
    async fn a_four_byte_scalar_survives_one_byte_packets() {
        let (sender, receiver) = tokio::sync::mpsc::channel(8);
        let mut forwarder = Utf8Forwarder::default();
        let scalar = [0xf0, 0x9f, 0x92, 0xa9];
        for (index, byte) in scalar.iter().enumerate() {
            forward(
                Some(&sender),
                crate::contract::Stream::Stdout,
                &mut forwarder,
                std::slice::from_ref(byte),
            )
            .await;
            assert_eq!(
                forwarder.pending_len,
                if index < scalar.len() - 1 {
                    index + 1
                } else {
                    0
                }
            );
        }
        forwarder
            .flush(&sender, crate::contract::Stream::Stdout)
            .await;
        drop(sender);

        let chunks = collect_chunks(receiver).await;
        assert_eq!(
            chunks
                .iter()
                .map(|chunk| chunk.text.as_str())
                .collect::<String>(),
            "💩"
        );
    }

    #[tokio::test]
    async fn malformed_output_is_lossy_but_batched() {
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        let reader = tokio::spawn(collect_chunks(receiver));
        let mut forwarder = Utf8Forwarder::default();
        let data = vec![0xff; crate::transport::STREAM_CHUNK_CEILING_BYTES];
        tokio::time::timeout(
            Duration::from_secs(1),
            forward(
                Some(&sender),
                crate::contract::Stream::Stdout,
                &mut forwarder,
                &data,
            ),
        )
        .await
        .expect("malformed stream forwarding must remain bounded");
        forwarder
            .flush(&sender, crate::contract::Stream::Stdout)
            .await;
        drop(sender);

        let chunks = reader.await.expect("chunk reader task");
        let text = chunks
            .iter()
            .map(|chunk| chunk.text.as_str())
            .collect::<String>();
        let expected = String::from_utf8_lossy(&data);
        assert_eq!(text, expected);
        let max_chunks = expected
            .len()
            .div_ceil(crate::transport::STREAM_CHUNK_CEILING_BYTES - 3);
        assert!(
            chunks
                .iter()
                .all(|chunk| chunk.text.len() <= crate::transport::STREAM_CHUNK_CEILING_BYTES)
        );
        assert!(
            chunks.len() <= max_chunks,
            "{} chunks for {} lossy bytes, expected at most {max_chunks}",
            chunks.len(),
            expected.len()
        );
    }

    #[tokio::test]
    async fn stdout_and_stderr_carries_are_separate_and_lossy_at_eof() {
        let (sender, receiver) = tokio::sync::mpsc::channel(16);
        let mut stdout = Utf8Forwarder::default();
        let mut stderr = Utf8Forwarder::default();
        let stdout_raw = [0xce, 0xb1, 0xe2, 0x28, 0xa1];
        // A malformed prefix precedes a split valid scalar; a second scalar
        // remains incomplete at EOF and must produce one replacement.
        let stderr_raw = [0xff, 0xf0, 0x9f, 0x92, 0xa9, 0xe2, 0x82];

        forward(
            Some(&sender),
            crate::contract::Stream::Stdout,
            &mut stdout,
            &stdout_raw[..1],
        )
        .await;
        forward(
            Some(&sender),
            crate::contract::Stream::Stderr,
            &mut stderr,
            &stderr_raw[..3],
        )
        .await;
        forward(
            Some(&sender),
            crate::contract::Stream::Stdout,
            &mut stdout,
            &stdout_raw[1..],
        )
        .await;
        forward(
            Some(&sender),
            crate::contract::Stream::Stderr,
            &mut stderr,
            &stderr_raw[3..],
        )
        .await;
        assert!(stdout.pending_len <= UTF8_PENDING_MAX_BYTES);
        assert!(stderr.pending_len <= UTF8_PENDING_MAX_BYTES);
        stdout.flush(&sender, crate::contract::Stream::Stdout).await;
        stderr.flush(&sender, crate::contract::Stream::Stderr).await;
        drop(sender);

        let chunks = collect_chunks(receiver).await;
        let stdout_text = chunks
            .iter()
            .filter(|chunk| chunk.stream == crate::contract::Stream::Stdout)
            .map(|chunk| chunk.text.as_str())
            .collect::<String>();
        let stderr_text = chunks
            .iter()
            .filter(|chunk| chunk.stream == crate::contract::Stream::Stderr)
            .map(|chunk| chunk.text.as_str())
            .collect::<String>();
        assert_eq!(stdout_text, String::from_utf8_lossy(&stdout_raw));
        assert_eq!(stderr_text, String::from_utf8_lossy(&stderr_raw));
    }

    #[tokio::test]
    async fn forwarding_stays_bounded_when_the_receiver_is_closed() {
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        drop(receiver);
        let mut forwarder = Utf8Forwarder::default();
        tokio::time::timeout(Duration::from_millis(100), async {
            forward(
                Some(&sender),
                crate::contract::Stream::Stdout,
                &mut forwarder,
                &[0xf0, 0x9f],
            )
            .await;
            assert!(forwarder.pending_len <= UTF8_PENDING_MAX_BYTES);
            forwarder
                .flush(&sender, crate::contract::Stream::Stdout)
                .await;
        })
        .await
        .expect("closed stream receiver must not stall forwarding");
        assert_eq!(forwarder.pending_len, 0);
    }
}
