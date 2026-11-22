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

use russh::client::{Handle, Handler, Msg};
use russh::keys::{PrivateKeyWithHashAlg, PublicKeyOrCertificate};
use russh::{Channel, ChannelMsg, Disconnect, client};

use crate::capability::Capabilities;
use crate::contract::Stream;
use crate::inventory::Host;
use crate::render::WireCommand;
use crate::transport::{BoxFuture, Chunk, ExecOutcome, Transport, TransportError};
use crate::{capability, paths, transport};
use russh::keys;
#[cfg(unix)]
use russh::keys::agent::AgentIdentity;
#[cfg(unix)]
use russh::keys::agent::client::AgentClient;
use russh::keys::known_hosts;
use std::ffi::OsStr;
use std::fmt::{Debug, Formatter};
use std::fs::{File, ReadDir};
use std::io::ErrorKind;
use std::sync::PoisonError;
use std::{env, fmt, fs, mem, path, str, sync as std_sync};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::{sync, time};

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
        fs::read_to_string(format!("/sys/class/net/{zone}/ifindex"))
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

/// Records an unsupported `Match` block that may change this target's
/// connection settings.
fn note_unsupported_match(block: &MatchBlock, match_name: &str, unresolved: &mut Vec<String>) {
    if block.affects_connection && match_may_apply(block, match_name) {
        unresolved.extend(block.unresolved.iter().cloned());
        unresolved.push(format!(
            "unsupported Match condition at {}:{} ({}) affects connection settings",
            block.source.path.display(),
            block.source.line,
            block.description
        ));
    }
}

/// Records a `ProxyCommand` or chained `ProxyJump` that control traffic
/// cannot follow.
fn note_unsupported_routes(
    proxy_command: Option<&ProxyCommand>,
    proxy_jump: Option<&str>,
    unresolved: &mut Vec<String>,
) {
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
    if let Some(spec) = proxy_jump.filter(|spec| spec.contains(',')) {
        unresolved.push(format!(
            "chained ProxyJump {spec:?} is not supported for spacedeck control traffic; \
             only one bastion hop"
        ));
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
        let base = env::current_dir().unwrap_or_default();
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
        match fs::metadata(path) {
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {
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
        match fs::metadata(path) {
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {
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
        unresolved.extend(self.include_failures());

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
                        note_unsupported_match(block, match_name, &mut unresolved);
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
        note_unsupported_routes(proxy_command, proxy_jump.as_deref(), &mut unresolved);

        ResolvedTarget {
            hostname: hostname.unwrap_or_else(|| alias.to_owned()),
            user: user.unwrap_or_else(|| default_user.to_owned()),
            port: port.unwrap_or(22),
            identity_files: identity_files.iter().map(|p| expand_tilde(p)).collect(),
            proxy_jump: proxy_jump.as_deref().and_then(JumpSpec::parse),
            unresolved,
        }
    }

    /// The include failures among the retained diagnostics, as unresolved
    /// conditions.
    fn include_failures(&self) -> impl Iterator<Item = String> + '_ {
        self.diagnostics
            .iter()
            .filter_map(|diagnostic| match diagnostic {
                SshConfigDiagnostic::Include(error) => Some(error.to_string()),
                SshConfigDiagnostic::Malformed { .. }
                | SshConfigDiagnostic::UnsupportedMatch { .. } => None,
            })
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
    let metadata = fs::metadata(path).map_err(|error| SshConfigError::Io {
        path: path.to_owned(),
        message: error.to_string(),
    })?;
    if !metadata.is_file() {
        return Err(SshConfigError::Io {
            path: path.to_owned(),
            message: "included path is not a regular file".to_owned(),
        });
    }
    let file = File::open(path).map_err(|error| SshConfigError::Io {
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
    fs::canonicalize(path).map_err(|error| SshConfigError::Io {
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
    let mut tokenizer = LineTokenizer::default();
    for character in raw.chars() {
        if !tokenizer.push(character) {
            break;
        }
    }
    tokenizer.finish()
}

/// Word-splitting state for one `ssh_config` line.
#[derive(Default)]
struct LineTokenizer {
    tokens: Vec<String>,
    current: String,
    quote: Option<char>,
    escaped: bool,
    // Keep token presence separate from its byte content. An empty quoted
    // value (`User ""`) is still an argument and must not turn into a
    // missing-value diagnostic.
    token_started: bool,
}

impl LineTokenizer {
    /// Consumes one character; `false` when the rest of the line is a comment.
    fn push(&mut self, character: char) -> bool {
        if self.escaped {
            self.current.push(character);
            self.escaped = false;
            self.token_started = true;
            return true;
        }
        if let Some(delimiter) = self.quote {
            self.push_quoted(character, delimiter);
            return true;
        }
        self.push_unquoted(character)
    }

    /// Consumes one character inside a quoted span.
    fn push_quoted(&mut self, character: char, delimiter: char) {
        match character {
            '\\' => self.escaped = true,
            c if c == delimiter => self.quote = None,
            c => self.current.push(c),
        }
        self.token_started = true;
    }

    /// Consumes one character outside quotes; `false` at a comment.
    fn push_unquoted(&mut self, character: char) -> bool {
        match character {
            '\\' => {
                self.escaped = true;
                self.token_started = true;
            }
            '\'' | '"' => {
                self.quote = Some(character);
                self.token_started = true;
            }
            '#' if !self.token_started => return false,
            '#' if self.current.is_empty() => return false,
            c if c.is_whitespace() || c == '=' => {
                if self.token_started {
                    self.tokens.push(mem::take(&mut self.current));
                }
                self.token_started = false;
            }
            c => {
                self.current.push(c);
                self.token_started = true;
            }
        }
        true
    }

    /// The line's tokens, or why its quoting is incomplete.
    fn finish(mut self) -> Result<Vec<String>, String> {
        if self.escaped {
            return Err("a trailing backslash has no escaped character".to_owned());
        }
        if let Some(delimiter) = self.quote {
            return Err(format!("unterminated {delimiter:?} quote"));
        }
        if self.token_started {
            self.tokens.push(self.current);
        }
        Ok(self.tokens)
    }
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
        match fs::metadata(&path) {
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {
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
    if pattern == "~"
        && let Some(home) = home_dir()
    {
        return home;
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
        PathBuf::from(path::MAIN_SEPARATOR.to_string())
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
                candidates = expand_glob_normal(candidates, part, path, max_matches)?;
            }
        }
        if candidates.is_empty() {
            break;
        }
    }
    candidates.sort_by(|a, b| a.to_string_lossy().cmp(&b.to_string_lossy()));
    Ok(candidates)
}

/// Expands a wildcard component or appends its literal spelling to each path.
fn expand_glob_normal(
    mut candidates: Vec<PathBuf>,
    part: &OsStr,
    path: &Path,
    max_matches: usize,
) -> Result<Vec<PathBuf>, SshConfigError> {
    let part = part.to_string_lossy();
    if part
        .chars()
        .any(|character| matches!(character, '*' | '?' | '['))
    {
        candidates = expand_glob_component(candidates, &part, path, max_matches)?;
    } else {
        for candidate in &mut candidates {
            candidate.push(part.as_ref());
        }
    }
    Ok(candidates)
}

/// Expands one wildcard component across the current directory candidates.
fn expand_glob_component(
    candidates: Vec<PathBuf>,
    part: &str,
    path: &Path,
    max_matches: usize,
) -> Result<Vec<PathBuf>, SshConfigError> {
    let mut next = Vec::new();
    for candidate in candidates {
        let Some((directory, entries)) = glob_read_directory(&candidate)? else {
            continue;
        };
        append_glob_matches(&mut next, entries, &directory, part, path, max_matches)?;
    }
    next.sort_by(|a, b| a.to_string_lossy().cmp(&b.to_string_lossy()));
    Ok(next)
}

/// Appends matching names from one directory within the shared expansion limit.
fn append_glob_matches(
    next: &mut Vec<PathBuf>,
    entries: ReadDir,
    directory: &Path,
    part: &str,
    path: &Path,
    max_matches: usize,
) -> Result<(), SshConfigError> {
    for entry in entries {
        let entry = entry.map_err(|error| SshConfigError::Io {
            path: directory.to_owned(),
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
        if glob_matches(part, &name) {
            if next.len() >= max_matches {
                return Err(SshConfigError::IncludeFileLimit {
                    path: path.to_owned(),
                    limit: SSH_INCLUDE_MAX_FILES,
                });
            }
            next.push(entry.path());
        }
    }
    Ok(())
}

/// Reads a glob directory, treating a vanished or non-directory path as empty.
fn glob_read_directory(candidate: &Path) -> Result<Option<(PathBuf, ReadDir)>, SshConfigError> {
    let directory = glob_directory(candidate);
    match fs::read_dir(&directory) {
        Ok(entries) => Ok(Some((directory, entries))),
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            // A missing wildcard directory has no
            // matches. Permission and other I/O errors
            // remain visible below.
            Ok(None)
        }
        Err(error) => Err(SshConfigError::Io {
            path: directory,
            message: error.to_string(),
        }),
    }
}

/// Interprets an empty relative candidate as the current working directory.
fn glob_directory(candidate: &Path) -> PathBuf {
    if candidate.as_os_str().is_empty() {
        Path::new(".").to_owned()
    } else {
        candidate.to_owned()
    }
}

fn expand_tilde(path: &str) -> PathBuf {
    if let Some(rest) = path.strip_prefix("~/")
        && let Some(home) = home_dir()
    {
        return home.join(rest);
    }
    PathBuf::from(path)
}

/// `$HOME` under the base-directory rule: unset, empty or relative has no
/// answer, because rooting `~` there would read files from whatever directory
/// spacedeck was started in.
fn home_dir() -> Option<PathBuf> {
    paths::home()
}

/// The client configuration file spacedeck resolves aliases from.
///
/// Rooted at `$HOME`, which is what spacedeck reads everywhere else. OpenSSH
/// roots the same path at the *passwd* home instead, so on a machine where the
/// two differ this file and the one `ssh` reads are not the same file — and
/// `sync` is the one verb that goes through `ssh` rather than through this
/// parser (the stated exception). Public so a diagnostic can name the file
/// rather than say "your ssh config" and leave the reader to guess which one.
///
/// `None` when `$HOME` is not an absolute path: there is then no user
/// configuration, never one relative to the working directory.
#[must_use]
pub fn user_config_path() -> Option<PathBuf> {
    home_dir().map(|home| home.join(".ssh/config"))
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
type SessionCell = Arc<sync::Mutex<Option<Session>>>;

/// Empties `cell` only while it still holds `failed`, so a late failure cannot
/// evict the session a concurrent retry has just put there.
async fn clear_if_current<T>(cell: &sync::Mutex<Option<Arc<T>>>, failed: &Arc<T>) {
    let mut guard = cell.lock().await;
    if guard
        .as_ref()
        .is_some_and(|current| Arc::ptr_eq(current, failed))
    {
        *guard = None;
    }
}

/// Empties `cell` to make the next exec reconnect, unless a session was stored
/// while this call waited for the cell.
///
/// The cell is locked across a connect. A forget that arrives during one
/// waits for it, and the session that connect stores is newer than the wish
/// to forget: dropping it bought nothing but a second handshake. `stores`
/// reads how many sessions have been stored in this cell.
async fn clear_unless_restored<T>(cell: &sync::Mutex<Option<T>>, stores: impl Fn() -> u64) {
    let seen = stores();
    let mut guard = cell.lock().await;
    if stores() == seen {
        *guard = None;
    }
}

/// One resolved target's capability probe, shared by concurrent operations.
///
/// The cell makes first contact single-flight: a fan-out that starts several
/// operations for one endpoint does not launch one full probe per operation.
/// Failed probes are not stored, so a transient unreachable result does not
/// make a recovered host look permanently unsupported.
type CapabilityCell = Arc<sync::Mutex<Option<Capabilities>>>;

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
async fn recall(memo: &sync::Mutex<HashMap<String, Timeout>>, key: &str) -> Option<TransportError> {
    let map = memo.lock().await;
    map.get(key)
        .filter(|seen| seen.at.elapsed() < seen.cost * 3)
        .map(|seen| seen.error.clone())
}

/// Remembers `failure` against `key`, if waiting for it is what it cost.
async fn record(
    memo: &sync::Mutex<HashMap<String, Timeout>>,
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
    sessions: sync::Mutex<HashMap<String, SessionCell>>,
    jump_sessions: sync::Mutex<HashMap<String, SessionCell>>,
    /// How many sessions each host's cell in `sessions` has been given, so a
    /// forget can tell that one arrived while it waited for the cell.
    session_stores: std_sync::Mutex<HashMap<String, u64>>,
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
    unreachable: sync::Mutex<HashMap<String, Timeout>>,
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
    unreachable_jumps: sync::Mutex<HashMap<String, Timeout>>,
    /// Capability probes keyed by resolved target identity, not inventory alias.
    capabilities: sync::Mutex<HashMap<String, CapabilityCell>>,
}

impl Debug for SshTransport {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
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
            sessions: sync::Mutex::new(HashMap::new()),
            jump_sessions: sync::Mutex::new(HashMap::new()),
            session_stores: std_sync::Mutex::new(HashMap::new()),
            connections_opened: AtomicUsize::new(0),
            unreachable: sync::Mutex::new(HashMap::new()),
            unreachable_jumps: sync::Mutex::new(HashMap::new()),
            capabilities: sync::Mutex::new(HashMap::new()),
        }
    }

    /// Builds a transport reading the user's `~/.ssh/config`.
    #[must_use]
    pub fn from_user_config(default_user: String) -> Self {
        let config = user_config_path()
            .map(|path| SshConfigFile::load(&path))
            .unwrap_or_default();
        Self::new(config, default_user)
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
                *self
                    .session_stores
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .entry(host.name.clone())
                    .or_default() += 1;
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

    /// Drops a host's pooled session, so the next exec reconnects. A session
    /// that a reconnect stores while this call waits for it is kept.
    pub(crate) async fn forget(&self, host: &str) {
        let cell = {
            let map = self.sessions.lock().await;
            map.get(host).cloned()
        };
        if let Some(cell) = cell {
            clear_unless_restored(&cell, || {
                self.session_stores
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get(host)
                    .copied()
                    .unwrap_or(0)
            })
            .await;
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

        let channel = self
            .open_bastion_channel(&bastion, target, label, jump)
            .await?;
        let mut session = self
            .handshake_through_bastion(channel, target, label, jump)
            .await?;

        self.authenticate_through_bastion(&mut session, target, label, jump)
            .await?;
        self.connections_opened.fetch_add(1, Ordering::Relaxed);
        Ok(session)
    }

    /// Authenticates to the tunnelled target under the handshake timeout.
    async fn authenticate_through_bastion(
        &self,
        session: &mut Handle<KeyVerifier>,
        target: &ResolvedTarget,
        label: &str,
        jump: &JumpSpec,
    ) -> Result<(), ConnectFailure> {
        match time::timeout(self.handshake_timeout, authenticate(session, target, label)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(error.into()),
            Err(_) => Err(ConnectFailure::timed_out(TransportError::Unreachable {
                host: label.to_owned(),
                message: format!(
                    "through bastion {}, then authentication did not finish within {} ms",
                    jump.host,
                    self.handshake_timeout.as_millis()
                ),
            })),
        }
    }

    /// Opens the direct TCP channel to the resolved target on the shared bastion.
    async fn open_bastion_channel(
        &self,
        bastion: &Session,
        target: &ResolvedTarget,
        label: &str,
        jump: &JumpSpec,
    ) -> Result<Channel<Msg>, ConnectFailure> {
        // A direct-tcpip channel on the bastion is the transport for the real
        // session: the target's SSH handshake happens inside it, so the bastion
        // never sees the credentials used on the far side.
        match time::timeout(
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
            Ok(Ok(channel)) => Ok(channel),
            Ok(Err(error)) => Err(TransportError::Unreachable {
                host: label.to_owned(),
                message: format!("bastion {} could not reach it: {error}", jump.host),
            }
            .into()),
            Err(_) => Err(ConnectFailure::timed_out(TransportError::Unreachable {
                host: label.to_owned(),
                message: format!(
                    "bastion {} did not open {} within {} ms",
                    jump.host,
                    host_port(&target.hostname, target.port),
                    self.connect_timeout.as_millis()
                ),
            })),
        }
    }

    /// Negotiates SSH to the target inside the established bastion channel.
    async fn handshake_through_bastion(
        &self,
        channel: Channel<Msg>,
        target: &ResolvedTarget,
        label: &str,
        jump: &JumpSpec,
    ) -> Result<Handle<KeyVerifier>, ConnectFailure> {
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
        match time::timeout(self.handshake_timeout, connecting).await {
            Ok(Ok(s)) => Ok(s),
            Ok(Err(e)) => Err(TransportError::Unreachable {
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
            .into()),
            Err(_) => Err(ConnectFailure::timed_out(TransportError::Unreachable {
                host: label.to_owned(),
                message: format!(
                    "reached through bastion {}, then did not finish the SSH \
                         handshake within {} ms",
                    jump.host,
                    self.handshake_timeout.as_millis()
                ),
            })),
        }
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
    ) -> Result<Handle<KeyVerifier>, ConnectFailure> {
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
        let stream = self.dial_direct(target, label).await?;
        let mut session = self
            .handshake_direct(target, label, stream, verifier, &verdict)
            .await?;
        self.authenticate_within_timeout(&mut session, target, label)
            .await?;
        self.connections_opened.fetch_add(1, Ordering::Relaxed);
        Ok(session)
    }

    /// Dials the target's TCP port under the connect timeout.
    async fn dial_direct(
        &self,
        target: &ResolvedTarget,
        label: &str,
    ) -> Result<TcpStream, ConnectFailure> {
        // An IPv6 literal is dialled as the socket address it already is:
        // the resolver does not understand a `%zone`, and a link-local
        // address without its scope id is unroutable.
        let literal = literal_socket_address(&target.hostname, target.port).map_err(|message| {
            ConnectFailure::from(TransportError::Unreachable {
                host: label.to_owned(),
                message,
            })
        })?;
        let dial = async {
            match literal {
                Some(address) => TcpStream::connect(address).await,
                None => TcpStream::connect((strip_brackets(&target.hostname), target.port)).await,
            }
        };
        let stream = match time::timeout(self.connect_timeout, dial).await {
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
        self.apply_nodelay(&stream, label);
        Ok(stream)
    }

    /// Disables Nagle on a dialled stream when the client config asks for it.
    fn apply_nodelay(&self, stream: &TcpStream, label: &str) {
        if self.config.nodelay
            && let Err(e) = stream.set_nodelay(true)
        {
            tracing::warn!("{label}: set_nodelay failed: {e}");
        }
    }

    /// Runs the SSH handshake on a dialled stream under the handshake timeout.
    async fn handshake_direct(
        &self,
        target: &ResolvedTarget,
        label: &str,
        stream: TcpStream,
        verifier: KeyVerifier,
        verdict: &AtomicU8,
    ) -> Result<Handle<KeyVerifier>, ConnectFailure> {
        let connecting = client::connect_stream(Arc::clone(&self.config), stream, verifier);
        match time::timeout(self.handshake_timeout, connecting).await {
            Ok(Ok(s)) => Ok(s),
            Ok(Err(e)) => Err(TransportError::Unreachable {
                host: label.to_owned(),
                message: describe_failure(
                    &e,
                    verdict,
                    label,
                    strip_brackets(&target.hostname),
                    target.port,
                    None,
                ),
            }
            .into()),
            Err(_) => Err(ConnectFailure::timed_out(TransportError::Unreachable {
                host: label.to_owned(),
                message: format!(
                    "answered, then did not finish the SSH handshake within {} ms",
                    self.handshake_timeout.as_millis()
                ),
            })),
        }
    }

    /// Authenticates a handshaken session under the handshake timeout.
    async fn authenticate_within_timeout(
        &self,
        session: &mut Handle<KeyVerifier>,
        target: &ResolvedTarget,
        label: &str,
    ) -> Result<(), ConnectFailure> {
        match time::timeout(self.handshake_timeout, authenticate(session, target, label)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(error.into()),
            Err(_) => Err(ConnectFailure::timed_out(TransportError::Unreachable {
                host: label.to_owned(),
                message: format!(
                    "SSH authentication did not finish within {} ms",
                    self.handshake_timeout.as_millis()
                ),
            })),
        }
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
    env::var_os("HOME").map_or_else(
        || "the user's known_hosts file ($HOME is not set)".to_owned(),
        |home| {
            Path::new(&home)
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
        let answer = match keys::check_known_hosts(&self.host, self.port, key) {
            Ok(true) => KnownHostsAnswer::Match,
            Ok(false) => KnownHostsAnswer::Unknown,
            // A key that changed is the only thing this call reports as an
            // error, and it is the one answer no policy may override.
            Err(_) => KnownHostsAnswer::Changed,
        };
        let (accept, verdict) = decide_host_key(answer, self.policy, || {
            known_hosts::learn_known_hosts(&self.host, self.port, key).is_ok()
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
        _wire: &'a WireCommand,
    ) -> BoxFuture<'a, Result<WireCommand, TransportError>> {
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
                capability::check_identity(host, capabilities)?;
                return capabilities.wire_command_if_supported().ok_or_else(|| {
                    TransportError::ExecFailed {
                        host: host.name.clone(),
                        message: "the host has no supported base64 decoder".to_owned(),
                    }
                });
            }

            let capabilities = capability::probe(self, host).await?;
            let wire = capabilities.wire_command_if_supported();
            let identity = capability::check_identity(host, &capabilities);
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
        self.exec_with_limit(host, command, stdin, transport::OUTPUT_CEILING_BYTES)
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
        chunks: mpsc::Sender<Chunk>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.exec_streaming_with_limit(
            host,
            command,
            stdin,
            chunks,
            transport::OUTPUT_CEILING_BYTES,
        )
    }

    fn exec_streaming_with_limit<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        chunks: mpsc::Sender<Chunk>,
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
        chunks: Option<&mpsc::Sender<Chunk>>,
        max_bytes: usize,
    ) -> Result<ExecOutcome, TransportError> {
        let session = self.session(host).await?;

        let mut channel = self.open_exec_channel(host, &session).await?;
        channel
            .exec(true, command)
            .await
            .map_err(|e| TransportError::ExecFailed {
                host: host.name.clone(),
                message: e.to_string(),
            })?;

        Self::send_exec_stdin(host, &channel, stdin).await?;
        Ok(Self::read_exec_output(&mut channel, chunks, max_bytes).await)
    }

    /// Opens an exec channel, evicting the failed session before a retry.
    async fn open_exec_channel(
        &self,
        host: &Host,
        session: &Session,
    ) -> Result<Channel<Msg>, TransportError> {
        match session.channel_open_session().await {
            Ok(channel) => Ok(channel),
            Err(e) => {
                // Drop this session so the caller's one retry reconnects, but
                // only while the pool still holds it: concurrent failures on
                // one stale session must not each evict the session the first
                // retry has just reconnected.
                self.forget_session(&host.name, session).await;
                Err(TransportError::ChannelOpenFailed {
                    host: host.name.clone(),
                    message: e.to_string(),
                })
            }
        }
    }

    /// Sends the payload on stdin and closes the command's input.
    async fn send_exec_stdin(
        host: &Host,
        channel: &Channel<Msg>,
        stdin: Option<&[u8]>,
    ) -> Result<(), TransportError> {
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
            })
    }

    /// Reads command output and forwards each stream while retaining a bounded result.
    async fn read_exec_output(
        channel: &mut Channel<Msg>,
        chunks: Option<&mpsc::Sender<Chunk>>,
        max_bytes: usize,
    ) -> ExecOutcome {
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
                    forward(chunks, Stream::Stdout, &mut stdout_forwarder, data).await;
                }
                ChannelMsg::ExtendedData { ref data, ext } => {
                    // ext 1 is stderr; anything else is not something this
                    // client asked for.
                    if ext == 1 {
                        truncated |= keep_bounded_to(&mut stderr, data, max_bytes);
                        forward(chunks, Stream::Stderr, &mut stderr_forwarder, data).await;
                    }
                }
                ChannelMsg::ExitStatus { exit_status } => {
                    exit = i32::try_from(exit_status).ok();
                }
                _ => {}
            }
        }
        if let Some(chunks) = chunks {
            stdout_forwarder.flush(chunks, Stream::Stdout).await;
            stderr_forwarder.flush(chunks, Stream::Stderr).await;
        }

        // Keep the raw cap occupied until EOF. Below the cap SSH retains its
        // existing lossy decoding policy; at the cap no replacement character
        // may stand in for a scalar whose remaining bytes were discarded.
        truncated |= finalize_exec_output(&mut stdout, max_bytes);
        truncated |= finalize_exec_output(&mut stderr, max_bytes);
        ExecOutcome {
            exit,
            stdout: transport::utf8_lossy_owned(stdout),
            stderr: transport::utf8_lossy_owned(stderr),
            truncated,
        }
    }
}

/// Finalizes retained output only when it reached the raw byte limit.
fn finalize_exec_output(output: &mut Vec<u8>, max_bytes: usize) -> bool {
    output.len() == max_bytes && transport::finalize_bounded_bytes(output)
}

/// Appends what fits under the ceiling, and reports whether anything did not.
///
/// The shared transport helper retains the original raw prefix, including a
/// pending scalar split across packets. Finalization removes its capped invalid
/// suffix only at EOF, so discarded bytes never reopen retention capacity.
#[cfg(test)]
fn keep_bounded(buffer: &mut Vec<u8>, data: &[u8]) -> bool {
    keep_bounded_to(buffer, data, transport::OUTPUT_CEILING_BYTES)
}

fn keep_bounded_to(buffer: &mut Vec<u8>, data: &[u8], max_bytes: usize) -> bool {
    transport::retain_bounded_bytes(buffer, data, max_bytes)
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
    async fn push(&mut self, chunks: &mpsc::Sender<Chunk>, stream: Stream, data: &[u8]) {
        for piece in data.chunks(transport::STREAM_CHUNK_CEILING_BYTES) {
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

    async fn decode(&mut self, chunks: &mpsc::Sender<Chunk>, stream: Stream, data: &[u8]) {
        let mut scan = 0;
        let complete_len = loop {
            match str::from_utf8(&data[scan..]) {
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
        transport::send_bounded_chunks(chunks, stream, text.as_ref()).await;

        let pending = &data[complete_len..];
        if !pending.is_empty() {
            // An incomplete scalar may become valid in the next packet.
            // Utf8Error guarantees this suffix is at most three bytes.
            debug_assert!(pending.len() <= UTF8_PENDING_MAX_BYTES);
            self.pending[..pending.len()].copy_from_slice(pending);
            self.pending_len = pending.len();
        }
    }

    async fn flush(&mut self, chunks: &mpsc::Sender<Chunk>, stream: Stream) {
        if self.pending_len == 0 {
            return;
        }
        let text = String::from_utf8_lossy(&self.pending[..self.pending_len]);
        transport::send_bounded_chunks(chunks, stream, text.as_ref()).await;
        self.pending_len = 0;
    }
}

/// Decodes one channel chunk with bounded carry and hands it to a listener.
async fn forward(
    chunks: Option<&mpsc::Sender<Chunk>>,
    stream: Stream,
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
    if authenticate_with_agent(session, target, &mut attempts).await {
        return Ok(());
    }

    let candidates: Vec<PathBuf> = if target.identity_files.is_empty() {
        default_identity_files()
    } else {
        target.identity_files.clone()
    };
    for path in candidates {
        if authenticate_with_key_file(session, target, &path, &mut attempts).await {
            return Ok(());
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

/// Tries every public key the agent holds; `true` once one is accepted.
#[cfg(unix)]
async fn authenticate_with_agent(
    session: &mut client::Handle<KeyVerifier>,
    target: &ResolvedTarget,
    attempts: &mut Vec<String>,
) -> bool {
    let Ok(mut agent) = AgentClient::connect_env().await else {
        return false;
    };
    let Ok(identities) = agent.request_identities().await else {
        return false;
    };
    for identity in identities {
        let AgentIdentity::PublicKey { key, .. } = &identity else {
            // Certificates need a configured authority; skip them
            // rather than pretending to evaluate one.
            continue;
        };
        let key = key.clone();
        match session
            .authenticate_publickey_with(target.user.clone(), key, None, &mut agent)
            .await
        {
            Ok(res) if res.success() => return true,
            Ok(_) => attempts.push("agent key rejected".to_owned()),
            Err(e) => attempts.push(format!("agent: {e}")),
        }
    }
    false
}

/// Tries one key file, when it exists; `true` once it is accepted.
async fn authenticate_with_key_file(
    session: &mut client::Handle<KeyVerifier>,
    target: &ResolvedTarget,
    path: &Path,
    attempts: &mut Vec<String>,
) -> bool {
    if !path.exists() {
        return false;
    }
    let Ok(key) = keys::load_secret_key(path, None) else {
        attempts.push(format!("{}: could not be loaded", path.display()));
        return false;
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
        Ok(res) if res.success() => true,
        Ok(_) => {
            attempts.push(format!("{}: rejected", path.display()));
            false
        }
        Err(e) => {
            attempts.push(format!("{}: {e}", path.display()));
            false
        }
    }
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
    context: Option<(SshConfigFile, String)>,
    entries: HashMap<String, ResolvedTarget>,
}

impl ResolutionCache {
    /// Resolves through the cache, invalidating aliases when the configuration
    /// or default login user changes.
    pub fn resolve(
        &mut self,
        config: &SshConfigFile,
        alias: &str,
        default_user: &str,
    ) -> ResolvedTarget {
        if self
            .context
            .as_ref()
            .is_none_or(|(known_config, known_user)| {
                known_config != config || known_user != default_user
            })
        {
            self.entries.clear();
            self.context = Some((config.clone(), default_user.to_owned()));
        }
        self.entries
            .entry(alias.to_owned())
            .or_insert_with(|| config.resolve(alias, default_user))
            .clone()
    }
}

#[cfg(test)]
#[path = "ssh/tests.rs"]
mod tests;
