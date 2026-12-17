//! Native russh transport and `~/.ssh/config` resolution.
//!
//! Resolves aliases, users, ports and keys without invoking `ssh`. One
//! `ProxyJump` hop uses a bastion `direct-tcpip` channel. Chained jumps are
//! refused rather than bypassed.
//!
//! A `ProxyCommand` is refused too, unless its program is one the operator
//! allowed under `[ssh] proxy_commands`. An allowed command is started
//! directly, never through a shell, and its standard input and output carry
//! the session. `CertificateFile` authenticates with an OpenSSH certificate,
//! and a server that presents a host certificate is checked against the
//! `@cert-authority` lines of the host's known-hosts files.
//!
//! Only side-effect-free `Match all` and `Match host` predicates are evaluated.
//! Connections are reused within one client process, without a daemon or
//! `ControlMaster` attachment.

mod host_ca;
mod proxy_command;

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::hash::Hash;
use std::io::{self, ErrorKind, Read, Seek, SeekFrom, Write};
use std::net::{Ipv6Addr, SocketAddr, SocketAddrV6};
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::task::{Context as TaskContext, Poll, Waker};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::sync::{bracket_ipv6, strip_brackets};

use russh::client::{Handle, Handler, Msg};
use russh::keys::ssh_key::certificate::CertType;
use russh::keys::{
    Algorithm, Certificate, EcdsaCurve, HashAlg, PrivateKey, PrivateKeyWithHashAlg,
    PublicKeyOrCertificate,
};
use russh::{Channel, ChannelMsg, ChannelStream, Disconnect, client};

use self::host_ca::{Authorities, CertificateRefusal};
use self::proxy_command::TokenValues;
use crate::capability::Capabilities;
use crate::contract::Stream;
use crate::inventory::{Host, NO_EXEC_TAG};
use crate::render::WireCommand;
use crate::transport::{BoxFuture, Chunk, ExecOutcome, Transport, TransportError};
use crate::{capability, paths, transport};
use futures::future;
use jiff::Timestamp;
use russh::keys;
#[cfg(unix)]
use russh::keys::agent::AgentIdentity;
#[cfg(unix)]
use russh::keys::agent::client::AgentClient;
#[cfg(unix)]
use rustix::fs::{FlockOperation, Mode, OFlags, flock, open as open_nonblocking};
#[cfg(unix)]
use rustix::io::Errno;
use std::ffi::{OsStr, OsString};
use std::fmt::{Debug, Formatter};
#[cfg(not(unix))]
use std::fs::OpenOptions;
use std::fs::{DirBuilder, File, ReadDir};
#[cfg(unix)]
use std::os::unix::fs::DirBuilderExt;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::sync::PoisonError;
#[cfg(unix)]
use std::thread;
use std::{env, fmt, fs, mem, path, str, sync as std_sync};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::{runtime, sync, task, time};

/// One `Host` block from an SSH configuration file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SshConfigEntry {
    /// The patterns this block applies to.
    pub patterns: Vec<String>,
    /// `HostName`, when set.
    pub hostname: Option<String>,
    /// `HostKeyAlias`, when set.
    pub host_key_alias: Option<String>,
    /// `User`, when set.
    pub user: Option<String>,
    /// `Port`, when set.
    pub port: Option<u16>,
    /// `IdentityFile` entries, in order.
    pub identity_files: Vec<String>,
    /// `CertificateFile` entries, in order.
    pub certificate_files: Vec<String>,
    /// `UserKnownHostsFile`, when set: its files in order, and none at all
    /// for the literal `none`.
    pub user_known_hosts_files: Option<Vec<String>>,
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
/// Retaining even `none` matters. OpenSSH treats `ProxyJump` and
/// `ProxyCommand` as one first-obtained slot, so a winning command that may
/// not run makes the alias unresolved rather than bypassing its tunnel.
/// Messages name the program and the line; the arguments are not echoed.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ProxyCommand {
    none: bool,
    /// The command's words before token expansion, or why it cannot be
    /// started without a shell.
    words: Result<Vec<String>, String>,
    source: Source,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParsedConnectTimeout {
    Seconds(u64),
    Zero,
}

impl ParsedConnectTimeout {
    fn as_duration(self) -> Option<Duration> {
        match self {
            Self::Seconds(secs) => Some(Duration::from_secs(secs)),
            Self::Zero => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum EnclosingCondition {
    Host(Arc<[String]>),
    Match { match_id: usize, unsupported: bool },
    Invalid,
}

impl EnclosingCondition {
    fn is_unsupported(&self) -> bool {
        matches!(
            self,
            Self::Match {
                unsupported: true,
                ..
            }
        )
    }
}

#[derive(Debug, Clone)]
enum MatchVerdict {
    Apply,
    Skip,
    Unsupported(Vec<String>),
}

enum EnclosingVerdict {
    Apply,
    Skip,
    Unsupported(Vec<String>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HostBlockKind {
    Explicit,
    Continuation,
    GlobalContinuation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct HostBlock {
    entry: SshConfigEntry,
    _source: Source,
    enclosing: Arc<[EnclosingCondition]>,
    affects_connection: bool,
    kind: HostBlockKind,
    unresolved: Vec<String>,
    proxy_command: Option<ProxyCommand>,
    proxy_command_first: bool,
    connect_timeout: Option<ParsedConnectTimeout>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum MatchCondition {
    All,
    Host(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MatchBlock {
    id: usize,
    conditions: Vec<MatchCondition>,
    host_patterns: Vec<Vec<String>>,
    unsupported: Option<String>,
    description: String,
    source: Source,
    enclosing: Arc<[EnclosingCondition]>,
    synthetic: bool,
    entry: SshConfigEntry,
    affects_connection: bool,
    unresolved: Vec<String>,
    proxy_command: Option<ProxyCommand>,
    proxy_command_first: bool,
    connect_timeout: Option<ParsedConnectTimeout>,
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
    match_count: usize,
    global_unresolved: Vec<String>,
    global_proxy_command: Option<ProxyCommand>,
    global_proxy_command_first: bool,
    global_connect_timeout: Option<ParsedConnectTimeout>,
}

/// Everything needed to open a connection to one host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedTarget {
    /// The name or address to connect to.
    pub hostname: String,
    /// `HostKeyAlias` for `known_hosts` lookup and host-certificate principal
    /// checks, when set.
    pub host_key_alias: Option<String>,
    /// The login user.
    pub user: String,
    /// The TCP port.
    pub port: u16,
    /// Candidate private key paths, in preference order.
    pub identity_files: Vec<PathBuf>,
    /// Whether `IdentityFile none` disabled default identity file discovery.
    pub identity_files_disabled: bool,
    /// OpenSSH certificates to authenticate with, in preference order. Each
    /// is used with the identity file that holds its private key.
    pub certificate_files: Vec<PathBuf>,
    /// The files `UserKnownHostsFile` names, when the configuration sets it.
    ///
    /// Their `@cert-authority` lines are the authorities a host certificate
    /// must be signed by. `None` leaves that to `~/.ssh/known_hosts`.
    pub user_known_hosts_files: Option<Vec<PathBuf>>,
    /// The bastion to reach this host through, if any.
    pub proxy_jump: Option<JumpSpec>,
    /// The argv of the `ProxyCommand` to reach this host through, if any.
    ///
    /// Set only for a command the caller granted: its program is an absolute
    /// path from the grant, and `%h`, `%p`, `%r`, `%n` and `%%` are already
    /// expanded. A command that was not granted is in [`Self::unresolved`]
    /// instead.
    pub proxy_command: Option<Vec<String>>,
    /// Per-host `ConnectTimeout` from `~/.ssh/config`, when set to a positive
    /// duration. Used only to tighten the transport's connect timeout.
    pub connect_timeout: Option<Duration>,
    /// Reasons this target is not safe to use without operator review.
    ///
    /// Unsupported `Match` conditions are included when they may affect this
    /// alias. A caller that opens a connection must refuse a non-empty list.
    pub unresolved: Vec<String>,
}

impl ResolvedTarget {
    fn verification_host_port(&self) -> (&str, u16) {
        match &self.host_key_alias {
            Some(alias) => (alias.as_str(), 22),
            None => (strip_brackets(&self.hostname), self.port),
        }
    }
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
        let (user, rest) = if let Some(uri) = first.strip_prefix("ssh://") {
            parse_ssh_uri_authority(uri).ok()?
        } else {
            match first.rsplit_once('@') {
                Some((u, r)) => (Some(u.to_owned()), r),
                None => (None, first),
            }
        };
        let (host, port) = split_host_port(rest);
        if host.is_empty() {
            return None;
        }
        Some(Self {
            host: host.to_owned(),
            user,
            port,
        })
    }
}

fn parse_ssh_uri_authority(uri: &str) -> Result<(Option<String>, &str), String> {
    if uri.contains('?') || uri.contains('#') {
        return Err("contains an unsupported URI query or fragment".to_owned());
    }
    let authority = match uri.split_once('/') {
        Some((authority, "")) => authority,
        Some(_) => return Err("contains an unsupported URI path".to_owned()),
        None => uri,
    };
    let (user, host_port) = match authority.rsplit_once('@') {
        Some((raw_user, host_port)) => {
            let raw_user = raw_user.split_once(';').map_or(raw_user, |(user, _)| user);
            if raw_user.is_empty() {
                return Err("has an empty URI username".to_owned());
            }
            (Some(percent_decode_uri_component(raw_user)?), host_port)
        }
        None => (None, authority),
    };
    Ok((user, host_port))
}

fn percent_decode_uri_component(value: &str) -> Result<String, String> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len() {
                return Err("has a malformed percent-escape".to_owned());
            }
            let hi = hex_nibble(bytes[index + 1])
                .ok_or_else(|| "has a malformed percent-escape".to_owned())?;
            let lo = hex_nibble(bytes[index + 2])
                .ok_or_else(|| "has a malformed percent-escape".to_owned())?;
            let decoded = (hi << 4) | lo;
            if decoded == 0 {
                return Err("contains a NUL byte in a percent-escape".to_owned());
            }
            out.push(decoded);
            index += 3;
        } else if bytes[index] == b'+' {
            out.push(b' ');
            index += 1;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).map_err(|_| "contains non-UTF-8 percent-encoded bytes".to_owned())
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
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
    let bare = host
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ':' | '%'));
    if port == 22 {
        if bare {
            host.to_owned()
        } else {
            format!("'{}'", host.replace('\'', "'\\''"))
        }
    } else if bare {
        format!("\"[{host}]:{port}\"")
    } else {
        format!("'[{}]:{port}'", host.replace('\'', "'\\''"))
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
fn unsupported_match_reason(source: &Source, description: &str) -> String {
    format!(
        "unsupported Match condition at {}:{} ({description}) affects connection settings",
        source.path.display(),
        source.line,
    )
}

fn evaluate_enclosing(
    enclosing: &[EnclosingCondition],
    alias: &str,
    match_verdicts: &[MatchVerdict],
) -> EnclosingVerdict {
    let mut unsupported_reasons = Vec::new();
    for condition in enclosing {
        match condition {
            EnclosingCondition::Invalid => return EnclosingVerdict::Skip,
            EnclosingCondition::Host(patterns) => {
                if !host_patterns_match(patterns, alias) {
                    return EnclosingVerdict::Skip;
                }
            }
            EnclosingCondition::Match { match_id, .. } => match match_verdicts.get(*match_id) {
                Some(MatchVerdict::Apply) => {}
                Some(MatchVerdict::Unsupported(reasons)) => {
                    unsupported_reasons.extend(reasons.iter().cloned());
                }
                Some(MatchVerdict::Skip) | None => return EnclosingVerdict::Skip,
            },
        }
    }
    if unsupported_reasons.is_empty() {
        EnclosingVerdict::Apply
    } else {
        EnclosingVerdict::Unsupported(unsupported_reasons)
    }
}

fn evaluate_match_block(
    block: &MatchBlock,
    alias: &str,
    match_name: &str,
    match_verdicts: &mut [MatchVerdict],
) -> MatchVerdict {
    if block.synthetic {
        return match_verdicts
            .get(block.id)
            .cloned()
            .unwrap_or(MatchVerdict::Skip);
    }
    let computed = match evaluate_enclosing(&block.enclosing, alias, match_verdicts) {
        EnclosingVerdict::Skip => MatchVerdict::Skip,
        EnclosingVerdict::Unsupported(mut reasons) => {
            if match_may_apply(block, match_name) {
                if block.unsupported.is_some() {
                    reasons.push(unsupported_match_reason(&block.source, &block.description));
                }
                MatchVerdict::Unsupported(reasons)
            } else {
                MatchVerdict::Skip
            }
        }
        EnclosingVerdict::Apply => {
            if block.unsupported.is_some() {
                if match_may_apply(block, match_name) {
                    MatchVerdict::Unsupported(vec![unsupported_match_reason(
                        &block.source,
                        &block.description,
                    )])
                } else {
                    MatchVerdict::Skip
                }
            } else if match_applies(block, match_name) {
                MatchVerdict::Apply
            } else {
                MatchVerdict::Skip
            }
        }
    };
    if let Some(slot) = match_verdicts.get_mut(block.id) {
        *slot = computed.clone();
    }
    computed
}

/// Records a chained `ProxyJump` that control traffic cannot follow.
fn note_unsupported_jump(proxy_jump: Option<&str>, unresolved: &mut Vec<String>) {
    let Some(spec) = proxy_jump
        .map(str::trim)
        .filter(|spec| !spec.is_empty() && !spec.eq_ignore_ascii_case("none"))
    else {
        return;
    };
    // Only one bastion hop is supported. Taking the first hop of a chain
    // alone would reach the target by a different route than the one the
    // configuration names, or reach it from somewhere it was not meant to
    // be reached from.
    if spec.contains(',') {
        unresolved.push(format!(
            "chained ProxyJump {spec:?} is not supported for spacedeck control traffic; \
             only one bastion hop"
        ));
        return;
    }
    if let Some(uri) = spec.strip_prefix("ssh://")
        && let Err(reason) = parse_ssh_uri_authority(uri)
    {
        unresolved.push(format!("ProxyJump {spec:?} {reason}"));
        return;
    }
    if has_invalid_jump_port(spec) {
        unresolved.push(format!("ProxyJump {spec:?} has an invalid port"));
    }
}

fn is_valid_ipv6_with_optional_zone(value: &str) -> bool {
    match value.split_once('%') {
        Some((ip, zone)) => is_zone_name(zone) && ip.parse::<Ipv6Addr>().is_ok(),
        None => value.parse::<Ipv6Addr>().is_ok(),
    }
}

fn has_invalid_jump_port(spec: &str) -> bool {
    let host_port = if let Some(uri) = spec.strip_prefix("ssh://") {
        let Ok((_, host_port)) = parse_ssh_uri_authority(uri) else {
            return true;
        };
        host_port
    } else {
        spec.rsplit_once('@').map_or(spec, |(_, host)| host)
    };
    let (host, explicit_port) = if let Some(inner) = host_port.strip_prefix('[') {
        let Some((bracketed, after)) = inner.split_once(']') else {
            return true;
        };
        if bracketed.contains(':') && !is_valid_ipv6_with_optional_zone(bracketed) {
            return true;
        }
        if after.is_empty() {
            (bracketed, None)
        } else {
            let Some(port) = after.strip_prefix(':') else {
                return true;
            };
            (bracketed, Some(port))
        }
    } else if host_port.matches(':').count() >= 2 {
        return !is_valid_ipv6_with_optional_zone(host_port);
    } else {
        match host_port.rsplit_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (host_port, None),
        }
    };
    host.is_empty()
        || explicit_port.is_some_and(|port| port.parse::<u16>().ok().filter(|&p| p > 0).is_none())
}

/// The argv of the `ProxyCommand` that reaches a target, when its program is
/// one of `granted`.
///
/// A command that applies and may not be started is recorded in `unresolved`
/// instead. Connecting directly would silently bypass whatever the command
/// tunnels through (a Teleport or Cloudflare Access proxy, a SOCKS hop), and
/// an inventory grant to reach a host does not grant running a program here.
fn granted_proxy_command(
    command: Option<&ProxyCommand>,
    granted: &[String],
    values: &TokenValues<'_>,
    unresolved: &mut Vec<String>,
) -> Option<Vec<String>> {
    let command = command.filter(|command| !command.none)?;
    let at = format!(
        "ProxyCommand at {}:{}",
        command.source.path.display(),
        command.source.line
    );
    let words = match &command.words {
        Ok(words) => words,
        Err(reason) => {
            unresolved.push(format!(
                "{at} cannot be started by spacedeck: {reason}; use ProxyJump for this host \
                 instead"
            ));
            return None;
        }
    };
    let program = words.first().map_or("", String::as_str);
    if program.contains('%') {
        unresolved.push(format!(
            "{at} names its program with a token; spacedeck starts only a program written out \
             as an absolute path and listed in proxy_commands under [ssh] in config.toml; use \
             ProxyJump for this host instead"
        ));
        return None;
    }
    if !Path::new(program).is_absolute() {
        unresolved.push(format!(
            "{at} runs {program:?}, which is not written as an absolute path; spacedeck never \
             searches PATH and starts a ProxyCommand only when its program is an absolute path \
             listed in proxy_commands under [ssh] in config.toml; use ProxyJump for this host \
             instead"
        ));
        return None;
    }
    if !granted.iter().any(|allowed| allowed == program) {
        unresolved.push(format!(
            "{at} runs {program}, which spacedeck may not start: reaching a host does not grant \
             running a program on this machine. To allow it, add {program:?} to proxy_commands \
             under [ssh] in config.toml; otherwise use ProxyJump for this host instead"
        ));
        return None;
    }
    match proxy_command::expand_tokens(words, values) {
        Ok(argv) => Some(argv),
        Err(reason) => {
            unresolved.push(format!(
                "{at} cannot be started by spacedeck: {reason}; use ProxyJump for this host \
                 instead"
            ));
            None
        }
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
    /// For inspection, not connections. Missing, unreadable, cyclic or
    /// over-bound includes are recorded in [`Self::diagnostics`], then loading
    /// continues. Connections should use [`Self::load_result`], which refuses.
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
    ///
    /// No `ProxyCommand` is granted: an alias one applies to is unresolved.
    /// See [`Self::resolve_granting`].
    #[must_use]
    pub fn resolve(&self, alias: &str, default_user: &str) -> ResolvedTarget {
        self.resolve_granting(alias, default_user, &[])
    }

    /// Resolves an alias as [`Self::resolve`] does, granting the programs in
    /// `proxy_commands` to a `ProxyCommand`.
    ///
    /// Each entry is an absolute program path, compared with the command's
    /// first word exactly as written. A granted command is returned in
    /// [`ResolvedTarget::proxy_command`] with its tokens expanded. Any other
    /// command leaves the alias unresolved, with the line to change and the
    /// path to grant.
    #[must_use]
    pub fn resolve_granting(
        &self,
        alias: &str,
        default_user: &str,
        proxy_commands: &[String],
    ) -> ResolvedTarget {
        self.resolve_with_overrides(alias, default_user, proxy_commands, None, None)
    }

    fn obtain(&self, alias: &str, unresolved: &mut Vec<String>) -> Obtained<'_> {
        self.obtain_with_first_entry(alias, unresolved).0
    }

    pub(crate) fn first_applicable_entry(&self, alias: &str) -> Option<&SshConfigEntry> {
        let mut ignored = Vec::new();
        self.obtain_with_first_entry(alias, &mut ignored).1
    }

    fn obtain_with_first_entry(
        &self,
        alias: &str,
        unresolved: &mut Vec<String>,
    ) -> (Obtained<'_>, Option<&SshConfigEntry>) {
        let mut obtained = Obtained::default();
        let mut first_entry = None;
        let mut match_verdicts = vec![MatchVerdict::Skip; self.match_count];
        obtained.apply(
            alias,
            &self.global,
            self.global_proxy_command.as_ref(),
            self.global_proxy_command_first,
            self.global_connect_timeout,
            unresolved,
        );
        for block in &self.blocks {
            // OpenSSH evaluates `Match host` against the target name
            // after any earlier HostName substitution. Keep the
            // alias only until a prior setting supplies that target
            // name; otherwise a conditional intended for `real` can
            // silently be skipped for `alias`.
            let match_name = obtained.hostname.as_deref().unwrap_or(alias);
            match block {
                ConfigBlock::Host(block) => {
                    if !host_patterns_match(&block.entry.patterns, alias) {
                        continue;
                    }
                    match evaluate_enclosing(&block.enclosing, alias, &match_verdicts) {
                        EnclosingVerdict::Skip => {}
                        EnclosingVerdict::Unsupported(reasons) => {
                            if block.affects_connection || !block.unresolved.is_empty() {
                                unresolved.extend(block.unresolved.iter().cloned());
                                unresolved.extend(reasons);
                            }
                        }
                        EnclosingVerdict::Apply => {
                            if first_entry.is_none()
                                && block.kind == HostBlockKind::Explicit
                                && block.entry.patterns.iter().any(|pattern| pattern == alias)
                            {
                                first_entry = Some(&block.entry);
                            }
                            unresolved.extend(block.unresolved.iter().cloned());
                            obtained.apply(
                                alias,
                                &block.entry,
                                block.proxy_command.as_ref(),
                                block.proxy_command_first,
                                block.connect_timeout,
                                unresolved,
                            );
                        }
                    }
                }
                ConfigBlock::Match(block) => {
                    let verdict =
                        evaluate_match_block(block, alias, match_name, &mut match_verdicts);
                    match verdict {
                        MatchVerdict::Skip => {}
                        MatchVerdict::Unsupported(reasons) => {
                            if block.affects_connection || !block.unresolved.is_empty() {
                                unresolved.extend(block.unresolved.iter().cloned());
                                unresolved.extend(reasons);
                            }
                        }
                        MatchVerdict::Apply => {
                            unresolved.extend(block.unresolved.iter().cloned());
                            obtained.apply(
                                alias,
                                &block.entry,
                                block.proxy_command.as_ref(),
                                block.proxy_command_first,
                                block.connect_timeout,
                                unresolved,
                            );
                        }
                    }
                }
            }
        }
        (obtained, first_entry)
    }

    pub(crate) fn effective_proxy_jump(&self, alias: &str) -> Option<String> {
        let mut ignored = Vec::new();
        self.obtain(alias, &mut ignored).proxy_jump
    }

    pub(crate) fn proxy_command_program(&self, alias: &str) -> Option<String> {
        let mut ignored = Vec::new();
        let obtained = self.obtain(alias, &mut ignored);
        let command = obtained.proxy_command.filter(|command| !command.none)?;
        let words = command.words.as_ref().ok()?;
        let program = words.first().map(String::as_str)?;
        if program.is_empty() || program.contains('%') || !Path::new(program).is_absolute() {
            return None;
        }
        Some(program.to_owned())
    }

    fn resolve_jump_target(
        &self,
        jump: &JumpSpec,
        default_user: &str,
        proxy_commands: &[String],
    ) -> Result<ResolvedTarget, String> {
        let target = self.resolve_with_overrides(
            &jump.host,
            default_user,
            proxy_commands,
            jump.user.as_deref(),
            jump.port,
        );
        if !target.unresolved.is_empty() {
            return Err(format!(
                "SSH configuration is unresolved: {}",
                target.unresolved.join("; ")
            ));
        }
        if target.proxy_jump.is_some() {
            return Err("chained ProxyJump is not supported; only one bastion hop".to_owned());
        }
        Ok(target)
    }

    /// Checks locally whether `alias` resolves cleanly and, when reached
    /// through a `ProxyCommand` (directly or via a `ProxyJump` bastion),
    /// whether its `CertificateFile` entries are currently usable.
    ///
    /// Performs no network I/O and starts no subprocess.
    ///
    /// # Errors
    ///
    /// Returns the first unresolved SSH configuration or unusable certificate
    /// problem that would prevent connecting.
    pub fn preflight_target(
        &self,
        alias: &str,
        default_user: &str,
        proxy_commands: &[String],
    ) -> Result<(), String> {
        self.preflight_target_at(alias, default_user, proxy_commands, unix_now())
    }

    pub(crate) fn preflight_target_at(
        &self,
        alias: &str,
        default_user: &str,
        proxy_commands: &[String],
        now: u64,
    ) -> Result<(), String> {
        let target = self.resolve_granting(alias, default_user, proxy_commands);
        if !target.unresolved.is_empty() {
            return Err(format!(
                "SSH configuration is unresolved: {}",
                target.unresolved.join("; ")
            ));
        }
        if target.proxy_command.is_some() {
            refuse_unusable_certificates(&target, now)?;
        } else if let Some(jump) = &target.proxy_jump {
            let bastion = self
                .resolve_jump_target(jump, default_user, proxy_commands)
                .map_err(|problem| format!("ProxyJump {}: {problem}", jump.host))?;
            if bastion.proxy_command.is_some() {
                refuse_unusable_certificates(&bastion, now)?;
                refuse_unusable_certificates(&target, now)?;
            }
        }
        Ok(())
    }

    pub(crate) fn proxy_command_certificate_problems(
        &self,
        config: &crate::Config,
        hosts: Option<&[Host]>,
        default_user: &str,
        now: u64,
    ) -> Vec<(PathBuf, String, Vec<String>)> {
        let owned;
        let selected: &[Host] = if let Some(hosts) = hosts {
            hosts
        } else {
            let Ok(inventory) = crate::Inventory::from_config(config) else {
                return Vec::new();
            };
            owned = inventory.hosts().to_vec();
            &owned
        };
        let mut grouped: BTreeMap<OsString, (PathBuf, String, Vec<String>)> = BTreeMap::new();
        for host in selected
            .iter()
            .filter(|host| !host.local && !host.is_no_exec())
        {
            let target =
                self.resolve_granting(&host.addr, default_user, &config.ssh.proxy_commands);
            let mut cert_paths: Vec<PathBuf> = Vec::new();
            if target.proxy_command.is_some() {
                cert_paths.extend(target.certificate_files.iter().cloned());
            } else if let Some(jump) = &target.proxy_jump
                && let Ok(bastion) =
                    self.resolve_jump_target(jump, default_user, &config.ssh.proxy_commands)
                && bastion.proxy_command.is_some()
            {
                cert_paths.extend(bastion.certificate_files.iter().cloned());
                cert_paths.extend(target.certificate_files.iter().cloned());
            }
            let mut seen_for_host = HashSet::new();
            for path in cert_paths {
                let raw_key = path.as_os_str().to_os_string();
                if !seen_for_host.insert(raw_key.clone()) {
                    continue;
                }
                if let Some(problem) = certificate_file_problem(&path, now) {
                    grouped
                        .entry(raw_key)
                        .or_insert_with(|| (path, problem, Vec::new()))
                        .2
                        .push(host.name.clone());
                }
            }
        }
        grouped.into_values().collect()
    }

    fn resolve_with_overrides(
        &self,
        alias: &str,
        default_user: &str,
        proxy_commands: &[String],
        user_override: Option<&str>,
        port_override: Option<u16>,
    ) -> ResolvedTarget {
        let mut unresolved: Vec<String> = self.global_unresolved.clone();
        unresolved.extend(self.include_failures());
        let obtained = self.obtain(alias, &mut unresolved);
        note_unsupported_jump(obtained.proxy_jump.as_deref(), &mut unresolved);

        let hostname = obtained.hostname.unwrap_or_else(|| alias.to_owned());
        let user = user_override
            .map(ToOwned::to_owned)
            .or(obtained.user)
            .unwrap_or_else(|| default_user.to_owned());
        let port = port_override.or(obtained.port).unwrap_or(22);
        let token_values = TokenValues {
            hostname: strip_brackets(&hostname),
            port,
            user: &user,
            alias,
        };
        let proxy_command = granted_proxy_command(
            obtained.proxy_command,
            proxy_commands,
            &token_values,
            &mut unresolved,
        );
        let mut identity_files = Vec::new();
        let mut saw_none_identity = false;
        for path in &obtained.identity_files {
            if path.eq_ignore_ascii_case("none") {
                saw_none_identity = true;
            } else {
                identity_files.push(expand_ssh_path(
                    "IdentityFile",
                    path,
                    &token_values,
                    &mut unresolved,
                ));
            }
        }
        let identity_files_disabled = saw_none_identity && identity_files.is_empty();
        let certificate_files = obtained
            .certificate_files
            .iter()
            .map(|path| expand_ssh_path("CertificateFile", path, &token_values, &mut unresolved))
            .collect();
        let user_known_hosts_files = obtained.user_known_hosts_files.as_deref().map(|paths| {
            paths
                .iter()
                .map(|path| {
                    expand_ssh_path("UserKnownHostsFile", path, &token_values, &mut unresolved)
                })
                .collect()
        });
        ResolvedTarget {
            hostname,
            host_key_alias: obtained.host_key_alias,
            user,
            port,
            identity_files,
            identity_files_disabled,
            certificate_files,
            user_known_hosts_files,
            proxy_jump: obtained.proxy_jump.as_deref().and_then(JumpSpec::parse),
            proxy_command,
            connect_timeout: obtained
                .connect_timeout
                .and_then(ParsedConnectTimeout::as_duration),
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
                ConfigBlock::Host(block)
                    if block.kind == HostBlockKind::Explicit
                        && !block
                            .enclosing
                            .iter()
                            .any(EnclosingCondition::is_unsupported) =>
                {
                    Some(block.entry.clone())
                }
                ConfigBlock::Host(_) | ConfigBlock::Match(_) => None,
            })
            .collect();
    }
}

enum ParsedOption {
    HostName(String),
    HostKeyAlias(Option<String>),
    User(String),
    Port(Option<u16>),
    ConnectTimeout(Option<ParsedConnectTimeout>),
    IdentityFile(String),
    CertificateFile(String),
    UserKnownHostsFile(Option<Vec<String>>),
    ProxyJump(Option<String>),
    ProxyCommand(Option<ProxyCommand>),
    Other,
}

struct ConfigParser {
    global: SshConfigEntry,
    blocks: Vec<ConfigBlock>,
    next_match_id: usize,
    diagnostics: Vec<SshConfigDiagnostic>,
    global_unresolved: Vec<String>,
    global_proxy_command: Option<ProxyCommand>,
    global_proxy_command_first: bool,
    global_connect_timeout: Option<ParsedConnectTimeout>,
    active: Option<usize>,
    active_invalid: bool,
    enclosing_stack: Vec<EnclosingCondition>,
    enclosing_snapshot: Arc<[EnclosingCondition]>,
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
            next_match_id: 0,
            diagnostics: Vec::new(),
            global_unresolved: Vec::new(),
            global_proxy_command: None,
            global_proxy_command_first: false,
            global_connect_timeout: None,
            active: None,
            active_invalid: false,
            enclosing_stack: Vec::new(),
            enclosing_snapshot: Arc::from([]),
            stack: Vec::new(),
            file_count: 0,
            total_bytes: 0,
            lenient: false,
        }
    }

    fn push_enclosing(&mut self, condition: EnclosingCondition) {
        self.enclosing_stack.push(condition);
        self.enclosing_snapshot = Arc::from(self.enclosing_stack.as_slice());
    }

    fn pop_enclosing(&mut self) {
        self.enclosing_stack.pop();
        self.enclosing_snapshot = Arc::from(self.enclosing_stack.as_slice());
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
            let source = Source {
                path: source_path.to_owned(),
                line: line_index + 1,
            };
            self.process_raw_line(raw, source, base_dir, true)?;
        }
        Ok(())
    }

    fn process_text_without_includes(&mut self, text: &str, source_path: &Path) {
        let base_dir = source_path.parent().unwrap_or(Path::new("."));
        for (line_index, raw) in text.lines().enumerate() {
            let source = Source {
                path: source_path.to_owned(),
                line: line_index + 1,
            };
            if let Err(error) = self.process_raw_line(raw, source, base_dir, false) {
                self.diagnostics.push(SshConfigDiagnostic::Include(error));
            }
        }
    }

    fn process_raw_line(
        &mut self,
        raw: &str,
        source: Source,
        base_dir: &Path,
        allow_includes: bool,
    ) -> Result<(), SshConfigError> {
        if let Some(keyword) = raw_keyword(raw)
            && matches!(
                keyword.as_str(),
                "connecttimeout" | "hostkeyalias" | "proxyjump" | "proxycommand"
            )
        {
            self.set_option(&keyword, &[String::new()], raw, &source);
            return Ok(());
        }
        let tokens = match tokenize_line(raw) {
            Ok(tokens) => tokens,
            Err(message) => {
                self.record_malformed(&source, &message);
                return Ok(());
            }
        };
        if !allow_includes
            && tokens
                .first()
                .is_some_and(|keyword| keyword.eq_ignore_ascii_case("include"))
        {
            self.record_malformed(
                &source,
                "Include requires a file path when parsing without expansion",
            );
            return Ok(());
        }
        self.process_tokens(&tokens, raw, source, base_dir)
    }

    /// Applies one directive. `raw` is its line as written, which a
    /// `ProxyCommand` is read from: its value is a command, not a list of
    /// `ssh_config` words.
    fn process_tokens(
        &mut self,
        tokens: &[String],
        raw: &str,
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
            _ => self.set_option(&keyword, values, raw, &source),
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
            enclosing: Arc::clone(&self.enclosing_snapshot),
            affects_connection: false,
            kind: HostBlockKind::Explicit,
            unresolved: Vec::new(),
            proxy_command: None,
            proxy_command_first: false,
            connect_timeout: None,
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
        let id = self.next_match_id;
        self.next_match_id += 1;
        let index = self.blocks.len();
        self.blocks.push(ConfigBlock::Match(MatchBlock {
            id,
            conditions,
            host_patterns,
            unsupported,
            description,
            source,
            enclosing: Arc::clone(&self.enclosing_snapshot),
            synthetic: false,
            entry: SshConfigEntry::default(),
            affects_connection: false,
            unresolved: Vec::new(),
            proxy_command: None,
            proxy_command_first: false,
            connect_timeout: None,
        }));
        self.active = Some(index);
        self.active_invalid = false;
    }

    fn active_enclosing_condition(&self) -> Option<EnclosingCondition> {
        if self.active_invalid {
            return Some(EnclosingCondition::Invalid);
        }
        let block = self.blocks.get(self.active?)?;
        match block {
            ConfigBlock::Host(block) if block.kind == HostBlockKind::GlobalContinuation => None,
            ConfigBlock::Host(block) => Some(EnclosingCondition::Host(Arc::from(
                block.entry.patterns.as_slice(),
            ))),
            ConfigBlock::Match(block) => Some(EnclosingCondition::Match {
                match_id: block.id,
                unsupported: block.unsupported.is_some(),
            }),
        }
    }

    fn start_continuation_block(
        &mut self,
        saved_active: Option<usize>,
        saved_active_invalid: bool,
        source: &Source,
    ) -> (Option<usize>, bool) {
        if saved_active_invalid {
            return (None, true);
        }
        let block = match saved_active.and_then(|idx| self.blocks.get(idx)) {
            Some(ConfigBlock::Host(block)) => ConfigBlock::Host(HostBlock {
                entry: SshConfigEntry {
                    patterns: block.entry.patterns.clone(),
                    ..SshConfigEntry::default()
                },
                _source: source.clone(),
                enclosing: Arc::clone(&block.enclosing),
                affects_connection: false,
                kind: if block.kind == HostBlockKind::GlobalContinuation {
                    HostBlockKind::GlobalContinuation
                } else {
                    HostBlockKind::Continuation
                },
                unresolved: Vec::new(),
                proxy_command: None,
                proxy_command_first: false,
                connect_timeout: None,
            }),
            Some(ConfigBlock::Match(block)) => ConfigBlock::Match(MatchBlock {
                id: block.id,
                conditions: block.conditions.clone(),
                host_patterns: block.host_patterns.clone(),
                unsupported: block.unsupported.clone(),
                description: block.description.clone(),
                source: block.source.clone(),
                enclosing: Arc::clone(&block.enclosing),
                synthetic: true,
                entry: SshConfigEntry::default(),
                affects_connection: false,
                unresolved: Vec::new(),
                proxy_command: None,
                proxy_command_first: false,
                connect_timeout: None,
            }),
            None => ConfigBlock::Host(HostBlock {
                entry: SshConfigEntry {
                    patterns: vec!["*".to_owned()],
                    ..SshConfigEntry::default()
                },
                _source: source.clone(),
                enclosing: Arc::clone(&self.enclosing_snapshot),
                affects_connection: false,
                kind: HostBlockKind::GlobalContinuation,
                unresolved: Vec::new(),
                proxy_command: None,
                proxy_command_first: false,
                connect_timeout: None,
            }),
        };
        let index = self.blocks.len();
        self.blocks.push(block);
        (Some(index), false)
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
        let mut saved_active = self.active;
        let mut saved_active_invalid = self.active_invalid;
        let pushed_enclosing = self.active_enclosing_condition();
        if let Some(condition) = pushed_enclosing.clone() {
            self.push_enclosing(condition);
        }
        let mut result = Ok(());
        'patterns: for pattern in values {
            let remaining = SSH_INCLUDE_MAX_FILES.saturating_sub(self.file_count);
            let paths = match expand_include_pattern(pattern, base_dir, &source.path, remaining) {
                Ok(paths) => paths,
                Err(error) if self.lenient => {
                    self.diagnostics.push(SshConfigDiagnostic::Include(error));
                    continue;
                }
                Err(error) => {
                    result = Err(error);
                    break;
                }
            };
            for path in paths {
                let blocks_before = self.blocks.len();
                self.active = saved_active;
                self.active_invalid = saved_active_invalid;
                let file_result = self.process_file(&path, self.stack.len());
                if self.blocks.len() > blocks_before {
                    if pushed_enclosing.is_some() {
                        self.pop_enclosing();
                    }
                    (saved_active, saved_active_invalid) =
                        self.start_continuation_block(saved_active, saved_active_invalid, source);
                    if let Some(condition) = pushed_enclosing.clone() {
                        self.push_enclosing(condition);
                    }
                }
                self.active = saved_active;
                self.active_invalid = saved_active_invalid;
                match file_result {
                    Ok(()) => {}
                    Err(error) if self.lenient => {
                        self.diagnostics.push(SshConfigDiagnostic::Include(error));
                    }
                    Err(error) => {
                        result = Err(error);
                        break 'patterns;
                    }
                }
            }
        }
        if pushed_enclosing.is_some() {
            self.pop_enclosing();
        }
        self.active = saved_active;
        self.active_invalid = saved_active_invalid;
        result
    }

    fn active_option_target(
        &mut self,
        keyword: &str,
    ) -> Option<(
        &mut SshConfigEntry,
        &mut Option<ProxyCommand>,
        &mut bool,
        &mut Option<ParsedConnectTimeout>,
    )> {
        if self.active_invalid {
            return None;
        }
        match self.active {
            Some(index) => self.blocks.get_mut(index).map(|block| match block {
                ConfigBlock::Host(block) => {
                    if block
                        .enclosing
                        .iter()
                        .any(EnclosingCondition::is_unsupported)
                        || is_connection_setting(keyword)
                    {
                        block.affects_connection = true;
                    }
                    (
                        &mut block.entry,
                        &mut block.proxy_command,
                        &mut block.proxy_command_first,
                        &mut block.connect_timeout,
                    )
                }
                ConfigBlock::Match(block) => {
                    // An unsupported predicate leaves the meaning of every
                    // option in its block unknown. Treat an option we do not
                    // know yet as connection-affecting too: silently dropping
                    // a future security directive would turn an unresolved
                    // conditional into an unconditional connection.
                    if block.unsupported.is_some()
                        || block
                            .enclosing
                            .iter()
                            .any(EnclosingCondition::is_unsupported)
                        || is_connection_setting(keyword)
                    {
                        block.affects_connection = true;
                    }
                    (
                        &mut block.entry,
                        &mut block.proxy_command,
                        &mut block.proxy_command_first,
                        &mut block.connect_timeout,
                    )
                }
            }),
            None => Some((
                &mut self.global,
                &mut self.global_proxy_command,
                &mut self.global_proxy_command_first,
                &mut self.global_connect_timeout,
            )),
        }
    }

    fn parse_or_record<T>(&mut self, source: &Source, parsed: Result<T, String>) -> Option<T> {
        match parsed {
            Ok(value) => Some(value),
            Err(message) => {
                self.record_malformed(source, &message);
                None
            }
        }
    }

    fn set_option(&mut self, keyword: &str, values: &[String], raw: &str, source: &Source) {
        let Some(value) = values.first() else {
            self.record_malformed(source, &format!("{keyword} requires a value"));
            return;
        };
        if matches!(keyword, "identityfile" | "certificatefile") && values.len() > 1 {
            self.record_malformed(
                source,
                &format!("{keyword} takes one path per directive, got extra arguments"),
            );
            return;
        }
        let parsed = self.parse_option_value(keyword, value, values, raw, source);
        let Some((entry, proxy_command, proxy_command_first, connect_timeout)) =
            self.active_option_target(keyword)
        else {
            return;
        };
        match parsed {
            ParsedOption::HostName(hostname) => {
                if entry.hostname.is_none() {
                    entry.hostname = Some(hostname);
                }
            }
            ParsedOption::HostKeyAlias(Some(alias)) => {
                if entry.host_key_alias.is_none() {
                    entry.host_key_alias = Some(alias);
                }
            }
            ParsedOption::User(user) => {
                if entry.user.is_none() {
                    entry.user = Some(user);
                }
            }
            ParsedOption::Port(Some(port)) => {
                if entry.port.is_none() {
                    entry.port = Some(port);
                }
            }
            ParsedOption::ConnectTimeout(Some(timeout)) => {
                if connect_timeout.is_none() {
                    *connect_timeout = Some(timeout);
                }
            }
            ParsedOption::IdentityFile(path) => entry.identity_files.push(path),
            ParsedOption::CertificateFile(path) => entry.certificate_files.push(path),
            ParsedOption::UserKnownHostsFile(Some(files)) => {
                if entry.user_known_hosts_files.is_none() {
                    entry.user_known_hosts_files = Some(files);
                }
            }
            // OpenSSH keeps whichever of `ProxyJump` and `ProxyCommand` it
            // obtains first, except `ProxyJump none` cancels only later
            // `ProxyJump` directives and not a subsequent `ProxyCommand`.
            ParsedOption::ProxyJump(Some(jump)) => {
                if entry.proxy_jump.is_none() {
                    entry.proxy_jump = Some(jump);
                }
            }
            ParsedOption::ProxyCommand(Some(command)) => {
                if proxy_command.is_none() {
                    if entry.proxy_jump.is_none() {
                        *proxy_command_first = true;
                    }
                    *proxy_command = Some(command);
                }
            }
            _ => {}
        }
    }

    fn parse_option_value(
        &mut self,
        keyword: &str,
        value: &str,
        values: &[String],
        raw: &str,
        source: &Source,
    ) -> ParsedOption {
        match keyword {
            "hostname" => ParsedOption::HostName(value.to_owned()),
            "hostkeyalias" => {
                ParsedOption::HostKeyAlias(self.parse_or_record(source, parse_host_key_alias(raw)))
            }
            "user" => ParsedOption::User(value.to_owned()),
            "port" => ParsedOption::Port(
                self.parse_or_record(
                    source,
                    value
                        .parse::<u16>()
                        .map_err(|_| format!("Port value {value:?} is not a valid number")),
                ),
            ),
            "connecttimeout" => ParsedOption::ConnectTimeout(
                self.parse_or_record(source, parse_connect_timeout(raw))
                    .flatten(),
            ),
            "identityfile" => ParsedOption::IdentityFile(value.to_owned()),
            "certificatefile" => ParsedOption::CertificateFile(value.to_owned()),
            "userknownhostsfile" => ParsedOption::UserKnownHostsFile(
                self.parse_or_record(source, parse_known_hosts_files(values)),
            ),
            "proxyjump" => {
                ParsedOption::ProxyJump(self.parse_or_record(source, parse_proxy_jump_value(raw)))
            }
            "proxycommand" => ParsedOption::ProxyCommand(
                self.parse_or_record(source, parse_proxy_command(raw, source)),
            ),
            _ => ParsedOption::Other,
        }
    }

    fn finish(self) -> SshConfigFile {
        let entries = self
            .blocks
            .iter()
            .filter_map(|block| match block {
                ConfigBlock::Host(block)
                    if block.kind == HostBlockKind::Explicit
                        && !block
                            .enclosing
                            .iter()
                            .any(EnclosingCondition::is_unsupported) =>
                {
                    Some(block.entry.clone())
                }
                ConfigBlock::Host(_) | ConfigBlock::Match(_) => None,
            })
            .collect();
        SshConfigFile {
            entries,
            diagnostics: self.diagnostics,
            global: self.global,
            blocks: self.blocks,
            match_count: self.next_match_id,
            global_unresolved: self.global_unresolved,
            global_proxy_command: self.global_proxy_command,
            global_proxy_command_first: self.global_proxy_command_first,
            global_connect_timeout: self.global_connect_timeout,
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
    let keyword = value.strip_prefix('!').unwrap_or(value);
    matches!(
        keyword.to_ascii_lowercase().as_str(),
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
        MatchCondition::Host(patterns) => match_host_patterns_match(patterns, target_name),
    })
}

fn match_may_apply(block: &MatchBlock, target_name: &str) -> bool {
    block
        .host_patterns
        .iter()
        .all(|patterns| match_host_patterns_match(patterns, target_name))
}

fn wildcard_matches(pattern: &str, text: &str) -> bool {
    let pattern = pattern.as_bytes();
    let text = text.as_bytes();
    let mut pattern_index = 0;
    let mut text_index = 0;
    let mut last_star = None;
    let mut star_text_index = 0;

    while text_index < text.len() {
        if pattern_index < pattern.len()
            && (pattern[pattern_index] == b'?' || pattern[pattern_index] == text[text_index])
        {
            pattern_index += 1;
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

fn match_host_patterns_match(patterns: &[String], target_name: &str) -> bool {
    let lowered = target_name.to_ascii_lowercase();
    let mut positive = false;
    for pattern in patterns {
        let (negated, pattern) = pattern
            .strip_prefix('!')
            .map_or((false, pattern.as_str()), |pattern| (true, pattern));
        if wildcard_matches(&pattern.to_ascii_lowercase(), &lowered) {
            if negated {
                return false;
            }
            positive = true;
        }
    }
    positive
}

fn host_patterns_match(patterns: &[String], alias: &str) -> bool {
    let mut positive = false;
    for pattern in patterns {
        let (negated, pattern) = pattern
            .strip_prefix('!')
            .map_or((false, pattern.as_str()), |pattern| (true, pattern));
        if wildcard_matches(pattern, alias) {
            if negated {
                return false;
            }
            positive = true;
        }
    }
    positive
}

/// The values one alias has obtained so far, block by block.
#[derive(Default)]
struct Obtained<'a> {
    hostname: Option<String>,
    host_key_alias: Option<String>,
    user: Option<String>,
    port: Option<u16>,
    proxy_jump: Option<String>,
    proxy_command: Option<&'a ProxyCommand>,
    connect_timeout: Option<ParsedConnectTimeout>,
    identity_files: Vec<String>,
    certificate_files: Vec<String>,
    user_known_hosts_files: Option<Vec<String>>,
}

impl<'a> Obtained<'a> {
    fn has_active_jump(&self) -> bool {
        self.proxy_jump
            .as_deref()
            .is_some_and(|jump| !jump.eq_ignore_ascii_case("none"))
    }

    fn apply_proxy_jump(&mut self, entry_jump: Option<&String>) {
        if self.proxy_jump.is_none() && self.proxy_command.is_none() {
            self.proxy_jump = entry_jump.cloned();
        }
    }

    fn apply_proxy_command(&mut self, entry_command: Option<&'a ProxyCommand>) {
        if !self.has_active_jump() && self.proxy_command.is_none() {
            self.proxy_command = entry_command;
        }
    }

    /// Takes from `entry` every value that is not obtained yet, and every
    /// identity and certificate file.
    fn apply(
        &mut self,
        alias: &str,
        entry: &SshConfigEntry,
        entry_proxy_command: Option<&'a ProxyCommand>,
        proxy_command_first: bool,
        entry_connect_timeout: Option<ParsedConnectTimeout>,
        unresolved: &mut Vec<String>,
    ) {
        if self.hostname.is_none()
            && let Some(raw_hostname) = entry.hostname.as_deref()
        {
            self.hostname = Some(expand_hostname_tokens(raw_hostname, alias, unresolved));
        }
        if self.host_key_alias.is_none() {
            self.host_key_alias.clone_from(&entry.host_key_alias);
        }
        if self.user.is_none() {
            self.user.clone_from(&entry.user);
        }
        if self.port.is_none() {
            self.port = entry.port;
        }
        if self.connect_timeout.is_none() {
            self.connect_timeout = entry_connect_timeout;
        }
        if proxy_command_first {
            self.apply_proxy_command(entry_proxy_command);
            self.apply_proxy_jump(entry.proxy_jump.as_ref());
        } else {
            self.apply_proxy_jump(entry.proxy_jump.as_ref());
            self.apply_proxy_command(entry_proxy_command);
        }
        if self.user_known_hosts_files.is_none() {
            self.user_known_hosts_files
                .clone_from(&entry.user_known_hosts_files);
        }
        self.identity_files
            .extend(entry.identity_files.iter().cloned());
        self.certificate_files
            .extend(entry.certificate_files.iter().cloned());
    }
}

/// The text after a directive's keyword, as OpenSSH keeps it for a command.
///
/// `ssh_config` words split at `=` and drop quotes, which is right for a
/// path and wrong for a command line: `--proxy=host:443` is one argument.
fn directive_value(raw: &str) -> &str {
    let separator = |character: char| character.is_whitespace() || character == '=';
    let line = raw.trim_start();
    let keyword_end = line.find(separator).unwrap_or(line.len());
    line[keyword_end..].trim_start_matches(separator).trim_end()
}

fn raw_keyword(raw: &str) -> Option<String> {
    let line = raw.trim_start();
    if line.is_empty() || line.starts_with('#') {
        return None;
    }
    let end = line
        .find(|character: char| character.is_whitespace() || character == '=')
        .unwrap_or(line.len());
    Some(line[..end].to_ascii_lowercase())
}

fn after_single_keyword_separator(raw: &str) -> &str {
    let line = raw.trim_start();
    let keyword_end = line
        .find(|character: char| character.is_whitespace() || character == '=')
        .unwrap_or(line.len());
    let rest = line[keyword_end..].trim_start();
    rest.strip_prefix('=').map_or(rest, str::trim_start)
}

fn parse_known_hosts_files(values: &[String]) -> Result<Vec<String>, String> {
    if values.len() > 1 && values.iter().any(|v| v.eq_ignore_ascii_case("none")) {
        return Err("UserKnownHostsFile \"none\" must appear alone".to_owned());
    }
    if values.len() == 1 && values[0].eq_ignore_ascii_case("none") {
        return Ok(Vec::new());
    }
    Ok(values.to_vec())
}

fn parse_proxy_command(raw: &str, source: &Source) -> Result<ProxyCommand, String> {
    let raw_val = directive_value(raw);
    if raw_val.is_empty() {
        return Err("proxycommand requires a value".to_owned());
    }
    Ok(ProxyCommand {
        none: raw_val.eq_ignore_ascii_case("none"),
        words: proxy_command::split_words(raw_val),
        source: source.clone(),
    })
}

fn expand_hostname_tokens(raw: &str, alias: &str, unresolved: &mut Vec<String>) -> String {
    if !raw.contains('%') {
        return raw.to_owned();
    }
    let mut expanded = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(ch) = chars.next() {
        if ch != '%' {
            expanded.push(ch);
            continue;
        }
        match chars.next() {
            Some('%') => expanded.push('%'),
            Some('h') => expanded.push_str(alias),
            Some(other) => {
                unresolved.push(format!("HostName {raw:?} uses unsupported token %{other}"));
                expanded.push('%');
                expanded.push(other);
            }
            None => {
                unresolved.push(format!("HostName {raw:?} has a trailing % token"));
                expanded.push('%');
            }
        }
    }
    expanded
}

fn expand_ssh_path(
    directive: &str,
    raw: &str,
    values: &TokenValues<'_>,
    unresolved: &mut Vec<String>,
) -> PathBuf {
    if raw.contains("${") {
        unresolved.push(format!(
            "{directive} {raw:?} uses unsupported environment variable expansion"
        ));
    }
    let mut expanded = String::with_capacity(raw.len());
    let mut chars = raw.chars();
    while let Some(ch) = chars.next() {
        if ch != '%' {
            expanded.push(ch);
            continue;
        }
        match chars.next() {
            Some('%') => expanded.push('%'),
            Some('h') => expanded.push_str(&values.hostname.to_ascii_lowercase()),
            Some('n') => expanded.push_str(values.alias),
            Some('p') => expanded.push_str(&values.port.to_string()),
            Some('r') => expanded.push_str(values.user),
            Some(other) => {
                unresolved.push(format!(
                    "{directive} {raw:?} uses unsupported token %{other}"
                ));
                expanded.push('%');
                expanded.push(other);
            }
            None => {
                unresolved.push(format!("{directive} {raw:?} has a trailing % token"));
                expanded.push('%');
            }
        }
    }
    let path = match expand_tilde_value(&expanded) {
        Ok(path) => path,
        Err(reason) => {
            unresolved.push(format!("{directive} {raw:?}: {reason}"));
            return PathBuf::from(&expanded);
        }
    };
    if path.is_absolute() {
        return path;
    }
    match env::current_dir() {
        Ok(cwd) => cwd.join(path),
        Err(error) => {
            unresolved.push(format!(
                "{directive} {raw:?} is relative and the current directory could not be resolved: \
                 {error}"
            ));
            path
        }
    }
}

fn parse_proxy_jump_value(raw: &str) -> Result<String, String> {
    let rest = after_single_keyword_separator(raw);
    if rest.is_empty() || rest.starts_with('#') {
        return Err("proxyjump requires a value".to_owned());
    }
    if rest.trim_end().eq_ignore_ascii_case("none") {
        return Ok("none".to_owned());
    }
    let (value, tail) = parse_single_openssh_word(rest, "ProxyJump")?;
    if !tail.is_empty() && !tail.starts_with('#') {
        return Err("ProxyJump must be a single value".to_owned());
    }
    if value.trim().is_empty() {
        return Err("proxyjump requires a value".to_owned());
    }
    if value.trim().eq_ignore_ascii_case("none") {
        return Err("ambiguous ProxyJump \"none\" with quotes or trailing text".to_owned());
    }
    Ok(value)
}

fn is_safe_known_hosts_name(host: &str) -> bool {
    !host.is_empty()
        && !host.starts_with('@')
        && !host.starts_with('#')
        && !host.chars().any(|c| {
            c.is_whitespace() || c.is_control() || matches!(c, ',' | '*' | '?' | '!' | '|')
        })
}

fn parse_connect_timeout(raw: &str) -> Result<Option<ParsedConnectTimeout>, String> {
    let rest = after_single_keyword_separator(raw);
    if rest.is_empty() || rest.starts_with('#') {
        return Err("connecttimeout requires a value".to_owned());
    }
    let (value, tail) = parse_single_openssh_word(rest, "ConnectTimeout")?;
    if !tail.is_empty() && !tail.starts_with('#') {
        return Err("ConnectTimeout must be a single value".to_owned());
    }
    if value.is_empty() {
        return Err("connecttimeout requires a value".to_owned());
    }
    if value == "none" {
        return Ok(None);
    }
    let seconds = parse_openssh_convtime(&value)
        .ok_or_else(|| format!("ConnectTimeout value {value:?} is not a valid duration"))?;
    if seconds == 0 {
        Ok(Some(ParsedConnectTimeout::Zero))
    } else {
        Ok(Some(ParsedConnectTimeout::Seconds(seconds)))
    }
}

fn parse_openssh_convtime(text: &str) -> Option<u64> {
    const SCALE: u128 = 1_000_000_000_000;
    let bytes = text.as_bytes();
    let max_secs = u128::try_from(i32::MAX).ok()?;
    let mut index = 0;
    let mut saw_component = false;
    let mut total_scaled: u128 = 0;
    while index < bytes.len() {
        while index < bytes.len() && matches!(bytes[index], b' ' | b'\t') {
            index += 1;
        }
        if index >= bytes.len() {
            return None;
        }
        let negative = match bytes[index] {
            b'+' => {
                index += 1;
                false
            }
            b'-' => {
                index += 1;
                true
            }
            _ => false,
        };
        let whole_start = index;
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            index += 1;
        }
        if index == whole_start {
            return None;
        }
        let whole = str::from_utf8(&bytes[whole_start..index])
            .ok()?
            .parse::<u128>()
            .ok()?;
        let mut frac_scaled: u128 = 0;
        let mut frac_nonzero = false;
        if bytes.get(index) == Some(&b'.') {
            index += 1;
            let frac_start = index;
            let mut place = SCALE / 10;
            while index < bytes.len() && bytes[index].is_ascii_digit() {
                let digit = u128::from(bytes[index] - b'0');
                if digit != 0 {
                    frac_nonzero = true;
                }
                if place > 0 {
                    frac_scaled += digit * place;
                    place /= 10;
                }
                index += 1;
            }
            if index == frac_start {
                return None;
            }
        }
        if negative && (whole > 0 || frac_nonzero) {
            return None;
        }
        let multiplier: u128 = match bytes.get(index) {
            Some(b's' | b'S') => {
                index += 1;
                1
            }
            Some(b'm' | b'M') => {
                index += 1;
                60
            }
            Some(b'h' | b'H') => {
                index += 1;
                3_600
            }
            Some(b'd' | b'D') => {
                index += 1;
                86_400
            }
            Some(b'w' | b'W') => {
                index += 1;
                604_800
            }
            None => 1,
            Some(_) => return None,
        };
        let component = whole
            .checked_mul(SCALE)?
            .checked_add(frac_scaled)?
            .checked_mul(multiplier)?;
        total_scaled = total_scaled.checked_add(component)?;
        if total_scaled / SCALE > max_secs {
            return None;
        }
        saw_component = true;
    }
    if !saw_component {
        return None;
    }
    u64::try_from(total_scaled / SCALE).ok()
}

fn parse_host_key_alias(raw: &str) -> Result<String, String> {
    let rest = after_single_keyword_separator(raw);
    if rest.is_empty() || rest.starts_with('#') {
        return Err("hostkeyalias requires a value".to_owned());
    }
    let (alias, tail) = parse_single_openssh_word(rest, "HostKeyAlias")?;
    if !tail.is_empty() && !tail.starts_with('#') {
        return Err("HostKeyAlias must be a single value".to_owned());
    }
    if !is_safe_known_hosts_name(&alias) {
        return Err(format!(
            "HostKeyAlias value {alias:?} is not a safe known_hosts host name"
        ));
    }
    Ok(alias.to_ascii_lowercase())
}

fn parse_single_openssh_word<'a>(
    rest: &'a str,
    directive: &str,
) -> Result<(String, &'a str), String> {
    let mut alias = String::new();
    let mut quote: Option<char> = None;
    let mut escaped = false;
    let mut end = rest.len();
    for (idx, ch) in rest.char_indices() {
        if escaped {
            let unescape = match quote {
                Some('"') => matches!(ch, '"' | '\\'),
                None => matches!(ch, '"' | '\'' | '\\') || ch.is_whitespace(),
                Some(_) => false,
            };
            if !unescape {
                alias.push('\\');
            }
            alias.push(ch);
            escaped = false;
        } else if quote == Some('"') {
            match ch {
                '\\' => escaped = true,
                '"' => quote = None,
                _ => alias.push(ch),
            }
        } else if let Some(q) = quote {
            if ch == q {
                quote = None;
            } else {
                alias.push(ch);
            }
        } else if ch == '\\' {
            escaped = true;
        } else if matches!(ch, '"' | '\'') {
            quote = Some(ch);
        } else if ch.is_whitespace() {
            end = idx;
            break;
        } else {
            alias.push(ch);
        }
    }
    if escaped {
        alias.push('\\');
    }
    if quote.is_some() {
        return Err(format!("unterminated quote in {directive}"));
    }
    Ok((alias, rest[end..].trim_start()))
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
    seen_keyword_eq: bool,
}

impl LineTokenizer {
    /// Consumes one character; `false` when the rest of the line is a comment.
    fn push(&mut self, character: char) -> bool {
        if self.escaped {
            let unescape = match self.quote {
                Some(_) => matches!(character, '"' | '\'' | '\\'),
                None => matches!(character, '"' | '\'' | '\\') || character.is_whitespace(),
            };
            if !unescape {
                self.current.push('\\');
            }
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
            c if c.is_whitespace() => {
                if self.token_started {
                    self.tokens.push(mem::take(&mut self.current));
                }
                self.token_started = false;
            }
            '=' if self.is_equals_separator() => {
                if self.token_started {
                    self.tokens.push(mem::take(&mut self.current));
                }
                self.token_started = false;
                if self.tokens.len() == 1 {
                    self.seen_keyword_eq = true;
                }
            }
            c => {
                self.current.push(c);
                self.token_started = true;
            }
        }
        true
    }

    fn is_equals_separator(&self) -> bool {
        if self
            .tokens
            .first()
            .is_some_and(|keyword| keyword.eq_ignore_ascii_case("match"))
        {
            return true;
        }
        (self.tokens.is_empty() && self.token_started)
            || (self.tokens.len() == 1 && !self.token_started && !self.seen_keyword_eq)
    }

    /// The line's tokens, or why its quoting is incomplete.
    fn finish(mut self) -> Result<Vec<String>, String> {
        if let Some(delimiter) = self.quote {
            return Err(format!("unterminated {delimiter:?} quote"));
        }
        if self.escaped {
            self.current.push('\\');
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
    let path = expand_tilde_value(pattern).map_err(|message| SshConfigError::Io {
        path: PathBuf::from(pattern),
        message,
    })?;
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

fn expand_tilde_value(path: &str) -> Result<PathBuf, String> {
    if path == "~" {
        return home_dir().ok_or_else(|| "cannot expand `~` without an absolute HOME".to_owned());
    }
    if let Some(rest) = path.strip_prefix("~/") {
        let home =
            home_dir().ok_or_else(|| "cannot expand `~/` without an absolute HOME".to_owned())?;
        let trimmed = rest.trim_start_matches('/');
        return Ok(if trimmed.is_empty() {
            home
        } else {
            home.join(trimmed)
        });
    }
    if path.starts_with('~') {
        return Err("uses unsupported ~user tilde expansion".to_owned());
    }
    Ok(PathBuf::from(path))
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

/// `$HOME` under the base-directory rule: unset, empty or relative has no
/// answer, because rooting `~` there would read files from whatever directory
/// spacedeck was started in.
fn home_dir() -> Option<PathBuf> {
    paths::home()
}

/// The `$HOME`-rooted client configuration file spacedeck resolves aliases from.
///
/// OpenSSH uses the passwd home instead, so the files can differ. `sync` is the
/// exception that invokes OpenSSH. `None` when `$HOME` is not absolute,
/// never a path relative to the working directory.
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

const MAX_ABANDONED_CHANNEL_OPENS: usize = 4;

const CHANNEL_OPEN_PENDING: u8 = 0;
const CHANNEL_OPEN_ACTIVE: u8 = 1;
const CHANNEL_OPEN_DONE: u8 = 2;
const CHANNEL_OPEN_ABANDONED: u8 = 3;

async fn close_abandoned_channel(channel: Channel<Msg>) {
    let _ = time::timeout(proxy_command::REAP_WAIT, channel.close()).await;
}

struct CleanupWaiter {
    close_epoch: u64,
    reaped: sync::watch::Receiver<bool>,
    stop: Option<Arc<sync::Notify>>,
}

type CleanupWaiters = Arc<std_sync::Mutex<Vec<CleanupWaiter>>>;

fn cleanup_finished(rx: &sync::watch::Receiver<bool>) -> bool {
    *rx.borrow() || rx.has_changed().is_err()
}

fn push_cleanup_waiter(
    pending_cleanup: &CleanupWaiters,
    close_epoch: u64,
    reaped: sync::watch::Receiver<bool>,
    stop: Option<Arc<sync::Notify>>,
) {
    let mut pending = pending_cleanup
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    pending.retain(|entry| !cleanup_finished(&entry.reaped));
    pending.push(CleanupWaiter {
        close_epoch,
        reaped,
        stop,
    });
}

async fn evict_host_sessions_in(
    sessions: &sync::Mutex<HashMap<String, SessionCell>>,
    retired: &Session,
) {
    let cells: Vec<SessionCell> = sessions.lock().await.values().map(Arc::clone).collect();
    for cell in cells {
        let mut guard = cell.lock().await;
        if guard
            .as_ref()
            .is_some_and(|pooled| Arc::ptr_eq(&pooled.session, retired))
        {
            let _ = guard.take();
        }
    }
}

fn spawn_evict_host_sessions(
    sessions: Arc<sync::Mutex<HashMap<String, SessionCell>>>,
    pending_cleanup: &CleanupWaiters,
    close_epoch: u64,
    runtime: &runtime::Handle,
    weak: Weak<LiveSession>,
) -> sync::watch::Receiver<bool> {
    let (done_tx, done_rx) = sync::watch::channel(false);
    push_cleanup_waiter(pending_cleanup, close_epoch, done_rx.clone(), None);
    let done = SetOnDrop(done_tx);
    runtime.spawn(async move {
        let _done = done;
        let Some(retired) = weak.upgrade() else {
            return;
        };
        evict_host_sessions_in(&sessions, &retired).await;
    });
    done_rx
}

fn evict_direct_session_from_map(
    direct_sessions: &std_sync::Mutex<HashMap<DirectEndpoint, DirectEntry>>,
    retired: &Session,
) {
    let mut map = direct_sessions
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let mut prune = Vec::new();
    for (endpoint, entry) in map.iter() {
        let mut state = entry.cell.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(
            &*state,
            DirectCellState::Ready(current) if Arc::ptr_eq(&current.session, retired)
        ) {
            retired.mark_retired();
            *state = DirectCellState::Empty;
            if entry.refs == 0 {
                prune.push(endpoint.clone());
            }
        }
    }
    for endpoint in prune {
        map.remove(&endpoint);
    }
}

struct ChannelOpenReceiver {
    rx: Option<sync::oneshot::Receiver<Result<Channel<Msg>, russh::Error>>>,
    session: Session,
    state: Arc<AtomicU8>,
    runtime: runtime::Handle,
    sessions: Arc<sync::Mutex<HashMap<String, SessionCell>>>,
    direct_sessions: Arc<std_sync::Mutex<HashMap<DirectEndpoint, DirectEntry>>>,
    pending_cleanup: CleanupWaiters,
    close_epoch: u64,
    delivered: bool,
}

impl ChannelOpenReceiver {
    async fn recv(mut self) -> Option<Result<Channel<Msg>, russh::Error>> {
        let result = self.rx.as_mut()?.await.ok();
        self.rx = None;
        if result.is_some() {
            self.delivered = true;
        }
        result
    }
}

impl Drop for ChannelOpenReceiver {
    fn drop(&mut self) {
        let queued = self.rx.take().and_then(|mut rx| {
            rx.close();
            rx.try_recv().ok()
        });
        if let Some(opened) = queued {
            if let Ok(channel) = opened {
                let (done_tx, done_rx) = sync::watch::channel(false);
                push_cleanup_waiter(&self.pending_cleanup, self.close_epoch, done_rx, None);
                let done = SetOnDrop(done_tx);
                self.runtime.spawn(async move {
                    let _done = done;
                    close_abandoned_channel(channel).await;
                });
            }
            return;
        }
        if self.delivered {
            return;
        }
        let mut abandoned = self
            .session
            .abandoned_opens
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match self.state.load(Ordering::Acquire) {
            CHANNEL_OPEN_PENDING => {
                if self
                    .state
                    .compare_exchange(
                        CHANNEL_OPEN_PENDING,
                        CHANNEL_OPEN_DONE,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    )
                    .is_ok()
                {
                    return;
                }
            }
            CHANNEL_OPEN_ACTIVE => {}
            _ => return,
        }
        if self
            .state
            .compare_exchange(
                CHANNEL_OPEN_ACTIVE,
                CHANNEL_OPEN_ABANDONED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            *abandoned += 1;
            let overflow = *abandoned > MAX_ABANDONED_CHANNEL_OPENS;
            drop(abandoned);
            if overflow {
                self.session.mark_retired();
                evict_direct_session_from_map(&self.direct_sessions, &self.session);
                spawn_evict_host_sessions(
                    Arc::clone(&self.sessions),
                    &self.pending_cleanup,
                    self.close_epoch,
                    &self.runtime,
                    Arc::downgrade(&self.session),
                );
            }
        }
    }
}

struct ChannelOpenTaskGuard {
    session: Weak<LiveSession>,
    state: Arc<AtomicU8>,
}

impl Drop for ChannelOpenTaskGuard {
    fn drop(&mut self) {
        if let Some(session) = self.session.upgrade() {
            let mut abandoned = session
                .abandoned_opens
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if self.state.swap(CHANNEL_OPEN_DONE, Ordering::AcqRel) == CHANNEL_OPEN_ABANDONED {
                *abandoned = abandoned.saturating_sub(1);
            }
        } else {
            self.state.store(CHANNEL_OPEN_DONE, Ordering::Release);
        }
    }
}

struct LiveSession {
    handle: Arc<client::Handle<KeyVerifier>>,
    proxy_stop: Option<Arc<sync::Notify>>,
    proxy_reaped: Option<sync::watch::Receiver<bool>>,
    bastion: Option<Session>,
    retired: AtomicBool,
    abandoned_opens: std_sync::Mutex<usize>,
    session_dropped: SetOnDrop,
}

impl LiveSession {
    fn direct_with_proxy(
        handle: client::Handle<KeyVerifier>,
        proxy_stop: Option<Arc<sync::Notify>>,
        proxy_reaped: Option<sync::watch::Receiver<bool>>,
    ) -> Self {
        Self {
            handle: Arc::new(handle),
            proxy_stop,
            proxy_reaped,
            bastion: None,
            retired: AtomicBool::new(false),
            abandoned_opens: std_sync::Mutex::new(0),
            session_dropped: SetOnDrop(sync::watch::channel(false).0),
        }
    }

    fn tunnelled(handle: client::Handle<KeyVerifier>, bastion: Session) -> Self {
        Self {
            handle: Arc::new(handle),
            proxy_stop: None,
            proxy_reaped: None,
            bastion: Some(bastion),
            retired: AtomicBool::new(false),
            abandoned_opens: std_sync::Mutex::new(0),
            session_dropped: SetOnDrop(sync::watch::channel(false).0),
        }
    }

    fn mark_retired(&self) {
        self.retired.store(true, Ordering::Release);
    }

    fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Acquire)
    }

    fn is_usable(&self) -> bool {
        !self.handle.is_closed() && !self.is_retired()
    }

    fn subscribe_dropped(&self) -> sync::watch::Receiver<bool> {
        self.session_dropped.0.subscribe()
    }

    fn stop_proxy(&self) {
        let mut current = Some(self);
        while let Some(node) = current {
            if let Some(stop) = &node.proxy_stop {
                stop.notify_one();
            }
            current = node.bastion.as_deref();
        }
    }

    async fn disconnect_owned(self) {
        let Self {
            handle,
            proxy_stop,
            proxy_reaped,
            mut bastion,
            retired,
            abandoned_opens: _,
            session_dropped,
        } = self;
        retired.store(true, Ordering::Release);
        drop(session_dropped);
        disconnect_owned_handle(handle, proxy_stop, proxy_reaped).await;
        while let Some(next_bastion) = bastion {
            bastion = match Arc::try_unwrap(next_bastion) {
                Ok(owned) => {
                    let Self {
                        handle,
                        proxy_stop,
                        proxy_reaped,
                        bastion: parent,
                        retired,
                        abandoned_opens: _,
                        session_dropped,
                    } = owned;
                    retired.store(true, Ordering::Release);
                    drop(session_dropped);
                    disconnect_owned_handle(handle, proxy_stop, proxy_reaped).await;
                    parent
                }
                Err(_) => None,
            };
        }
    }
}

struct NotifyOnDrop(Option<Arc<sync::Notify>>);

impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        if let Some(stop) = self.0.take() {
            stop.notify_one();
        }
    }
}

async fn disconnect_owned_handle(
    handle: Arc<client::Handle<KeyVerifier>>,
    proxy_stop: Option<Arc<sync::Notify>>,
    proxy_reaped: Option<sync::watch::Receiver<bool>>,
) {
    let mut stop_on_drop = NotifyOnDrop(proxy_stop);
    let _ = time::timeout(
        proxy_command::EXIT_GRACE,
        handle.disconnect(Disconnect::ByApplication, "", "en"),
    )
    .await;
    drop(handle);
    if let Some(mut reaped) = proxy_reaped {
        if time::timeout(proxy_command::EXIT_GRACE, reaped.wait_for(|done| *done))
            .await
            .is_ok()
        {
            stop_on_drop.0 = None;
        } else {
            drop(stop_on_drop);
            let _ = time::timeout(proxy_command::REAP_WAIT, reaped.wait_for(|done| *done)).await;
        }
    } else {
        stop_on_drop.0 = None;
    }
}

impl Deref for LiveSession {
    type Target = client::Handle<KeyVerifier>;

    fn deref(&self) -> &Self::Target {
        &self.handle
    }
}

/// A live session, shared by every exec that targets the same host.
type Session = Arc<LiveSession>;

async fn disconnect_if_last(session: Session) {
    if let Ok(owned) = Arc::try_unwrap(session) {
        owned.disconnect_owned().await;
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DirectEndpoint {
    user: String,
    hostname: String,
    port: u16,
    host_key_alias: Option<String>,
    proxy_command: Option<Vec<String>>,
    identity_files: Vec<OsString>,
    identity_files_disabled: bool,
    certificate_files: Vec<OsString>,
    user_known_hosts_files: Option<Vec<OsString>>,
}

impl DirectEndpoint {
    fn from_target(target: &ResolvedTarget) -> Self {
        let raw_paths = |paths: &[PathBuf]| {
            paths
                .iter()
                .map(|path| path.as_os_str().to_os_string())
                .collect()
        };
        Self {
            user: target.user.clone(),
            hostname: target.hostname.clone(),
            port: target.port,
            host_key_alias: target.host_key_alias.clone(),
            proxy_command: target.proxy_command.clone(),
            identity_files: raw_paths(&target.identity_files),
            identity_files_disabled: target.identity_files_disabled,
            certificate_files: raw_paths(&target.certificate_files),
            user_known_hosts_files: target.user_known_hosts_files.as_deref().map(raw_paths),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SessionEndpoint {
    target: DirectEndpoint,
    bastion: Option<DirectEndpoint>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum DirectFlightPhase {
    Dialing,
    Handshaking,
    ProxyHandshaking,
    Authenticating,
}

impl DirectFlightPhase {
    const ALL: [Self; 4] = [
        Self::Dialing,
        Self::ProxyHandshaking,
        Self::Handshaking,
        Self::Authenticating,
    ];

    fn index(self) -> usize {
        match self {
            Self::Dialing => 0,
            Self::ProxyHandshaking => 1,
            Self::Handshaking => 2,
            Self::Authenticating => 3,
        }
    }

    fn required_phases(self) -> &'static [Self] {
        match self {
            Self::ProxyHandshaking => &[Self::ProxyHandshaking, Self::Authenticating],
            Self::Dialing | Self::Handshaking | Self::Authenticating => {
                &[Self::Dialing, Self::Handshaking, Self::Authenticating]
            }
        }
    }
}

#[derive(Clone, Copy)]
struct PhaseTimeline {
    current: DirectFlightPhase,
    steps: [(DirectFlightPhase, time::Instant); 4],
    len: usize,
}

impl PhaseTimeline {
    fn new(initial: DirectFlightPhase, started: time::Instant) -> Self {
        Self {
            current: initial,
            steps: [(initial, started); 4],
            len: 1,
        }
    }

    fn transition(&mut self, next: DirectFlightPhase, at: time::Instant) {
        if self.current == next {
            return;
        }
        self.current = next;
        if self.len < self.steps.len() {
            self.steps[self.len] = (next, at);
            self.len += 1;
        }
    }

    fn spend_between(
        &self,
        from: time::Instant,
        to: time::Instant,
        budget: &mut DirectAttemptBudget,
    ) {
        if to <= from {
            return;
        }
        for idx in 0..self.len {
            let (phase, entered) = self.steps[idx];
            let start = entered.max(from);
            let end = if idx + 1 < self.len {
                self.steps[idx + 1].1.min(to)
            } else {
                to
            };
            if end > start {
                budget.spend(phase, end.saturating_duration_since(start));
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TimeoutDetail {
    phase: DirectFlightPhase,
    budget: Duration,
    full_budget: bool,
}

impl TimeoutDetail {
    fn covers(self, connect_timeout: Duration, handshake_timeout: Duration) -> bool {
        let needed = match self.phase {
            DirectFlightPhase::Dialing => connect_timeout,
            DirectFlightPhase::ProxyHandshaking => {
                connect_timeout.saturating_add(handshake_timeout)
            }
            DirectFlightPhase::Handshaking | DirectFlightPhase::Authenticating => handshake_timeout,
        };
        self.budget >= needed
    }
}

#[derive(Clone, Copy)]
struct DirectAttemptBudget {
    nominal_connect: Duration,
    nominal_handshake: Duration,
    dial: Duration,
    proxy_handshake: Duration,
    handshake: Duration,
    auth: Duration,
    deadline: Option<time::Instant>,
    overall_budget: Duration,
    enforce_deadline: bool,
}

impl DirectAttemptBudget {
    fn new(connect_timeout: Duration, handshake_timeout: Duration) -> Self {
        let proxy_handshake = connect_timeout.saturating_add(handshake_timeout);
        let overall_budget = proxy_handshake.saturating_add(handshake_timeout);
        Self {
            nominal_connect: connect_timeout,
            nominal_handshake: handshake_timeout,
            dial: connect_timeout,
            proxy_handshake,
            handshake: handshake_timeout,
            auth: handshake_timeout,
            deadline: time::Instant::now().checked_add(overall_budget),
            overall_budget,
            enforce_deadline: false,
        }
    }

    fn nominal(&self, phase: DirectFlightPhase) -> Duration {
        match phase {
            DirectFlightPhase::Dialing => self.nominal_connect,
            DirectFlightPhase::ProxyHandshaking => {
                self.nominal_connect.saturating_add(self.nominal_handshake)
            }
            DirectFlightPhase::Handshaking | DirectFlightPhase::Authenticating => {
                self.nominal_handshake
            }
        }
    }

    fn remaining_for(&self, phase: DirectFlightPhase) -> Duration {
        match phase {
            DirectFlightPhase::Dialing => self.dial,
            DirectFlightPhase::ProxyHandshaking => self.proxy_handshake,
            DirectFlightPhase::Handshaking => self.handshake,
            DirectFlightPhase::Authenticating => self.auth,
        }
    }

    fn spend_phase(&mut self, phase: DirectFlightPhase, elapsed: Duration) {
        let slot = match phase {
            DirectFlightPhase::Dialing => &mut self.dial,
            DirectFlightPhase::ProxyHandshaking => &mut self.proxy_handshake,
            DirectFlightPhase::Handshaking => &mut self.handshake,
            DirectFlightPhase::Authenticating => &mut self.auth,
        };
        *slot = slot.saturating_sub(elapsed);
    }

    fn spend(&mut self, phase: DirectFlightPhase, elapsed: Duration) {
        self.spend_phase(phase, elapsed);
        self.enforce_deadline = true;
    }

    fn mark_waited(&mut self) {
        self.enforce_deadline = true;
    }

    fn phase_bound(&self, phase: DirectFlightPhase) -> (Duration, bool) {
        let nominal = self.nominal(phase);
        let mut bound = self.remaining_for(phase).min(nominal);
        if self.enforce_deadline
            && let Some(deadline) = self.deadline
        {
            bound = bound.min(deadline.saturating_duration_since(time::Instant::now()));
        }
        (bound, bound >= nominal)
    }

    fn exhausted_for(
        &self,
        initial_phase: DirectFlightPhase,
    ) -> Option<(DirectFlightPhase, Duration)> {
        if !self.enforce_deadline {
            return None;
        }
        if self
            .deadline
            .is_some_and(|deadline| deadline <= time::Instant::now())
        {
            return Some((initial_phase, self.overall_budget));
        }
        for &phase in initial_phase.required_phases() {
            if self.remaining_for(phase).is_zero() && !self.nominal(phase).is_zero() {
                return Some((phase, self.nominal(phase)));
            }
        }
        None
    }

    fn exhausted_in_timeline(
        &self,
        timeline: &PhaseTimeline,
        now: time::Instant,
    ) -> Option<(DirectFlightPhase, Duration)> {
        if self.deadline.is_some_and(|deadline| deadline <= now) {
            return Some((timeline.current, self.overall_budget));
        }
        for &(phase, _) in &timeline.steps[..timeline.len] {
            if self.remaining_for(phase).is_zero() && !self.nominal(phase).is_zero() {
                return Some((phase, self.nominal(phase)));
            }
        }
        None
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SessionTimeoutKey {
    host: String,
    endpoint: SessionEndpoint,
    jump_host: Option<String>,
    connect_timeout: Duration,
    handshake_timeout: Duration,
}

/// One host's slot in the pool.
///
/// The outer map is locked only long enough to hand out this cell, so two
/// different hosts never serialise against each other; the cell itself is
/// locked only while connecting, so two execs to the *same* host share one
/// handshake instead of racing to open two.
struct PooledSession {
    endpoint: SessionEndpoint,
    direct_endpoint: Option<DirectEndpoint>,
    session: Session,
    close_epoch: u64,
}

type SessionCell = Arc<sync::Mutex<Option<PooledSession>>>;
#[derive(Clone, Copy, Default)]
struct JumpPhaseTotals {
    spent: [Duration; 4],
    active: Option<(DirectFlightPhase, time::Instant)>,
}

impl JumpPhaseTotals {
    fn fold_active(&mut self, now: time::Instant) {
        if let Some((phase, since)) = self.active.take() {
            let slot = &mut self.spent[phase.index()];
            *slot = slot.saturating_add(now.saturating_duration_since(since));
        }
    }

    fn snapshot(&self, now: time::Instant) -> ([Duration; 4], Option<DirectFlightPhase>) {
        let mut totals = self.spent;
        if let Some((phase, since)) = self.active {
            let slot = &mut totals[phase.index()];
            *slot = slot.saturating_add(now.saturating_duration_since(since));
        }
        (totals, self.active.map(|(phase, _)| phase))
    }
}

struct JumpConnectSlot {
    lock: Arc<sync::Mutex<()>>,
    totals: std_sync::Mutex<JumpPhaseTotals>,
    version: sync::watch::Sender<u64>,
}

impl JumpConnectSlot {
    fn new() -> Self {
        Self {
            lock: Arc::new(sync::Mutex::new(())),
            totals: std_sync::Mutex::new(JumpPhaseTotals::default()),
            version: sync::watch::channel(0).0,
        }
    }

    fn subscribe_waiter(&self) -> (sync::watch::Receiver<u64>, [Duration; 4]) {
        let totals = self.totals.lock().unwrap_or_else(PoisonError::into_inner);
        let (accounted, _) = totals.snapshot(time::Instant::now());
        (self.version.subscribe(), accounted)
    }

    fn spend_and_inspect(
        &self,
        accounted: &mut [Duration; 4],
        seen_phases: &mut [bool; 4],
        budget: &mut DirectAttemptBudget,
    ) -> (Option<DirectFlightPhase>, time::Instant) {
        let totals = self.totals.lock().unwrap_or_else(PoisonError::into_inner);
        let now = time::Instant::now();
        let (snapshot, active_phase) = totals.snapshot(now);
        for phase in DirectFlightPhase::ALL {
            let idx = phase.index();
            let delta = snapshot[idx].saturating_sub(accounted[idx]);
            if !delta.is_zero() {
                budget.spend(phase, delta);
                seen_phases[idx] = true;
                accounted[idx] = snapshot[idx];
            }
        }
        (active_phase, now)
    }
}

struct JumpConnectGuard {
    _lock: sync::OwnedMutexGuard<()>,
    slot: Arc<JumpConnectSlot>,
}

impl JumpConnectGuard {
    fn start(lock: sync::OwnedMutexGuard<()>, slot: Arc<JumpConnectSlot>) -> Self {
        {
            let mut totals = slot.totals.lock().unwrap_or_else(PoisonError::into_inner);
            let now = time::Instant::now();
            totals.fold_active(now);
            totals.active = Some((DirectFlightPhase::Dialing, now));
            slot.version.send_modify(|version| *version += 1);
        }
        Self { _lock: lock, slot }
    }

    fn pause_phase(&self) {
        let mut totals = self
            .slot
            .totals
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if totals.active.is_some() {
            totals.fold_active(time::Instant::now());
            self.slot.version.send_modify(|version| *version += 1);
        }
    }

    fn set_phase(&self, next: DirectFlightPhase) {
        let mut totals = self
            .slot
            .totals
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if totals.active.is_some_and(|(phase, _)| phase == next) {
            return;
        }
        let now = time::Instant::now();
        totals.fold_active(now);
        totals.active = Some((next, now));
        self.slot.version.send_modify(|version| *version += 1);
    }
}

impl Drop for JumpConnectGuard {
    fn drop(&mut self) {
        let mut totals = self
            .slot
            .totals
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if totals.active.is_some() {
            totals.fold_active(time::Instant::now());
            self.slot.version.send_modify(|version| *version += 1);
        }
    }
}

enum JumpConnectAccess {
    Reused(Session),
    Acquired {
        guard: JumpConnectGuard,
        waited: bool,
    },
}

struct JumpWaitTarget<'a> {
    cell: &'a SessionCell,
    slot: &'a Arc<JumpConnectSlot>,
    host: &'a str,
    endpoint: &'a SessionEndpoint,
    close_epoch: u64,
}

fn poll_ready_once<F: Future>(future: &mut Pin<Box<F>>) -> Option<F::Output> {
    let mut cx = TaskContext::from_waker(Waker::noop());
    match future.as_mut().poll(&mut cx) {
        Poll::Ready(value) => Some(value),
        Poll::Pending => None,
    }
}

fn jump_wait_step(
    active_phase: Option<DirectFlightPhase>,
    seen_phases: [bool; 4],
    budget: &DirectAttemptBudget,
    now: time::Instant,
) -> Result<(Option<time::Instant>, Duration), Duration> {
    if budget.deadline.is_some_and(|deadline| deadline <= now) {
        return Err(budget.overall_budget);
    }
    for phase in DirectFlightPhase::ALL {
        if (seen_phases[phase.index()] || active_phase == Some(phase))
            && budget.remaining_for(phase).is_zero()
            && !budget.nominal(phase).is_zero()
        {
            return Err(budget.nominal(phase));
        }
    }
    let phase_deadline =
        active_phase.and_then(|phase| now.checked_add(budget.remaining_for(phase)));
    let phase_nominal = active_phase.map_or(budget.overall_budget, |phase| budget.nominal(phase));
    Ok(step_deadline_and_report(
        phase_deadline,
        budget.deadline,
        phase_nominal,
        budget.overall_budget,
    ))
}

type JumpConnectLock = (u64, Arc<JumpConnectSlot>);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum DirectOwner {
    Host(String),
    Jump(JumpSpec),
    Pending(u64),
}

struct PooledDirect {
    session: Session,
    owners: HashSet<DirectOwner>,
}

#[derive(Clone)]
enum DirectFlightOutcome {
    Connected(Weak<LiveSession>),
    Failed {
        leader_label: String,
        error: TransportError,
        timeout: Option<TimeoutDetail>,
    },
    Closed,
    Cancelled,
}

struct SetOnDrop(sync::watch::Sender<bool>);

impl Drop for SetOnDrop {
    fn drop(&mut self) {
        let _ = self.0.send_replace(true);
    }
}

struct HandshakeCancel {
    cancelled: AtomicBool,
    abort: std_sync::Mutex<Option<sync::oneshot::Sender<()>>>,
    drop_stream: std_sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl HandshakeCancel {
    fn new() -> (Arc<Self>, sync::oneshot::Receiver<()>) {
        let (tx, rx) = sync::oneshot::channel();
        (
            Arc::new(Self {
                cancelled: AtomicBool::new(false),
                abort: std_sync::Mutex::new(Some(tx)),
                drop_stream: std_sync::Mutex::new(None),
            }),
            rx,
        )
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    fn mark_cancelled(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
    }

    fn set_drop_stream(&self, drop_fn: Box<dyn FnOnce() + Send>) {
        let mut slot = self
            .drop_stream
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.cancelled.load(Ordering::SeqCst) {
            drop(slot);
            drop_fn();
        } else {
            *slot = Some(drop_fn);
        }
    }

    fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
        let drop_fn = self
            .drop_stream
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(drop_fn) = drop_fn {
            drop_fn();
        }
        let tx = self
            .abort
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(tx) = tx {
            let _ = tx.send(());
        }
    }

    fn disarm(&self) {
        let _ = self
            .drop_stream
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let _ = self
            .abort
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
    }
}

struct HandshakeCancelGuard<'a> {
    transport: &'a SshTransport,
    ticket: Option<u64>,
    cancel: Option<Arc<HandshakeCancel>>,
}

impl<'a> HandshakeCancelGuard<'a> {
    fn new(transport: &'a SshTransport, cancel: Arc<HandshakeCancel>, close_epoch: u64) -> Self {
        let ticket = transport.owner_tickets.fetch_add(1, Ordering::Relaxed);
        let registered = {
            let mut active = transport
                .active_handshakes
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if transport.close_epoch.load(Ordering::Acquire) == close_epoch {
                active.insert(ticket, (close_epoch, Arc::downgrade(&cancel)));
                true
            } else {
                false
            }
        };
        if !registered {
            cancel.cancel();
        }
        Self {
            transport,
            ticket: registered.then_some(ticket),
            cancel: Some(cancel),
        }
    }

    fn disarm(&mut self) {
        if let Some(ticket) = self.ticket.take() {
            self.transport
                .active_handshakes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&ticket);
        }
        if let Some(cancel) = self.cancel.take() {
            cancel.disarm();
        }
    }
}

impl Drop for HandshakeCancelGuard<'_> {
    fn drop(&mut self) {
        if let Some(ticket) = self.ticket.take() {
            self.transport
                .active_handshakes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&ticket);
        }
        if let Some(cancel) = self.cancel.take() {
            cancel.cancel();
        }
    }
}

fn handshake_aborted_error() -> io::Error {
    io::Error::new(ErrorKind::ConnectionAborted, "SSH handshake cancelled")
}

fn drop_in_runtime<R>(value: R, runtime: &runtime::Handle) {
    let _entered = runtime.enter();
    drop(value);
}

struct AbortableStream<R: Send + 'static> {
    inner: Arc<std_sync::Mutex<Option<R>>>,
    abort: Option<sync::oneshot::Receiver<()>>,
    runtime: runtime::Handle,
}

impl<R: Send + 'static> AbortableStream<R> {
    fn new(inner: R, cancel: &HandshakeCancel, abort: sync::oneshot::Receiver<()>) -> Self {
        Self::with_on_cancel(inner, cancel, abort, None)
    }

    fn with_on_cancel(
        inner: R,
        cancel: &HandshakeCancel,
        abort: sync::oneshot::Receiver<()>,
        on_cancel: Option<Arc<sync::Notify>>,
    ) -> Self {
        let shared = Arc::new(std_sync::Mutex::new(Some(inner)));
        let slot = Arc::clone(&shared);
        let runtime = runtime::Handle::current();
        let drop_runtime = runtime.clone();
        cancel.set_drop_stream(Box::new(move || {
            let dropped = slot.lock().unwrap_or_else(PoisonError::into_inner).take();
            if let Some(stream) = dropped {
                drop_in_runtime(stream, &drop_runtime);
            }
            if let Some(stop) = on_cancel {
                stop.notify_one();
            }
        }));
        Self {
            inner: shared,
            abort: Some(abort),
            runtime,
        }
    }
}

impl<R: Send + 'static> Drop for AbortableStream<R> {
    fn drop(&mut self) {
        let dropped = self
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(stream) = dropped {
            drop_in_runtime(stream, &self.runtime);
        }
    }
}

impl<R: Send + 'static> AbortableStream<R> {
    fn poll_abort(&mut self, cx: &mut TaskContext<'_>) {
        if let Some(rx) = self.abort.as_mut() {
            match Pin::new(rx).poll(cx) {
                Poll::Ready(Ok(())) => {
                    self.abort = None;
                    let dropped = self
                        .inner
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .take();
                    if let Some(stream) = dropped {
                        drop_in_runtime(stream, &self.runtime);
                    }
                }
                Poll::Ready(Err(_)) => {
                    self.abort = None;
                }
                Poll::Pending => {}
            }
        }
    }
}

impl<R: AsyncRead + Unpin + Send + 'static> AsyncRead for AbortableStream<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        this.poll_abort(cx);
        let mut guard = this.inner.lock().unwrap_or_else(PoisonError::into_inner);
        match guard.as_mut() {
            Some(inner) => Pin::new(inner).poll_read(cx, buf),
            None => Poll::Ready(Err(handshake_aborted_error())),
        }
    }
}

impl<R: AsyncWrite + Unpin + Send + 'static> AsyncWrite for AbortableStream<R> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        this.poll_abort(cx);
        let mut guard = this.inner.lock().unwrap_or_else(PoisonError::into_inner);
        match guard.as_mut() {
            Some(inner) => Pin::new(inner).poll_write(cx, buf),
            None => Poll::Ready(Err(handshake_aborted_error())),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        this.poll_abort(cx);
        let mut guard = this.inner.lock().unwrap_or_else(PoisonError::into_inner);
        match guard.as_mut() {
            Some(inner) => Pin::new(inner).poll_flush(cx),
            None => Poll::Ready(Err(handshake_aborted_error())),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        this.poll_abort(cx);
        let mut guard = this.inner.lock().unwrap_or_else(PoisonError::into_inner);
        match guard.as_mut() {
            Some(inner) => Pin::new(inner).poll_shutdown(cx),
            None => Poll::Ready(Ok(())),
        }
    }
}

struct DirectFlightWait<'a> {
    owner: &'a DirectOwner,
    label: &'a str,
    close_epoch: u64,
}

struct DirectFlightLead<'a> {
    resolved: &'a ResolvedTarget,
    label: &'a str,
    owner: DirectOwner,
    endpoint: DirectEndpoint,
    initial_phase: DirectFlightPhase,
    budget: DirectAttemptBudget,
    close_epoch: u64,
}

struct DirectDial {
    task: task::JoinHandle<Result<(), Option<io::Error>>>,
    slot: Arc<std_sync::Mutex<Option<TcpStream>>>,
}

struct ConnectedDirect<'a> {
    handle: Handle<KeyVerifier>,
    cancel_guard: HandshakeCancelGuard<'a>,
    cancel_stop: Option<CancelStop<'a>>,
    proxy_stop: Option<Arc<sync::Notify>>,
    proxy_reaped: Option<sync::watch::Receiver<bool>>,
}

struct DirectFlight {
    outcome: sync::watch::Receiver<Option<DirectFlightOutcome>>,
    tx: sync::watch::Sender<Option<DirectFlightOutcome>>,
    phase: sync::watch::Sender<PhaseTimeline>,
    stop: std_sync::Mutex<Option<Arc<sync::Notify>>>,
    closed: AtomicBool,
}

impl DirectFlight {
    fn send_outcome(&self, outcome: DirectFlightOutcome) {
        self.tx.send_if_modified(|slot| {
            if slot.is_none() {
                *slot = Some(outcome);
                true
            } else {
                false
            }
        });
    }

    fn set_phase(&self, phase: DirectFlightPhase) {
        let now = time::Instant::now();
        self.phase.send_if_modified(|timeline| {
            if timeline.current == phase {
                false
            } else {
                timeline.transition(phase, now);
                true
            }
        });
    }

    fn cancel_for_close(&self) {
        self.closed.store(true, Ordering::Release);
        let stop = self
            .stop
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(stop) = stop {
            stop.notify_one();
        }
        self.send_outcome(DirectFlightOutcome::Closed);
    }

    fn register_stop(&self, stop: Arc<sync::Notify>) {
        let mut slot = self.stop.lock().unwrap_or_else(PoisonError::into_inner);
        if self.closed.load(Ordering::Acquire) {
            drop(slot);
            stop.notify_one();
        } else {
            *slot = Some(stop);
        }
    }

    fn clear_stop(&self) {
        *self.stop.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

#[derive(Default)]
enum DirectCellState {
    #[default]
    Empty,
    Connecting(Arc<DirectFlight>),
    Ready(PooledDirect),
}

enum DirectAction {
    Reuse(Session),
    Wait(Arc<DirectFlight>),
    Lead(DirectFlightGuard),
    Closed,
}

type DirectCell = Arc<std_sync::Mutex<DirectCellState>>;

struct DirectEntry {
    cell: DirectCell,
    refs: usize,
}

struct DirectCellPruneGuard<'a> {
    map: &'a std_sync::Mutex<HashMap<DirectEndpoint, DirectEntry>>,
    endpoint: DirectEndpoint,
    cell: DirectCell,
}

impl Drop for DirectCellPruneGuard<'_> {
    fn drop(&mut self) {
        let mut map = self.map.lock().unwrap_or_else(PoisonError::into_inner);
        let should_remove = match map.get_mut(&self.endpoint) {
            Some(entry) if Arc::ptr_eq(&entry.cell, &self.cell) => {
                entry.refs -= 1;
                entry.refs == 0
                    && matches!(
                        *self.cell.lock().unwrap_or_else(PoisonError::into_inner),
                        DirectCellState::Empty
                    )
            }
            _ => false,
        };
        if should_remove {
            map.remove(&self.endpoint);
        }
    }
}

struct PendingOwnerGuard<'a> {
    transport: &'a SshTransport,
    endpoint: DirectEndpoint,
    session: Session,
    pending: DirectOwner,
    armed: bool,
}

impl PendingOwnerGuard<'_> {
    fn pending(&self) -> &DirectOwner {
        &self.pending
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PendingOwnerGuard<'_> {
    fn drop(&mut self) {
        if self.armed
            && let Some(evicted) = self.transport.release_direct_owner(
                &self.endpoint,
                &self.pending,
                Some(&self.session),
            )
            && let Ok(handle) = runtime::Handle::try_current()
        {
            handle.spawn(disconnect_if_last(evicted));
        }
    }
}

struct DirectFlightGuard {
    cell: DirectCell,
    flight: Arc<DirectFlight>,
    finished: bool,
}

impl DirectFlightGuard {
    fn finish_connected(
        &mut self,
        session: Session,
        owner: DirectOwner,
        close_epoch: &AtomicU64,
        expected_epoch: u64,
        cancel_guard: &mut HandshakeCancelGuard<'_>,
        cancel_stop: Option<&mut CancelStop<'_>>,
    ) -> Result<(), Session> {
        let mut state = self.cell.lock().unwrap_or_else(PoisonError::into_inner);
        if close_epoch.load(Ordering::Acquire) != expected_epoch {
            if matches!(
                &*state,
                DirectCellState::Connecting(current) if Arc::ptr_eq(current, &self.flight)
            ) {
                *state = DirectCellState::Empty;
            }
            drop(state);
            self.finished = true;
            self.flight.send_outcome(DirectFlightOutcome::Closed);
            return Err(session);
        }
        if !matches!(
            &*state,
            DirectCellState::Connecting(current) if Arc::ptr_eq(current, &self.flight)
        ) {
            drop(state);
            self.finished = true;
            self.flight.send_outcome(DirectFlightOutcome::Closed);
            return Err(session);
        }
        let weak = Arc::downgrade(&session);
        let mut owners = HashSet::new();
        owners.insert(owner);
        *state = DirectCellState::Ready(PooledDirect { session, owners });
        cancel_guard.disarm();
        if let Some(stop) = cancel_stop {
            stop.disarm();
        }
        drop(state);
        self.finished = true;
        self.flight
            .send_outcome(DirectFlightOutcome::Connected(weak));
        Ok(())
    }

    fn finish_closed(&mut self) {
        let mut state = self.cell.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(
            &*state,
            DirectCellState::Connecting(current) if Arc::ptr_eq(current, &self.flight)
        ) {
            *state = DirectCellState::Empty;
        }
        drop(state);
        self.finished = true;
        self.flight.send_outcome(DirectFlightOutcome::Closed);
    }

    fn finish_failed(
        &mut self,
        leader_label: &str,
        error: TransportError,
        timeout: Option<TimeoutDetail>,
    ) {
        let mut state = self.cell.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(
            &*state,
            DirectCellState::Connecting(current) if Arc::ptr_eq(current, &self.flight)
        ) {
            *state = DirectCellState::Empty;
        }
        drop(state);
        self.finished = true;
        self.flight.send_outcome(DirectFlightOutcome::Failed {
            leader_label: leader_label.to_owned(),
            error,
            timeout,
        });
    }
}

impl Drop for DirectFlightGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let mut state = self.cell.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(
            &*state,
            DirectCellState::Connecting(current) if Arc::ptr_eq(current, &self.flight)
        ) {
            *state = DirectCellState::Empty;
        }
        drop(state);
        self.flight.send_outcome(DirectFlightOutcome::Cancelled);
    }
}

/// Empties `cell` to make the next exec reconnect, unless a session was stored
/// while this call waited for the cell.
///
/// The cell is locked across a connect. A forget that arrives during one
/// waits for it, and the session that connect stores is newer than the wish
/// to forget: dropping it bought nothing but a second handshake. `stores`
/// reads how many sessions have been stored in this cell.
async fn clear_unless_restored_then<T, F, Fut>(
    cell: &sync::Mutex<Option<T>>,
    stores: impl Fn() -> u64,
    on_evicted: F,
) where
    F: FnOnce(T) -> Fut,
    Fut: Future<Output = ()>,
{
    let seen = stores();
    let mut guard = cell.lock().await;
    if stores() == seen
        && let Some(evicted) = guard.take()
    {
        on_evicted(evicted).await;
    }
}

#[cfg(test)]
async fn clear_unless_restored<T>(
    cell: &sync::Mutex<Option<T>>,
    stores: impl Fn() -> u64,
) -> Option<T> {
    let mut removed = None;
    clear_unless_restored_then(cell, stores, |evicted| {
        removed = Some(evicted);
        async {}
    })
    .await;
    removed
}

/// One resolved target's capability probe, shared by concurrent operations.
///
/// The cell makes first contact single-flight: a fan-out that starts several
/// operations for one endpoint does not launch one full probe per operation.
/// Failed probes are not stored, so a transient unreachable result does not
/// make a recovered host look permanently unsupported.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct CapabilityProbeBudget {
    connect: Duration,
    handshake: Duration,
    jump_connect: Option<Duration>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ErrorHop {
    Target,
    Bastion,
}

#[derive(Debug, Clone)]
struct SessionError {
    error: TransportError,
    hop: ErrorHop,
}

impl SessionError {
    fn target(error: TransportError) -> Self {
        Self {
            error,
            hop: ErrorHop::Target,
        }
    }

    fn bastion(error: TransportError) -> Self {
        Self {
            error,
            hop: ErrorHop::Bastion,
        }
    }
}

impl From<ConnectFailure> for SessionError {
    fn from(failure: ConnectFailure) -> Self {
        Self {
            error: failure.error,
            hop: failure.hop,
        }
    }
}

#[derive(Clone)]
enum CapabilityProbeOutcome {
    Ready,
    Failed {
        leader_host: String,
        leader_jump_host: Option<String>,
        hop: ErrorHop,
        error: TransportError,
    },
    Cancelled,
}

struct CapabilityProbeFlight {
    outcome: sync::watch::Receiver<Option<CapabilityProbeOutcome>>,
    tx: sync::watch::Sender<Option<CapabilityProbeOutcome>>,
}

struct CapabilityProbeGuard {
    cell: CapabilityCell,
    budget: CapabilityProbeBudget,
    flight: Arc<CapabilityProbeFlight>,
    finished: bool,
}

fn publish_capability_outcome(flight: &CapabilityProbeFlight, outcome: CapabilityProbeOutcome) {
    flight.tx.send_if_modified(|current| {
        if matches!(current, Some(CapabilityProbeOutcome::Ready)) {
            false
        } else {
            *current = Some(outcome);
            true
        }
    });
}

impl CapabilityProbeGuard {
    fn finish(mut self, outcome: CapabilityProbeOutcome) {
        let mut slot = self
            .cell
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if matches!(outcome, CapabilityProbeOutcome::Ready) || self.cell.value.get().is_some() {
            let drained = mem::take(&mut *slot);
            drop(slot);
            self.finished = true;
            for (_, flight) in drained {
                publish_capability_outcome(&flight, CapabilityProbeOutcome::Ready);
            }
            publish_capability_outcome(&self.flight, CapabilityProbeOutcome::Ready);
            return;
        }
        if slot
            .get(&self.budget)
            .is_some_and(|current| Arc::ptr_eq(current, &self.flight))
        {
            slot.remove(&self.budget);
        }
        drop(slot);
        self.finished = true;
        publish_capability_outcome(&self.flight, outcome);
    }
}

impl Drop for CapabilityProbeGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let mut slot = self
            .cell
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if slot
            .get(&self.budget)
            .is_some_and(|current| Arc::ptr_eq(current, &self.flight))
        {
            slot.remove(&self.budget);
        }
        drop(slot);
        let fallback = if self.cell.value.get().is_some() {
            CapabilityProbeOutcome::Ready
        } else {
            CapabilityProbeOutcome::Cancelled
        };
        publish_capability_outcome(&self.flight, fallback);
    }
}

enum CapabilityProbeAction {
    Cached,
    Wait(sync::watch::Receiver<Option<CapabilityProbeOutcome>>),
    Lead(CapabilityProbeGuard),
}

#[derive(Default)]
struct CapabilitySlot {
    value: OnceLock<Capabilities>,
    in_flight: std_sync::Mutex<HashMap<CapabilityProbeBudget, Arc<CapabilityProbeFlight>>>,
}

type CapabilityCell = Arc<CapabilitySlot>;

impl CapabilitySlot {
    fn begin_probe(cell: &CapabilityCell, budget: CapabilityProbeBudget) -> CapabilityProbeAction {
        let mut slot = cell
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if cell.value.get().is_some() {
            return CapabilityProbeAction::Cached;
        }
        if let Some(flight) = slot.get(&budget) {
            return CapabilityProbeAction::Wait(flight.outcome.clone());
        }
        let (tx, outcome) = sync::watch::channel(None);
        let flight = Arc::new(CapabilityProbeFlight { outcome, tx });
        slot.insert(budget, Arc::clone(&flight));
        CapabilityProbeAction::Lead(CapabilityProbeGuard {
            cell: Arc::clone(cell),
            budget,
            flight,
            finished: false,
        })
    }
}

/// The remembered timeout for `key`, if it is still inside its window.
///
/// The window is three times what the attempt that failed actually cost. See
/// [`SshTransport::session`] for why it is measured rather than derived from
/// the two configured bounds.
fn recall_in_epoch<K: Eq + Hash>(
    memo: &std_sync::Mutex<HashMap<K, Timeout>>,
    key: &K,
    close_epoch: u64,
) -> Option<SessionError> {
    let map = memo.lock().unwrap_or_else(PoisonError::into_inner);
    map.get(key)
        .filter(|seen| seen.epoch == close_epoch && seen.at.elapsed() < seen.cost * 3)
        .map(|seen| SessionError {
            error: seen.error.clone(),
            hop: seen.hop,
        })
}

fn clear_in_epoch<K: Eq + Hash>(
    memo: &std_sync::Mutex<HashMap<K, Timeout>>,
    key: &K,
    close_epoch: u64,
) {
    let mut map = memo.lock().unwrap_or_else(PoisonError::into_inner);
    if map.get(key).is_some_and(|seen| seen.epoch == close_epoch) {
        map.remove(key);
    }
}

fn shared_wait_timeout_error(host: &str, reported: Duration) -> TransportError {
    TransportError::Unreachable {
        host: host.to_owned(),
        message: format!(
            "no answer within {} ms while waiting for shared connection",
            reported.as_millis()
        ),
    }
}

fn step_deadline_and_report(
    phase_deadline: Option<time::Instant>,
    overall_deadline: Option<time::Instant>,
    phase_nominal: Duration,
    overall_budget: Duration,
) -> (Option<time::Instant>, Duration) {
    let deadline = match (phase_deadline, overall_deadline) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };
    let reported = match (phase_deadline, overall_deadline) {
        (Some(a), Some(b)) if b < a => overall_budget,
        (None, Some(_)) => overall_budget,
        _ => phase_nominal,
    };
    (deadline, reported)
}

fn check_direct_wait_outcome(
    outcome: Option<DirectFlightOutcome>,
    timeline: &PhaseTimeline,
    now: time::Instant,
    budget: &DirectAttemptBudget,
    label: &str,
) -> Result<Option<DirectFlightOutcome>, ConnectFailure> {
    if matches!(
        outcome,
        Some(
            DirectFlightOutcome::Closed
                | DirectFlightOutcome::Connected(_)
                | DirectFlightOutcome::Failed { .. }
                | DirectFlightOutcome::Cancelled
        )
    ) {
        return Ok(outcome);
    }
    if let Some((phase, reported)) = budget.exhausted_in_timeline(timeline, now) {
        return Err(ConnectFailure::timed_out(
            phase,
            Duration::ZERO,
            false,
            shared_wait_timeout_error(label, reported),
        ));
    }
    Ok(outcome)
}

fn resolve_cached_capabilities(
    host: &Host,
    capabilities: &Capabilities,
) -> Result<WireCommand, TransportError> {
    capability::check_identity(host, capabilities)?;
    capabilities
        .wire_command_if_supported()
        .ok_or_else(|| TransportError::ExecFailed {
            host: host.name.clone(),
            message: "the host has no supported base64 decoder".to_owned(),
        })
}

fn closed_transport_error(host: &str) -> TransportError {
    TransportError::Unreachable {
        host: host.to_owned(),
        message: "SSH transport is closed".to_owned(),
    }
}

fn relabel_recovery_hints(message: String, leader_label: &str, host: &str) -> String {
    if leader_label == host {
        return message;
    }
    message
        .replace(
            &format!("`spacedeck ping --on {leader_label} --accept-new`"),
            &format!("`spacedeck ping --on {host} --accept-new`"),
        )
        .replace(&format!("`ssh {leader_label}`"), &format!("`ssh {host}`"))
}

fn relabel_direct_error(error: TransportError, leader_label: &str, host: &str) -> TransportError {
    let error = with_error_host(error, host);
    if leader_label == host {
        return error;
    }
    match error {
        TransportError::Unreachable { host: h, message } => TransportError::Unreachable {
            message: relabel_recovery_hints(message, leader_label, &h),
            host: h,
        },
        other => other,
    }
}

fn relabel_jump_mentions(message: String, leader_jump: &str, follower_jump: &str) -> String {
    if leader_jump == follower_jump {
        return message;
    }
    message
        .replace(
            &format!("bastion {leader_jump} "),
            &format!("bastion {follower_jump} "),
        )
        .replace(
            &format!("through bastion {leader_jump},"),
            &format!("through bastion {follower_jump},"),
        )
        .replace(
            &format!("through bastion {leader_jump}:"),
            &format!("through bastion {follower_jump}:"),
        )
}

fn relabel_capability_error(
    error: TransportError,
    hop: ErrorHop,
    leader_host: &str,
    leader_jump_host: Option<&str>,
    follower_host: &str,
    follower_jump_host: Option<&str>,
) -> TransportError {
    match hop {
        ErrorHop::Target => {
            let error = relabel_direct_error(error, leader_host, follower_host);
            if let (Some(lj), Some(fj)) = (leader_jump_host, follower_jump_host)
                && lj != fj
            {
                return match error {
                    TransportError::Unreachable { host, message } => TransportError::Unreachable {
                        host,
                        message: relabel_jump_mentions(message, lj, fj),
                    },
                    TransportError::AuthFailed { host, message } => TransportError::AuthFailed {
                        host,
                        message: relabel_jump_mentions(message, lj, fj),
                    },
                    other => other,
                };
            }
            error
        }
        ErrorHop::Bastion => match (leader_jump_host, follower_jump_host) {
            (Some(lj), Some(fj)) => relabel_direct_error(error, lj, fj),
            _ => error,
        },
    }
}

fn with_error_host(error: TransportError, host: &str) -> TransportError {
    let host = host.to_owned();
    match error {
        TransportError::Unreachable { message, .. } => {
            TransportError::Unreachable { host, message }
        }
        TransportError::AuthFailed { message, .. } => TransportError::AuthFailed { host, message },
        TransportError::ChannelOpenFailed { message, .. } => {
            TransportError::ChannelOpenFailed { host, message }
        }
        TransportError::ExecFailed { message, .. } => TransportError::ExecFailed { host, message },
        TransportError::PostSpawnFailed { message, .. } => {
            TransportError::PostSpawnFailed { host, message }
        }
        TransportError::TimedOut { timeout_ms, .. } => {
            TransportError::TimedOut { host, timeout_ms }
        }
        TransportError::ReadTimedOut { timeout_ms, .. } => {
            TransportError::ReadTimedOut { host, timeout_ms }
        }
    }
}

struct DirectTimeout {
    epoch: u64,
    at: Instant,
    cost: Duration,
    error: TransportError,
    detail: TimeoutDetail,
}

fn recall_direct_in_epoch(
    memo: &std_sync::Mutex<HashMap<(DirectEndpoint, DirectFlightPhase), DirectTimeout>>,
    endpoint: &DirectEndpoint,
    connect_timeout: Duration,
    handshake_timeout: Duration,
    host: &str,
    close_epoch: u64,
) -> Option<(TransportError, TimeoutDetail)> {
    let map = memo.lock().unwrap_or_else(PoisonError::into_inner);
    for phase in DirectFlightPhase::ALL {
        let key = (endpoint.clone(), phase);
        if let Some(seen) = map.get(&key)
            && seen.epoch == close_epoch
            && seen.at.elapsed() < seen.cost * 3
            && seen.detail.covers(connect_timeout, handshake_timeout)
        {
            return Some((with_error_host(seen.error.clone(), host), seen.detail));
        }
    }
    None
}

fn record_direct_in_epoch(
    memo: &std_sync::Mutex<HashMap<(DirectEndpoint, DirectFlightPhase), DirectTimeout>>,
    close_epoch: &AtomicU64,
    expected_epoch: u64,
    endpoint: DirectEndpoint,
    began: Instant,
    failure: &ConnectFailure,
) {
    let Some(detail) = failure.timeout else {
        return;
    };
    if !detail.full_budget {
        return;
    }
    let mut map = memo.lock().unwrap_or_else(PoisonError::into_inner);
    if close_epoch.load(Ordering::Acquire) == expected_epoch {
        let key = (endpoint, detail.phase);
        let replace = match map.get(&key) {
            Some(existing)
                if existing.epoch == expected_epoch
                    && existing.at.elapsed() < existing.cost * 3 =>
            {
                detail.budget >= existing.detail.budget
            }
            _ => true,
        };
        if replace {
            map.insert(
                key,
                DirectTimeout {
                    epoch: expected_epoch,
                    at: Instant::now(),
                    cost: began.elapsed(),
                    error: failure.error.clone(),
                    detail,
                },
            );
        }
    }
}

fn clear_direct_phase_in_epoch(
    memo: &std_sync::Mutex<HashMap<(DirectEndpoint, DirectFlightPhase), DirectTimeout>>,
    endpoint: &DirectEndpoint,
    phase: DirectFlightPhase,
    close_epoch: u64,
) {
    let mut map = memo.lock().unwrap_or_else(PoisonError::into_inner);
    let key = (endpoint.clone(), phase);
    if map.get(&key).is_some_and(|seen| seen.epoch == close_epoch) {
        map.remove(&key);
    }
}

fn clear_direct_in_epoch(
    memo: &std_sync::Mutex<HashMap<(DirectEndpoint, DirectFlightPhase), DirectTimeout>>,
    endpoint: &DirectEndpoint,
    close_epoch: u64,
) {
    let mut map = memo.lock().unwrap_or_else(PoisonError::into_inner);
    for phase in DirectFlightPhase::ALL {
        let key = (endpoint.clone(), phase);
        if map.get(&key).is_some_and(|seen| seen.epoch == close_epoch) {
            map.remove(&key);
        }
    }
}

/// Remembers `failure` against `key`, if waiting for it is what it cost and
/// the transport has not moved past `expected_epoch`.
fn record_in_epoch<K: Eq + Hash>(
    memo: &std_sync::Mutex<HashMap<K, Timeout>>,
    close_epoch: &AtomicU64,
    expected_epoch: u64,
    key: K,
    began: Instant,
    failure: &ConnectFailure,
) {
    if failure.timeout.is_some_and(|detail| detail.full_budget) {
        let mut map = memo.lock().unwrap_or_else(PoisonError::into_inner);
        if close_epoch.load(Ordering::Acquire) == expected_epoch {
            map.insert(
                key,
                Timeout {
                    epoch: expected_epoch,
                    at: Instant::now(),
                    cost: began.elapsed(),
                    error: failure.error.clone(),
                    hop: failure.hop,
                },
            );
        }
    }
}

/// One host's timeout, and what waiting for it cost.
///
/// `cost` is measured rather than read back out of the configuration, because
/// which of the two bounds ran out is a fact about the host and not about the
/// settings: see [`SshTransport::session`].
struct Timeout {
    epoch: u64,
    at: Instant,
    cost: Duration,
    error: TransportError,
    hop: ErrorHop,
}

/// A connection failure, including whether it timed out.
///
/// [`SshTransport::session`] uses this typed distinction for timeout memoization.
/// It does not infer the classification from human-readable error text.
#[derive(Debug)]
struct ConnectFailure {
    error: TransportError,
    timeout: Option<TimeoutDetail>,
    hop: ErrorHop,
}

impl ConnectFailure {
    /// A failure that ran out of time rather than being answered.
    fn timed_out(
        phase: DirectFlightPhase,
        budget: Duration,
        full_budget: bool,
        error: TransportError,
    ) -> Self {
        Self {
            error,
            timeout: Some(TimeoutDetail {
                phase,
                budget,
                full_budget,
            }),
            hop: ErrorHop::Target,
        }
    }

    fn on_bastion(mut self) -> Self {
        self.hop = ErrorHop::Bastion;
        self
    }
}

impl From<TransportError> for ConnectFailure {
    /// Every other way of failing, including everything `?` propagates.
    fn from(error: TransportError) -> Self {
        Self {
            error,
            timeout: None,
            hop: ErrorHop::Target,
        }
    }
}

/// Stops and waits to reap every active `ProxyCommand` process group spawned by this process.
pub async fn stop_active_proxy_commands() {
    proxy_command::stop_all_active().await;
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
    /// [`Self::config`], also asking the server for a host certificate. Used
    /// for a host that a `@cert-authority` line covers.
    certificate_config: Arc<client::Config>,
    ssh_config: SshConfigFile,
    default_user: String,
    /// The absolute program paths a `ProxyCommand` may start.
    proxy_commands: Vec<String>,
    policy: HostKeyPolicy,
    connect_timeout: Duration,
    handshake_timeout: Duration,
    sessions: Arc<sync::Mutex<HashMap<String, SessionCell>>>,
    direct_sessions: Arc<std_sync::Mutex<HashMap<DirectEndpoint, DirectEntry>>>,
    jump_endpoints: sync::Mutex<HashMap<JumpSpec, (DirectEndpoint, u64)>>,
    /// How many sessions each host's cell in `sessions` has been given, so a
    /// forget can tell that one arrived while it waited for the cell.
    session_stores: std_sync::Mutex<HashMap<String, u64>>,
    connections_opened: AtomicUsize,
    shutting_down: AtomicBool,
    close_epoch: AtomicU64,
    close_watch: sync::watch::Sender<u64>,
    connect_gate: std_sync::RwLock<()>,
    owner_tickets: AtomicU64,
    active_handshakes: std_sync::Mutex<HashMap<u64, (u64, Weak<HandshakeCancel>)>>,
    pending_cleanup: CleanupWaiters,
    /// Hosts that timed out and when they were last asked.
    ///
    /// Commands may sweep the same fleet several times. Remembering only
    /// timeouts avoids paying the connect or handshake wait repeatedly during
    /// one command. Fast failures such as refused ports, unresolved names and
    /// unreachable routes are not memoized, so recovered hosts are seen on the
    /// next lookup. A timed-out host remains reported unavailable for the
    /// window, including under `--watch`.
    unreachable: std_sync::Mutex<HashMap<SessionTimeoutKey, Timeout>>,
    /// Timed-out direct and bastion endpoints, shared between direct targets
    /// and `ProxyJump` hops that resolve to the same endpoint.
    ///
    /// The memo is checked after acquiring the per-endpoint pool cell. This lets
    /// the first caller pay the timeout once and answers queued callers without
    /// serially repeating the wait.
    unreachable_direct:
        std_sync::Mutex<HashMap<(DirectEndpoint, DirectFlightPhase), DirectTimeout>>,
    jump_connects: std_sync::Mutex<HashMap<String, JumpConnectLock>>,
    /// Capability probes keyed by resolved target identity, not inventory alias.
    capabilities: sync::Mutex<HashMap<SessionEndpoint, (u64, CapabilityCell)>>,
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

enum BastionChannelError {
    Failure(ConnectFailure),
    BastionDead(ConnectFailure),
}

impl SshTransport {
    /// Builds a transport that resolves aliases through `ssh_config`.
    #[must_use]
    pub fn new(ssh_config: SshConfigFile, default_user: String) -> Self {
        Self {
            config: Arc::new(client_config(false)),
            certificate_config: Arc::new(client_config(true)),
            ssh_config,
            default_user,
            proxy_commands: Vec::new(),
            policy: HostKeyPolicy::Strict,
            connect_timeout: Duration::from_secs(15),
            handshake_timeout: Duration::from_secs(10),
            sessions: Arc::new(sync::Mutex::new(HashMap::new())),
            direct_sessions: Arc::new(std_sync::Mutex::new(HashMap::new())),
            jump_endpoints: sync::Mutex::new(HashMap::new()),
            session_stores: std_sync::Mutex::new(HashMap::new()),
            connections_opened: AtomicUsize::new(0),
            shutting_down: AtomicBool::new(false),
            close_epoch: AtomicU64::new(0),
            close_watch: sync::watch::channel(0).0,
            connect_gate: std_sync::RwLock::new(()),
            owner_tickets: AtomicU64::new(0),
            active_handshakes: std_sync::Mutex::new(HashMap::new()),
            pending_cleanup: Arc::new(std_sync::Mutex::new(Vec::new())),
            unreachable: std_sync::Mutex::new(HashMap::new()),
            unreachable_direct: std_sync::Mutex::new(HashMap::new()),
            jump_connects: std_sync::Mutex::new(HashMap::new()),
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

    /// Grants the programs a `ProxyCommand` may start: `[ssh] proxy_commands`.
    ///
    /// Each entry is an absolute path, compared with the command's first
    /// word exactly as `~/.ssh/config` writes it. The default grants nothing,
    /// and a host whose configuration names a `ProxyCommand` is then refused
    /// rather than reached some other way.
    #[must_use]
    pub fn with_proxy_commands(mut self, programs: Vec<String>) -> Self {
        self.proxy_commands = programs;
        self
    }

    /// The programs a `ProxyCommand` may start on this transport.
    ///
    /// Readable for the same reason as [`Self::host_key_policy`]: a face can
    /// assert that its configuration, and nothing else, produced the grant.
    #[must_use]
    pub fn proxy_commands(&self) -> &[String] {
        &self.proxy_commands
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
        self.unreachable
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self.unreachable_direct
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self
    }

    /// Sets the SSH handshake deadline after a successful dial.
    ///
    /// This is separate from [`with_connect_timeout`](Self::with_connect_timeout).
    /// A loaded host may accept TCP promptly but need longer for key exchange.
    /// Handshake timeouts are memoized separately from dial failures.
    #[must_use]
    pub fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self.unreachable
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self.unreachable_direct
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self
    }

    /// Resolves what an inventory host's `addr` means.
    ///
    /// A `ProxyCommand` is part of the target only when its program is
    /// granted and the host may execute: a `no-exec` host is in the inventory
    /// to be seen and synced, and nothing is started on this machine for it.
    #[must_use]
    pub fn resolve(&self, host: &Host) -> ResolvedTarget {
        let mut target =
            self.ssh_config
                .resolve_granting(&host.addr, &self.default_user, &self.proxy_commands);
        if host.is_no_exec() {
            let indirect = target.proxy_jump.as_ref().is_some_and(|jump| {
                self.ssh_config
                    .resolve_with_overrides(
                        &jump.host,
                        &self.default_user,
                        &self.proxy_commands,
                        jump.user.as_deref(),
                        jump.port,
                    )
                    .proxy_command
                    .is_some()
            });
            if target.proxy_command.take().is_some() || indirect {
                target.unresolved.push(format!(
                    "{} is tagged {NO_EXEC_TAG}, and spacedeck starts no ProxyCommand for a \
                     {NO_EXEC_TAG} host; remove the tag in the inventory if the host may be \
                     operated on",
                    host.name
                ));
            }
        }
        target
    }

    /// The OpenSSH argv for an interactive login on `host`.
    ///
    /// Shared by the cockpit's `s` action and the `shell` verb. OpenSSH provides
    /// the pty, job control, forwarding and `~/.ssh/config` behavior needed for
    /// an interactive shell. The argv preserves the alias so `Host` settings
    /// still apply, and resolves the user using spacedeck's `defaults.user`
    /// fallback rather than OpenSSH's local-account default.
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

    fn full_session_endpoint(
        &self,
        target: &ResolvedTarget,
    ) -> Result<SessionEndpoint, TransportError> {
        let bastion = match &target.proxy_jump {
            Some(jump) => Some(DirectEndpoint::from_target(&self.resolve_jump(jump)?)),
            None => None,
        };
        Ok(SessionEndpoint {
            target: DirectEndpoint::from_target(target),
            bastion,
        })
    }

    fn session_store_count(&self, host: &str) -> u64 {
        self.session_stores
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(host)
            .copied()
            .unwrap_or(0)
    }

    fn jump_connect_slot(
        &self,
        host: &str,
        close_epoch: u64,
    ) -> Result<Arc<JumpConnectSlot>, TransportError> {
        let mut map = self
            .jump_connects
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.close_epoch.load(Ordering::Acquire) != close_epoch {
            return Err(closed_transport_error(host));
        }
        let entry = map
            .entry(host.to_owned())
            .or_insert_with(|| (close_epoch, Arc::new(JumpConnectSlot::new())));
        if entry.0 != close_epoch {
            *entry = (close_epoch, Arc::new(JumpConnectSlot::new()));
        }
        Ok(Arc::clone(&entry.1))
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_expired_jump_wait<F: Future<Output = sync::OwnedMutexGuard<()>>>(
        &self,
        target: &JumpWaitTarget<'_>,
        reported: Duration,
        version_rx: sync::watch::Receiver<u64>,
        lock_fut: &mut Pin<Box<F>>,
        accounted: &mut [Duration; 4],
        seen_phases: &mut [bool; 4],
        budget: &mut DirectAttemptBudget,
    ) -> Result<JumpConnectAccess, TransportError> {
        if self.close_epoch.load(Ordering::Acquire) > target.close_epoch {
            return Err(closed_transport_error(target.host));
        }
        if let Some(existing) = self
            .reuse_host_session(
                target.cell,
                target.host,
                target.endpoint,
                target.close_epoch,
            )
            .await?
        {
            return Ok(JumpConnectAccess::Reused(existing));
        }
        if let Some(guard) = poll_ready_once(lock_fut) {
            target
                .slot
                .spend_and_inspect(accounted, seen_phases, budget);
            drop(version_rx);
            return Ok(JumpConnectAccess::Acquired {
                guard: JumpConnectGuard::start(guard, Arc::clone(target.slot)),
                waited: true,
            });
        }
        Err(shared_wait_timeout_error(target.host, reported))
    }

    async fn acquire_jump_connect_lock(
        &self,
        cell: &SessionCell,
        host: &str,
        endpoint: &SessionEndpoint,
        budget: &mut DirectAttemptBudget,
        close_epoch: u64,
    ) -> Result<JumpConnectAccess, TransportError> {
        let slot = self.jump_connect_slot(host, close_epoch)?;
        if let Ok(guard) = Arc::clone(&slot.lock).try_lock_owned() {
            return Ok(JumpConnectAccess::Acquired {
                guard: JumpConnectGuard::start(guard, slot),
                waited: false,
            });
        }
        let target = JumpWaitTarget {
            cell,
            slot: &slot,
            host,
            endpoint,
            close_epoch,
        };
        let mut closed = self.close_watch.subscribe();
        let (mut version_rx, mut accounted) = slot.subscribe_waiter();
        let mut seen_phases = [false; 4];
        let mut lock_fut = Box::pin(Arc::clone(&slot.lock).lock_owned());
        loop {
            let _ = version_rx.borrow_and_update();
            let (active_phase, now) =
                slot.spend_and_inspect(&mut accounted, &mut seen_phases, budget);
            if self.close_epoch.load(Ordering::Acquire) > close_epoch {
                return Err(closed_transport_error(host));
            }
            let (step_deadline, reported) =
                match jump_wait_step(active_phase, seen_phases, budget, now) {
                    Ok(step) => step,
                    Err(reported) => {
                        return self
                            .finish_expired_jump_wait(
                                &target,
                                reported,
                                version_rx,
                                &mut lock_fut,
                                &mut accounted,
                                &mut seen_phases,
                                budget,
                            )
                            .await;
                    }
                };
            let step = async {
                tokio::select! {
                    biased;
                    _ = closed.wait_for(|&epoch| epoch > close_epoch) => {
                        Err(closed_transport_error(host))
                    }
                    guard = &mut lock_fut => Ok(Some(guard)),
                    _ = version_rx.changed() => Ok(None),
                }
            };
            let waited = if let Some(deadline) = step_deadline {
                if let Ok(result) = time::timeout_at(deadline, step).await {
                    result?
                } else {
                    slot.spend_and_inspect(&mut accounted, &mut seen_phases, budget);
                    return self
                        .finish_expired_jump_wait(
                            &target,
                            reported,
                            version_rx,
                            &mut lock_fut,
                            &mut accounted,
                            &mut seen_phases,
                            budget,
                        )
                        .await;
                }
            } else {
                step.await?
            };
            slot.spend_and_inspect(&mut accounted, &mut seen_phases, budget);
            if let Some(guard) = waited {
                drop(version_rx);
                return Ok(JumpConnectAccess::Acquired {
                    guard: JumpConnectGuard::start(guard, slot),
                    waited: true,
                });
            }
        }
    }

    async fn reuse_host_session(
        &self,
        cell: &SessionCell,
        host: &str,
        endpoint: &SessionEndpoint,
        close_epoch: u64,
    ) -> Result<Option<Session>, TransportError> {
        let guard = cell.lock().await;
        if self.close_epoch.load(Ordering::Acquire) != close_epoch {
            return Err(closed_transport_error(host));
        }
        Ok(guard
            .as_ref()
            .filter(|existing| {
                existing.close_epoch == close_epoch
                    && &existing.endpoint == endpoint
                    && existing.session.is_usable()
            })
            .map(|existing| Arc::clone(&existing.session)))
    }

    async fn direct_host_session(
        &self,
        cell: &SessionCell,
        host: &Host,
        target: &ResolvedTarget,
        endpoint: SessionEndpoint,
        close_epoch: u64,
    ) -> Result<Session, TransportError> {
        for _ in 0..2 {
            if let Some(existing) = self
                .reuse_host_session(cell, &host.name, &endpoint, close_epoch)
                .await?
            {
                return Ok(existing);
            }
            let pending = DirectOwner::Pending(self.owner_tickets.fetch_add(1, Ordering::Relaxed));
            let (fresh, _) = self
                .direct_session(target, &host.name, pending.clone(), close_epoch)
                .await
                .map_err(|failure| failure.error)?;
            let mut pending_guard = PendingOwnerGuard {
                transport: self,
                endpoint: endpoint.target.clone(),
                session: Arc::clone(&fresh),
                pending,
                armed: true,
            };
            let old_session = {
                let mut guard = cell.lock().await;
                if self.close_epoch.load(Ordering::Acquire) != close_epoch {
                    drop(guard);
                    drop(pending_guard);
                    disconnect_if_last(fresh).await;
                    return Err(closed_transport_error(&host.name));
                }
                if let Some(existing) = guard.as_ref()
                    && existing.close_epoch == close_epoch
                    && existing.endpoint == endpoint
                    && Arc::ptr_eq(&existing.session, &fresh)
                    && existing.session.is_usable()
                {
                    drop(guard);
                    drop(pending_guard);
                    return Ok(fresh);
                }
                if !fresh.is_usable()
                    || !self.commit_direct_owner(
                        &endpoint.target,
                        &fresh,
                        pending_guard.pending(),
                        DirectOwner::Host(host.name.clone()),
                    )
                {
                    drop(guard);
                    drop(pending_guard);
                    disconnect_if_last(fresh).await;
                    if self.close_epoch.load(Ordering::Acquire) != close_epoch {
                        return Err(closed_transport_error(&host.name));
                    }
                    continue;
                }
                pending_guard.disarm();
                let direct_endpoint = endpoint.target.clone();
                let replaced = guard.replace(PooledSession {
                    endpoint: endpoint.clone(),
                    direct_endpoint: Some(direct_endpoint.clone()),
                    session: Arc::clone(&fresh),
                    close_epoch,
                });
                *self
                    .session_stores
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .entry(host.name.clone())
                    .or_default() += 1;
                replaced.map(|old| {
                    if let Some(old_direct) = old.direct_endpoint
                        && old_direct != direct_endpoint
                    {
                        let _ = self.release_direct_owner(
                            &old_direct,
                            &DirectOwner::Host(host.name.clone()),
                            Some(&old.session),
                        );
                    }
                    old.session
                })
            };
            if let Some(old) = old_session {
                disconnect_if_last(old).await;
            }
            return Ok(fresh);
        }
        Err(TransportError::Unreachable {
            host: host.name.clone(),
            message: "SSH session closed before it could be used".to_owned(),
        })
    }

    /// Returns a live session for `host`, connecting if there is not one.
    #[cfg(test)]
    async fn session(&self, host: &Host) -> Result<Session, TransportError> {
        let close_epoch = self.close_epoch.load(Ordering::Acquire);
        self.session_in_epoch(host, close_epoch)
            .await
            .map_err(|failure| failure.error)
    }

    async fn session_in_epoch(
        &self,
        host: &Host,
        close_epoch: u64,
    ) -> Result<Session, SessionError> {
        if self.shutting_down.load(Ordering::Acquire)
            || self.close_epoch.load(Ordering::Acquire) != close_epoch
        {
            return Err(SessionError::target(closed_transport_error(&host.name)));
        }
        let target = self.checked_target(host).map_err(SessionError::target)?;
        let endpoint = self
            .full_session_endpoint(&target)
            .map_err(SessionError::bastion)?;
        let cell: SessionCell = {
            let mut map = self.sessions.lock().await;
            Arc::clone(map.entry(host.name.clone()).or_default())
        };
        match &target.proxy_jump {
            Some(jump) => {
                self.jump_host_session(&cell, host, &target, jump, endpoint, close_epoch)
                    .await
            }
            None => self
                .direct_host_session(&cell, host, &target, endpoint, close_epoch)
                .await
                .map_err(SessionError::target),
        }
    }

    fn check_jump_certificates(
        &self,
        host_name: &str,
        target: &ResolvedTarget,
        jump: &JumpSpec,
    ) -> Result<(), ConnectFailure> {
        let bastion_target = self
            .resolve_jump(jump)
            .map_err(|err| ConnectFailure::from(err).on_bastion())?;
        if bastion_target.proxy_command.is_some() {
            let now = unix_now();
            refuse_unusable_certificates(&bastion_target, now).map_err(|message| {
                ConnectFailure::from(TransportError::AuthFailed {
                    host: jump.host.clone(),
                    message,
                })
                .on_bastion()
            })?;
            refuse_unusable_certificates(target, now).map_err(|message| {
                ConnectFailure::from(TransportError::AuthFailed {
                    host: host_name.to_owned(),
                    message,
                })
            })?;
        }
        Ok(())
    }

    async fn prepare_jump_bastion(
        &self,
        host_name: &str,
        target: &ResolvedTarget,
        jump: &JumpSpec,
        close_epoch: u64,
    ) -> Result<(Session, DirectEndpoint, bool), SessionError> {
        self.check_jump_certificates(host_name, target, jump)
            .map_err(SessionError::from)?;
        self.jump_session(jump, close_epoch)
            .await
            .map_err(SessionError::from)
    }

    async fn jump_host_session(
        &self,
        cell: &SessionCell,
        host: &Host,
        target: &ResolvedTarget,
        jump: &JumpSpec,
        endpoint: SessionEndpoint,
        close_epoch: u64,
    ) -> Result<Session, SessionError> {
        if let Some(existing) = self
            .reuse_host_session(cell, &host.name, &endpoint, close_epoch)
            .await
            .map_err(SessionError::target)?
        {
            return Ok(existing);
        }

        let memo_key = SessionTimeoutKey {
            host: host.name.clone(),
            endpoint: endpoint.clone(),
            jump_host: Some(jump.host.clone()),
            connect_timeout: self.effective_connect_timeout(target),
            handshake_timeout: self.handshake_timeout,
        };
        // The window is three times the failed attempt's actual duration.
        // Either the dial or handshake can time out, so deriving it from one
        // configured bound could under- or over-cache the other failure.
        if let Some(error) = recall_in_epoch(&self.unreachable, &memo_key, close_epoch) {
            return Err(error);
        }

        let bastion_conn = self
            .prepare_jump_bastion(&host.name, target, jump, close_epoch)
            .await?;

        let mut target_budget = DirectAttemptBudget::new(
            self.effective_connect_timeout(target),
            self.handshake_timeout,
        );
        let jump_guard = match self
            .acquire_jump_connect_lock(cell, &host.name, &endpoint, &mut target_budget, close_epoch)
            .await
            .map_err(SessionError::target)?
        {
            JumpConnectAccess::Reused(existing) => return Ok(existing),
            JumpConnectAccess::Acquired { guard, waited } => {
                if waited {
                    target_budget.mark_waited();
                }
                guard
            }
        };
        if let Some(existing) = self
            .reuse_host_session(cell, &host.name, &endpoint, close_epoch)
            .await
            .map_err(SessionError::target)?
        {
            return Ok(existing);
        }
        if let Some(error) = recall_in_epoch(&self.unreachable, &memo_key, close_epoch) {
            return Err(error);
        }
        if let Some((_, reported)) = target_budget.exhausted_for(DirectFlightPhase::Dialing) {
            return Err(SessionError::target(TransportError::Unreachable {
                host: host.name.clone(),
                message: format!(
                    "no answer within {} ms while waiting for shared connection",
                    reported.as_millis()
                ),
            }));
        }

        let began = Instant::now();
        let fresh = match self
            .connect_via_jump(
                target,
                jump,
                bastion_conn,
                &host.name,
                &jump_guard,
                target_budget,
                close_epoch,
            )
            .await
        {
            Ok(session) => {
                clear_in_epoch(&self.unreachable, &memo_key, close_epoch);
                Arc::new(session)
            }
            Err(failure) => {
                record_in_epoch(
                    &self.unreachable,
                    &self.close_epoch,
                    close_epoch,
                    memo_key,
                    began,
                    &failure,
                );
                return Err(SessionError::from(failure));
            }
        };

        self.store_jump_session(cell, &host.name, endpoint, fresh, close_epoch)
            .await
            .map_err(SessionError::target)
    }

    async fn store_jump_session(
        &self,
        cell: &SessionCell,
        host_name: &str,
        endpoint: SessionEndpoint,
        fresh: Session,
        close_epoch: u64,
    ) -> Result<Session, TransportError> {
        let old_session = {
            let mut guard = cell.lock().await;
            if self.close_epoch.load(Ordering::Acquire) != close_epoch {
                drop(guard);
                disconnect_if_last(fresh).await;
                return Err(closed_transport_error(host_name));
            }
            let replaced = guard.replace(PooledSession {
                endpoint,
                direct_endpoint: None,
                session: Arc::clone(&fresh),
                close_epoch,
            });
            *self
                .session_stores
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(host_name.to_owned())
                .or_default() += 1;
            replaced.map(|old| {
                if let Some(old_direct) = old.direct_endpoint {
                    let _ = self.release_direct_owner(
                        &old_direct,
                        &DirectOwner::Host(host_name.to_owned()),
                        Some(&old.session),
                    );
                } else {
                    old.session.mark_retired();
                }
                old.session
            })
        };
        if let Some(old) = old_session {
            disconnect_if_last(old).await;
        }
        Ok(fresh)
    }

    fn effective_connect_timeout(&self, target: &ResolvedTarget) -> Duration {
        target
            .connect_timeout
            .map_or(self.connect_timeout, |limit| {
                limit.min(self.connect_timeout)
            })
    }

    async fn evict_host_sessions(&self, retired: &Session, close_epoch: u64) {
        if let Ok(handle) = runtime::Handle::try_current() {
            let mut done = spawn_evict_host_sessions(
                Arc::clone(&self.sessions),
                &self.pending_cleanup,
                close_epoch,
                &handle,
                Arc::downgrade(retired),
            );
            let _ = done.wait_for(|finished| *finished).await;
        } else {
            evict_host_sessions_in(&self.sessions, retired).await;
        }
    }

    /// Drops a host's pooled session if it is still `failed`.
    async fn forget_session(&self, host: &str, failed: &Session) {
        let cell = {
            let map = self.sessions.lock().await;
            map.get(host).cloned()
        };
        let mut evicted_epoch = None;
        if let Some(cell) = cell {
            let mut guard = cell.lock().await;
            if guard
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(&current.session, failed))
                && let Some(old) = guard.take()
            {
                if let Some(endpoint) = &old.direct_endpoint {
                    self.forget_direct_session_cell(endpoint, failed);
                    evicted_epoch = Some(old.close_epoch);
                }
                old.session.mark_retired();
            }
        }
        if let Some(close_epoch) = evicted_epoch {
            self.evict_host_sessions(failed, close_epoch).await;
        }
    }

    fn get_direct_cell(&self, endpoint: &DirectEndpoint) -> Option<DirectCellPruneGuard<'_>> {
        let mut map = self
            .direct_sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let entry = map.get_mut(endpoint)?;
        entry.refs += 1;
        Some(DirectCellPruneGuard {
            map: &self.direct_sessions,
            endpoint: endpoint.clone(),
            cell: Arc::clone(&entry.cell),
        })
    }

    fn get_or_insert_direct_cell(
        &self,
        endpoint: &DirectEndpoint,
        close_epoch: u64,
    ) -> Option<DirectCellPruneGuard<'_>> {
        let mut map = self
            .direct_sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.close_epoch.load(Ordering::Acquire) != close_epoch {
            return None;
        }
        let entry = map.entry(endpoint.clone()).or_insert_with(|| DirectEntry {
            cell: DirectCell::default(),
            refs: 0,
        });
        entry.refs += 1;
        Some(DirectCellPruneGuard {
            map: &self.direct_sessions,
            endpoint: endpoint.clone(),
            cell: Arc::clone(&entry.cell),
        })
    }

    #[cfg(test)]
    fn is_direct_session_current(&self, endpoint: &DirectEndpoint, session: &Session) -> bool {
        let Some(prune) = self.get_direct_cell(endpoint) else {
            return false;
        };
        matches!(
            &*prune.cell.lock().unwrap_or_else(PoisonError::into_inner),
            DirectCellState::Ready(current) if Arc::ptr_eq(&current.session, session)
        )
    }

    fn commit_direct_owner(
        &self,
        endpoint: &DirectEndpoint,
        session: &Session,
        pending: &DirectOwner,
        committed: DirectOwner,
    ) -> bool {
        let Some(prune) = self.get_direct_cell(endpoint) else {
            return false;
        };
        let mut state = prune.cell.lock().unwrap_or_else(PoisonError::into_inner);
        if let DirectCellState::Ready(current) = &mut *state
            && Arc::ptr_eq(&current.session, session)
            && current.session.is_usable()
        {
            current.owners.remove(pending);
            current.owners.insert(committed);
            return true;
        }
        false
    }

    fn forget_direct_session_cell(&self, endpoint: &DirectEndpoint, failed: &Session) -> bool {
        if let Some(prune) = self.get_direct_cell(endpoint) {
            let mut state = prune.cell.lock().unwrap_or_else(PoisonError::into_inner);
            if matches!(
                &*state,
                DirectCellState::Ready(current) if Arc::ptr_eq(&current.session, failed)
            ) {
                failed.mark_retired();
                *state = DirectCellState::Empty;
                return true;
            }
        }
        false
    }

    fn forget_direct_session(&self, endpoint: &DirectEndpoint, failed: &Session) {
        if self.forget_direct_session_cell(endpoint, failed)
            && let Ok(handle) = runtime::Handle::try_current()
        {
            spawn_evict_host_sessions(
                Arc::clone(&self.sessions),
                &self.pending_cleanup,
                self.close_epoch.load(Ordering::Acquire),
                &handle,
                Arc::downgrade(failed),
            );
        }
    }

    fn release_direct_owner(
        &self,
        endpoint: &DirectEndpoint,
        owner: &DirectOwner,
        expected: Option<&Session>,
    ) -> Option<Session> {
        let prune = self.get_direct_cell(endpoint)?;
        let mut state = prune.cell.lock().unwrap_or_else(PoisonError::into_inner);
        let should_take = match &mut *state {
            DirectCellState::Ready(current)
                if expected.is_none_or(|session| Arc::ptr_eq(&current.session, session)) =>
            {
                current.owners.remove(owner);
                current.owners.is_empty()
            }
            _ => false,
        };
        if should_take
            && let DirectCellState::Ready(pooled) =
                mem::replace(&mut *state, DirectCellState::Empty)
        {
            pooled.session.mark_retired();
            return Some(pooled.session);
        }
        None
    }

    /// Drops a host's pooled session, so the next exec reconnects. A session
    /// that a reconnect stores while this call waits for it is kept.
    pub(crate) async fn forget(&self, host: &str) {
        let cell = {
            let map = self.sessions.lock().await;
            map.get(host).cloned()
        };
        if let Some(cell) = cell {
            let mut evicted_direct = None;
            clear_unless_restored_then(
                &cell,
                || self.session_store_count(host),
                |old| {
                    if let Some(endpoint) = &old.direct_endpoint {
                        self.forget_direct_session_cell(endpoint, &old.session);
                        old.session.mark_retired();
                        evicted_direct = Some((old.session, old.close_epoch));
                    } else {
                        old.session.mark_retired();
                    }
                    async {}
                },
            )
            .await;
            if let Some((retired, close_epoch)) = evicted_direct {
                self.evict_host_sessions(&retired, close_epoch).await;
            }
        }
    }

    fn checked_target(&self, host: &Host) -> Result<ResolvedTarget, TransportError> {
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
        Ok(target)
    }

    async fn reconnect_dead_bastion(
        &self,
        target: &ResolvedTarget,
        jump: &JumpSpec,
        label: &str,
        budget: &DirectAttemptBudget,
        close_epoch: u64,
    ) -> Result<(Session, DirectEndpoint), ConnectFailure> {
        self.check_jump_certificates(label, target, jump)?;
        let (fresh, fresh_endpoint, _) = if budget.enforce_deadline
            && let Some(deadline) = budget.deadline
        {
            match time::timeout_at(deadline, self.jump_session(jump, close_epoch)).await {
                Ok(result) => result?,
                Err(_) => {
                    return Err(ConnectFailure::timed_out(
                        DirectFlightPhase::Dialing,
                        Duration::ZERO,
                        false,
                        shared_wait_timeout_error(label, budget.overall_budget),
                    ));
                }
            }
        } else {
            self.jump_session(jump, close_epoch).await?
        };
        Ok((fresh, fresh_endpoint))
    }

    /// Connects to a resolved target through an established bastion session.
    #[allow(clippy::too_many_arguments)]
    async fn connect_via_jump(
        &self,
        target: &ResolvedTarget,
        jump: &JumpSpec,
        bastion_conn: (Session, DirectEndpoint, bool),
        label: &str,
        jump_guard: &JumpConnectGuard,
        mut budget: DirectAttemptBudget,
        close_epoch: u64,
    ) -> Result<LiveSession, ConnectFailure> {
        let (bastion, bastion_endpoint, reused) = bastion_conn;
        let mut close_rx = self.close_watch.subscribe();
        let wait_closed = async {
            let _ = close_rx.wait_for(|&epoch| epoch > close_epoch).await;
        };
        let connect_through_bastion = async {
            let dial_started = time::Instant::now();
            let (bastion, channel) = match self
                .open_bastion_channel(&bastion, target, label, jump, budget, close_epoch)
                .await
            {
                Ok(channel) => (bastion, channel),
                Err(BastionChannelError::Failure(failure)) => return Err(failure),
                Err(BastionChannelError::BastionDead(failure)) => {
                    self.forget_direct_session(&bastion_endpoint, &bastion);
                    drop(bastion);
                    if !reused || self.close_epoch.load(Ordering::Acquire) != close_epoch {
                        return Err(failure);
                    }
                    budget.spend_phase(DirectFlightPhase::Dialing, dial_started.elapsed());
                    let (retry_timeout, full_retry) =
                        budget.phase_bound(DirectFlightPhase::Dialing);
                    if retry_timeout.is_zero() && !full_retry {
                        return Err(ConnectFailure::timed_out(
                            DirectFlightPhase::Dialing,
                            retry_timeout,
                            false,
                            TransportError::Unreachable {
                                host: label.to_owned(),
                                message: format!(
                                    "bastion {} did not open {} within {} ms",
                                    jump.host,
                                    host_port(&target.hostname, target.port),
                                    budget.nominal(DirectFlightPhase::Dialing).as_millis()
                                ),
                            },
                        ));
                    }
                    jump_guard.pause_phase();
                    let (fresh, fresh_endpoint) = self
                        .reconnect_dead_bastion(target, jump, label, &budget, close_epoch)
                        .await?;
                    jump_guard.set_phase(DirectFlightPhase::Dialing);
                    match self
                        .open_bastion_channel(&fresh, target, label, jump, budget, close_epoch)
                        .await
                    {
                        Ok(channel) => (fresh, channel),
                        Err(BastionChannelError::Failure(retry_failure)) => {
                            return Err(retry_failure);
                        }
                        Err(BastionChannelError::BastionDead(retry_failure)) => {
                            self.forget_direct_session(&fresh_endpoint, &fresh);
                            return Err(retry_failure);
                        }
                    }
                }
            };
            jump_guard.set_phase(DirectFlightPhase::Handshaking);
            let (handshake_cancel, abort_rx) = HandshakeCancel::new();
            let mut cancel_guard =
                HandshakeCancelGuard::new(self, Arc::clone(&handshake_cancel), close_epoch);
            let mut session = self
                .handshake_through_bastion(
                    channel,
                    target,
                    label,
                    jump,
                    handshake_cancel,
                    abort_rx,
                    budget,
                )
                .await?;
            jump_guard.set_phase(DirectFlightPhase::Authenticating);
            self.authenticate_through_bastion(&mut session, target, label, jump, budget)
                .await?;
            cancel_guard.disarm();
            Ok::<_, ConnectFailure>((session, bastion))
        };
        let (session, bastion) = tokio::select! {
            biased;
            () = wait_closed => return Err(closed_transport_error(label).into()),
            result = connect_through_bastion => result?,
        };
        self.connections_opened.fetch_add(1, Ordering::Relaxed);
        Ok(LiveSession::tunnelled(session, bastion))
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_proxy_stream<'a>(
        &'a self,
        argv: &[String],
        program: &str,
        label: &str,
        flight_stop: Option<&'a DirectFlight>,
        handshake_cancel: &Arc<HandshakeCancel>,
        abort_rx: sync::oneshot::Receiver<()>,
        close_epoch: u64,
    ) -> Result<
        (
            AbortableStream<proxy_command::ProxyStream>,
            proxy_command::Supervisor,
            CancelStop<'a>,
            HandshakeCancelGuard<'a>,
        ),
        ConnectFailure,
    > {
        let _connect_gate = self
            .connect_gate
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        if self.shutting_down.load(Ordering::Acquire)
            || self.close_epoch.load(Ordering::Acquire) != close_epoch
        {
            return Err(closed_transport_error(label).into());
        }
        let (stream, supervisor) =
            proxy_command::spawn(argv).map_err(|error| TransportError::Unreachable {
                host: label.to_owned(),
                message: format!("ProxyCommand {program} could not be started: {error}"),
            })?;
        let stop_handle = supervisor.stop_handle();
        self.record_proxy_cleanup(
            close_epoch,
            supervisor.reaped_handle(),
            Arc::clone(&stop_handle),
        );
        let cancel_stop = CancelStop::new(Arc::clone(&stop_handle), flight_stop);
        let stream =
            AbortableStream::with_on_cancel(stream, handshake_cancel, abort_rx, Some(stop_handle));
        let cancel_guard =
            HandshakeCancelGuard::new(self, Arc::clone(handshake_cancel), close_epoch);
        Ok((stream, supervisor, cancel_stop, cancel_guard))
    }

    async fn finish_proxy_handshake_error(
        target: &ResolvedTarget,
        program: &str,
        label: &str,
        error: &russh::Error,
        verdict: &AtomicU8,
        verdict_file: &std_sync::Mutex<Option<PathBuf>>,
        supervisor: proxy_command::Supervisor,
    ) -> ConnectFailure {
        // A command that is failing by itself is given a moment to
        // say why and exit with its own status.
        let ended = supervisor.finish(proxy_command::EXIT_GRACE).await;
        let ending = command_ending(ended.as_ref());
        let (known_host, known_port) = target.verification_host_port();
        let scope = verification_scope(target, None);
        let kh_hint = target_known_hosts_hint(target, verdict_file);
        TransportError::Unreachable {
            host: label.to_owned(),
            message: format!(
                "through ProxyCommand {program}: {}{ending}",
                describe_failure(
                    error,
                    verdict,
                    label,
                    known_host,
                    known_port,
                    scope,
                    kh_hint.as_ref(),
                )
            ),
        }
        .into()
    }

    async fn finish_proxy_handshake_timeout(
        program: &str,
        label: &str,
        bound: Duration,
        full_bound: bool,
        supervisor: proxy_command::Supervisor,
    ) -> ConnectFailure {
        // A handshake cut off part-way can leave russh holding the
        // stream, so the command is killed rather than left to it.
        let ended = supervisor.finish(Duration::ZERO).await;
        let ending = command_ending(ended.as_ref());
        let stopped = if ended.is_some() {
            "was stopped"
        } else {
            "was killed but has not ended yet"
        };
        ConnectFailure::timed_out(
            DirectFlightPhase::ProxyHandshaking,
            bound,
            full_bound,
            TransportError::Unreachable {
                host: label.to_owned(),
                message: format!(
                    "ProxyCommand {program} did not complete the SSH handshake within {} \
                     ms, and {stopped}.{ending}",
                    bound.as_millis()
                ),
            },
        )
    }

    /// Starts the granted `ProxyCommand` and negotiates SSH over its standard
    /// input and output.
    #[allow(clippy::too_many_arguments)]
    async fn connect_through_command<'a>(
        &'a self,
        target: &ResolvedTarget,
        endpoint: &DirectEndpoint,
        argv: &[String],
        label: &str,
        flight_stop: Option<&'a DirectFlight>,
        budget: DirectAttemptBudget,
        close_epoch: u64,
    ) -> Result<ConnectedDirect<'a>, ConnectFailure> {
        let program = argv.first().map_or("", String::as_str);
        // A relay such as `tsh proxy ssh` answers an expired login by starting
        // a new one, in a browser nobody is watching. A certificate that
        // cannot authenticate is refused first, so that nothing is started.
        refuse_unusable_certificates(target, unix_now()).map_err(|message| {
            TransportError::AuthFailed {
                host: label.to_owned(),
                message,
            }
        })?;
        let (bound, full_bound) = budget.phase_bound(DirectFlightPhase::ProxyHandshaking);
        if bound.is_zero() && !full_bound {
            let nominal = budget
                .nominal(DirectFlightPhase::ProxyHandshaking)
                .as_millis();
            return Err(ConnectFailure::timed_out(
                DirectFlightPhase::ProxyHandshaking,
                bound,
                false,
                TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "ProxyCommand {program} did not complete the SSH handshake within {nominal} ms"
                    ),
                },
            ));
        }

        let verdict = Arc::new(AtomicU8::new(KeyVerdict::Silent.as_u8()));
        let verdict_file = Arc::new(std_sync::Mutex::new(None));
        let (handshake_cancel, abort_rx) = HandshakeCancel::new();
        let (stream, supervisor, mut cancel_stop, cancel_guard) = self.spawn_proxy_stream(
            argv,
            program,
            label,
            flight_stop,
            &handshake_cancel,
            abort_rx,
            close_epoch,
        )?;
        let (stop_handle, reaped) = (supervisor.stop_handle(), supervisor.reaped_handle());
        let (verifier, config) = self.key_verifier(
            target,
            &verdict,
            &verdict_file,
            Arc::clone(&handshake_cancel),
        );
        // The command does the dialling, out of sight, so one bound covers
        // its dial and the handshake that follows. Every failure from here on
        // ends the command and waits for it to be reaped.
        let mut session =
            match time::timeout(bound, client::connect_stream(config, stream, verifier)).await {
                Ok(Ok(session)) => {
                    clear_direct_phase_in_epoch(
                        &self.unreachable_direct,
                        endpoint,
                        DirectFlightPhase::ProxyHandshaking,
                        close_epoch,
                    );
                    if let Some(flight) = flight_stop {
                        flight.set_phase(DirectFlightPhase::Authenticating);
                    }
                    session
                }
                Ok(Err(error)) => {
                    handshake_cancel.mark_cancelled();
                    cancel_stop.disarm();
                    return Err(Self::finish_proxy_handshake_error(
                        target,
                        program,
                        label,
                        &error,
                        &verdict,
                        &verdict_file,
                        supervisor,
                    )
                    .await);
                }
                Err(_) => {
                    handshake_cancel.cancel();
                    cancel_stop.disarm();
                    return Err(Self::finish_proxy_handshake_timeout(
                        program, label, bound, full_bound, supervisor,
                    )
                    .await);
                }
            };
        if let Err(failure) = self
            .authenticate_within_timeout(&mut session, target, label, budget)
            .await
        {
            handshake_cancel.cancel();
            cancel_stop.disarm();
            drop(session);
            supervisor.finish(Duration::ZERO).await;
            return Err(failure);
        }
        // From here the command lives as long as the session: its supervisor
        // ends it when russh drops the stream.
        self.connections_opened.fetch_add(1, Ordering::Relaxed);
        Ok(ConnectedDirect {
            handle: session,
            cancel_guard,
            cancel_stop: Some(cancel_stop),
            proxy_stop: Some(stop_handle),
            proxy_reaped: Some(reaped),
        })
    }

    /// The verifier for one connection to `target`, and the client
    /// configuration to connect with.
    ///
    /// A host certificate is asked for only where a `@cert-authority` line
    /// covers the host. Asking everywhere would have a server that holds a
    /// certificate present it to a client with no authority to check it
    /// against, and refuse a host whose plain key is on file.
    fn key_verifier(
        &self,
        target: &ResolvedTarget,
        verdict: &Arc<AtomicU8>,
        verdict_file: &Arc<std_sync::Mutex<Option<PathBuf>>>,
        cancel: Arc<HandshakeCancel>,
    ) -> (KeyVerifier, Arc<client::Config>) {
        let (known_host, known_port) = target.verification_host_port();
        let host = known_host.to_owned();
        let authority_files = authority_files(target);
        let config = if Authorities::load(&authority_files, &host, known_port).any() {
            &self.certificate_config
        } else {
            &self.config
        };
        let verifier = KeyVerifier {
            host,
            port: known_port,
            policy: self.policy,
            learn_timeout: self.handshake_timeout,
            verdict: Arc::clone(verdict),
            verdict_file: Arc::clone(verdict_file),
            cancel,
            authority_files,
        };
        (verifier, Arc::clone(config))
    }

    /// Authenticates to the tunnelled target under the handshake timeout.
    async fn authenticate_through_bastion(
        &self,
        session: &mut Handle<KeyVerifier>,
        target: &ResolvedTarget,
        label: &str,
        jump: &JumpSpec,
        budget: DirectAttemptBudget,
    ) -> Result<(), ConnectFailure> {
        let (timeout, full_budget) = budget.phase_bound(DirectFlightPhase::Authenticating);
        if timeout.is_zero() && !full_budget {
            return Err(ConnectFailure::timed_out(
                DirectFlightPhase::Authenticating,
                timeout,
                false,
                TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "through bastion {}, then authentication did not finish within {} ms",
                        jump.host,
                        budget
                            .nominal(DirectFlightPhase::Authenticating)
                            .as_millis()
                    ),
                },
            ));
        }
        match time::timeout(timeout, authenticate(session, target, label)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(error.into()),
            Err(_) => Err(ConnectFailure::timed_out(
                DirectFlightPhase::Authenticating,
                timeout,
                full_budget,
                TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "through bastion {}, then authentication did not finish within {} ms",
                        jump.host,
                        timeout.as_millis()
                    ),
                },
            )),
        }
    }

    fn spawn_channel_open<F, Fut>(
        &self,
        session: &Session,
        close_epoch: u64,
        open_fn: F,
    ) -> ChannelOpenReceiver
    where
        F: FnOnce(Arc<client::Handle<KeyVerifier>>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Channel<Msg>, russh::Error>> + Send + 'static,
    {
        let handle_for_open = Arc::clone(&session.handle);
        let handle_for_close = Arc::clone(&session.handle);
        let session_for_guard = Arc::downgrade(session);
        let session_for_close = Arc::downgrade(session);
        let session_for_rx = Arc::clone(session);
        let mut close_rx = self.close_watch.subscribe();
        let mut dropped_rx = session.subscribe_dropped();
        let (done_tx, done_rx) = sync::watch::channel(false);
        self.record_cleanup(close_epoch, done_rx);
        let done = SetOnDrop(done_tx);
        let state = Arc::new(AtomicU8::new(CHANNEL_OPEN_PENDING));
        let state_for_task = Arc::clone(&state);
        let state_for_guard = Arc::clone(&state);
        let (open_tx, open_rx) = sync::oneshot::channel();
        let runtime = runtime::Handle::current();
        runtime.spawn(async move {
            let _done = done;
            let abandoned = ChannelOpenTaskGuard {
                session: session_for_guard,
                state: state_for_guard,
            };
            let already_closed = *close_rx.borrow() > close_epoch;
            let started = !already_closed
                && !open_tx.is_closed()
                && state_for_task
                    .compare_exchange(
                        CHANNEL_OPEN_PENDING,
                        CHANNEL_OPEN_ACTIVE,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    )
                    .is_ok()
                && !open_tx.is_closed();
            let mut closed_during_open = false;
            let opened = if started {
                let open_fut = open_fn(handle_for_open);
                tokio::pin!(open_fut);
                tokio::select! {
                    biased;
                    _ = close_rx.wait_for(|&epoch| epoch > close_epoch) => {
                        closed_during_open = true;
                        None
                    }
                    _ = dropped_rx.wait_for(|&dropped| dropped) => None,
                    opened = &mut open_fut => Some(opened),
                }
            } else {
                None
            };
            if closed_during_open {
                if let Some(session) = session_for_close.upgrade() {
                    session.mark_retired();
                    session.stop_proxy();
                }
                let _ = time::timeout(
                    proxy_command::EXIT_GRACE,
                    handle_for_close.disconnect(Disconnect::ByApplication, "", "en"),
                )
                .await;
            }
            if let Some(opened) = opened {
                let abandoned_channel = if open_tx.is_closed() {
                    opened.ok()
                } else {
                    match open_tx.send(opened) {
                        Ok(()) => None,
                        Err(unsent) => unsent.ok(),
                    }
                };
                if let Some(channel) = abandoned_channel {
                    close_abandoned_channel(channel).await;
                }
            }
            drop(abandoned);
        });
        ChannelOpenReceiver {
            rx: Some(open_rx),
            session: session_for_rx,
            state,
            runtime,
            sessions: Arc::clone(&self.sessions),
            direct_sessions: Arc::clone(&self.direct_sessions),
            pending_cleanup: Arc::clone(&self.pending_cleanup),
            close_epoch,
            delivered: false,
        }
    }

    fn spawn_bastion_channel_open(
        &self,
        bastion: &Session,
        target: &ResolvedTarget,
        close_epoch: u64,
    ) -> ChannelOpenReceiver {
        let target_host = strip_brackets(&target.hostname).to_owned();
        let target_port = u32::from(target.port);
        self.spawn_channel_open(bastion, close_epoch, move |handle| async move {
            handle
                .channel_open_direct_tcpip(target_host, target_port, "127.0.0.1".to_owned(), 0)
                .await
        })
    }

    fn spawn_exec_channel_open(&self, session: &Session, close_epoch: u64) -> ChannelOpenReceiver {
        self.spawn_channel_open(session, close_epoch, |handle| async move {
            handle.channel_open_session().await
        })
    }

    /// Opens the direct TCP channel to the resolved target on the shared bastion.
    async fn open_bastion_channel(
        &self,
        bastion: &Session,
        target: &ResolvedTarget,
        label: &str,
        jump: &JumpSpec,
        budget: DirectAttemptBudget,
        close_epoch: u64,
    ) -> Result<ChannelStream<Msg>, BastionChannelError> {
        // A direct-tcpip channel on the bastion is the transport for the real
        // session: the target's SSH handshake happens inside it, so the bastion
        // never sees the credentials used on the far side.
        let (timeout, full_budget) = budget.phase_bound(DirectFlightPhase::Dialing);
        if timeout.is_zero() && !full_budget {
            return Err(BastionChannelError::Failure(ConnectFailure::timed_out(
                DirectFlightPhase::Dialing,
                timeout,
                false,
                TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "bastion {} did not open {} within {} ms",
                        jump.host,
                        host_port(&target.hostname, target.port),
                        budget.nominal(DirectFlightPhase::Dialing).as_millis()
                    ),
                },
            )));
        }
        let open_rx = self.spawn_bastion_channel_open(bastion, target, close_epoch);
        match time::timeout(timeout, open_rx.recv()).await {
            Ok(Some(Ok(channel))) => {
                if self.close_epoch.load(Ordering::Acquire) != close_epoch {
                    self.spawn_close_abandoned_channel(channel, close_epoch);
                    return Err(BastionChannelError::Failure(
                        closed_transport_error(label).into(),
                    ));
                }
                Ok(channel.into_stream())
            }
            Ok(Some(Err(error))) => {
                if self.close_epoch.load(Ordering::Acquire) != close_epoch {
                    return Err(BastionChannelError::Failure(
                        closed_transport_error(label).into(),
                    ));
                }
                let bastion_dead =
                    !bastion.is_usable() || !matches!(error, russh::Error::ChannelOpenFailure(_));
                let failure: ConnectFailure = TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!("bastion {} could not reach it: {error}", jump.host),
                }
                .into();
                if bastion_dead {
                    Err(BastionChannelError::BastionDead(failure))
                } else {
                    Err(BastionChannelError::Failure(failure))
                }
            }
            Ok(None) => {
                if self.close_epoch.load(Ordering::Acquire) != close_epoch {
                    return Err(BastionChannelError::Failure(
                        closed_transport_error(label).into(),
                    ));
                }
                Err(BastionChannelError::BastionDead(
                    TransportError::Unreachable {
                        host: label.to_owned(),
                        message: format!("bastion {} closed before opening a channel", jump.host),
                    }
                    .into(),
                ))
            }
            Err(_) => {
                let failure = ConnectFailure::timed_out(
                    DirectFlightPhase::Dialing,
                    timeout,
                    full_budget,
                    TransportError::Unreachable {
                        host: label.to_owned(),
                        message: format!(
                            "bastion {} did not open {} within {} ms",
                            jump.host,
                            host_port(&target.hostname, target.port),
                            timeout.as_millis()
                        ),
                    },
                );
                if bastion.is_usable() {
                    Err(BastionChannelError::Failure(failure))
                } else {
                    Err(BastionChannelError::BastionDead(failure))
                }
            }
        }
    }

    /// Negotiates SSH to the target inside the established bastion channel.
    #[allow(clippy::too_many_arguments)]
    async fn handshake_through_bastion(
        &self,
        channel: ChannelStream<Msg>,
        target: &ResolvedTarget,
        label: &str,
        jump: &JumpSpec,
        handshake_cancel: Arc<HandshakeCancel>,
        abort_rx: sync::oneshot::Receiver<()>,
        budget: DirectAttemptBudget,
    ) -> Result<Handle<KeyVerifier>, ConnectFailure> {
        let (timeout, full_budget) = budget.phase_bound(DirectFlightPhase::Handshaking);
        if timeout.is_zero() && !full_budget {
            return Err(ConnectFailure::timed_out(
                DirectFlightPhase::Handshaking,
                timeout,
                false,
                TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "reached through bastion {}, then did not finish the SSH \
                         handshake within {} ms",
                        jump.host,
                        budget.nominal(DirectFlightPhase::Handshaking).as_millis()
                    ),
                },
            ));
        }
        let verdict = Arc::new(AtomicU8::new(KeyVerdict::Silent.as_u8()));
        let verdict_file = Arc::new(std_sync::Mutex::new(None));
        let stream = AbortableStream::new(channel, &handshake_cancel, abort_rx);
        let (verifier, config) =
            self.key_verifier(target, &verdict, &verdict_file, handshake_cancel);
        let connecting = client::connect_stream(config, stream, verifier);
        // The dial itself was the bastion's `direct-tcpip` open above, which
        // has its own error. What is left here is the handshake, so it takes
        // the handshake's bound.
        match time::timeout(timeout, connecting).await {
            Ok(Ok(s)) => Ok(s),
            Ok(Err(e)) => {
                let (known_host, known_port) = target.verification_host_port();
                let scope = verification_scope(target, Some(&jump.host));
                let kh_hint = target_known_hosts_hint(target, &verdict_file);
                Err(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "through bastion {}: {}",
                        jump.host,
                        describe_failure(
                            &e,
                            &verdict,
                            label,
                            known_host,
                            known_port,
                            scope,
                            kh_hint.as_ref(),
                        )
                    ),
                }
                .into())
            }
            Err(_) => Err(ConnectFailure::timed_out(
                DirectFlightPhase::Handshaking,
                timeout,
                full_budget,
                TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "reached through bastion {}, then did not finish the SSH \
                         handshake within {} ms",
                        jump.host,
                        timeout.as_millis()
                    ),
                },
            )),
        }
    }

    fn take_direct_action(
        cell: &DirectCell,
        owner: &DirectOwner,
        initial_phase: DirectFlightPhase,
        close_epoch: &AtomicU64,
        expected_epoch: u64,
    ) -> (DirectAction, Option<Session>) {
        let mut cell_state = cell.lock().unwrap_or_else(PoisonError::into_inner);
        if close_epoch.load(Ordering::Acquire) != expected_epoch {
            return (DirectAction::Closed, None);
        }
        let mut evicted = None;
        if let DirectCellState::Ready(existing) = &mut *cell_state {
            if existing.session.is_usable() {
                existing.owners.insert(owner.clone());
                return (DirectAction::Reuse(Arc::clone(&existing.session)), None);
            }
            if let DirectCellState::Ready(old) =
                mem::replace(&mut *cell_state, DirectCellState::Empty)
            {
                old.session.mark_retired();
                evicted = Some(old.session);
            }
        }
        let action = match &*cell_state {
            DirectCellState::Connecting(flight) => DirectAction::Wait(Arc::clone(flight)),
            DirectCellState::Empty | DirectCellState::Ready(_) => {
                let (tx, rx) = sync::watch::channel(None);
                let (phase, _) =
                    sync::watch::channel(PhaseTimeline::new(initial_phase, time::Instant::now()));
                let flight = Arc::new(DirectFlight {
                    outcome: rx,
                    tx,
                    phase,
                    stop: std_sync::Mutex::new(None),
                    closed: AtomicBool::new(false),
                });
                *cell_state = DirectCellState::Connecting(Arc::clone(&flight));
                DirectAction::Lead(DirectFlightGuard {
                    cell: Arc::clone(cell),
                    flight,
                    finished: false,
                })
            }
        };
        (action, evicted)
    }

    async fn wait_direct_flight_outcome(
        &self,
        flight: &DirectFlight,
        wait: &DirectFlightWait<'_>,
        budget: &mut DirectAttemptBudget,
    ) -> Result<Option<DirectFlightOutcome>, ConnectFailure> {
        let mut rx = flight.outcome.clone();
        let mut phase_rx = flight.phase.subscribe();
        let mut accounted = time::Instant::now();
        loop {
            let timeline = *phase_rx.borrow_and_update();
            let now = time::Instant::now();
            timeline.spend_between(accounted, now, budget);
            accounted = now;
            if let Some(outcome) =
                check_direct_wait_outcome(rx.borrow().clone(), &timeline, now, budget, wait.label)?
            {
                return Ok(Some(outcome));
            }
            let phase = timeline.current;
            let (step_deadline, reported_budget) = step_deadline_and_report(
                now.checked_add(budget.remaining_for(phase)),
                budget.deadline,
                budget.nominal(phase),
                budget.overall_budget,
            );
            let step = async {
                let phase_closed = tokio::select! {
                    biased;
                    result = rx.wait_for(Option::is_some) => {
                        return Some(result.ok().and_then(|value| value.clone()));
                    }
                    changed = phase_rx.changed() => changed.is_err(),
                };
                phase_closed.then(|| rx.borrow().clone())
            };
            let result = if let Some(deadline) = step_deadline {
                if let Ok(result) = time::timeout_at(deadline, step).await {
                    result
                } else {
                    let latest = *phase_rx.borrow_and_update();
                    latest.spend_between(accounted, time::Instant::now(), budget);
                    if let Some(outcome) = rx.borrow().clone() {
                        return Ok(Some(outcome));
                    }
                    return Err(ConnectFailure::timed_out(
                        latest.current,
                        budget.remaining_for(latest.current),
                        false,
                        shared_wait_timeout_error(wait.label, reported_budget),
                    ));
                }
            } else {
                step.await
            };
            let latest = *phase_rx.borrow_and_update();
            let finished = time::Instant::now();
            latest.spend_between(accounted, finished, budget);
            accounted = finished;
            let checked = check_direct_wait_outcome(
                result.clone().flatten(),
                &latest,
                finished,
                budget,
                wait.label,
            )?;
            if result.is_some() {
                return Ok(checked);
            }
        }
    }

    async fn await_direct_flight(
        &self,
        cell: &DirectCell,
        flight: Arc<DirectFlight>,
        wait: &DirectFlightWait<'_>,
        budget: &mut DirectAttemptBudget,
    ) -> Option<Result<(Session, bool), ConnectFailure>> {
        let outcome = match self.wait_direct_flight_outcome(&flight, wait, budget).await {
            Ok(outcome) => outcome,
            Err(failure) => return Some(Err(failure)),
        };
        budget.mark_waited();
        match outcome {
            Some(DirectFlightOutcome::Closed) => {
                Some(Err(closed_transport_error(wait.label).into()))
            }
            Some(DirectFlightOutcome::Connected(weak_session)) => {
                let Some(session) = weak_session.upgrade() else {
                    return (self.close_epoch.load(Ordering::Acquire) != wait.close_epoch)
                        .then(|| Err(closed_transport_error(wait.label).into()));
                };
                let mut cell_state = cell.lock().unwrap_or_else(PoisonError::into_inner);
                if self.close_epoch.load(Ordering::Acquire) != wait.close_epoch {
                    return Some(Err(closed_transport_error(wait.label).into()));
                }
                if let DirectCellState::Ready(current) = &mut *cell_state
                    && Arc::ptr_eq(&current.session, &session)
                    && current.session.is_usable()
                {
                    current.owners.insert(wait.owner.clone());
                    return Some(Ok((session, true)));
                }
                None
            }
            Some(DirectFlightOutcome::Failed {
                leader_label,
                error,
                timeout,
            }) => {
                if self.close_epoch.load(Ordering::Acquire) != wait.close_epoch {
                    return Some(Err(closed_transport_error(wait.label).into()));
                }
                let covers_waiter = timeout.is_none_or(|detail| {
                    detail.covers(budget.nominal_connect, budget.nominal_handshake)
                });
                covers_waiter.then(|| {
                    Err(ConnectFailure {
                        error: relabel_direct_error(error, &leader_label, wait.label),
                        timeout: None,
                        hop: ErrorHop::Target,
                    })
                })
            }
            Some(DirectFlightOutcome::Cancelled) | None => {
                (self.close_epoch.load(Ordering::Acquire) != wait.close_epoch)
                    .then(|| Err(closed_transport_error(wait.label).into()))
            }
        }
    }

    async fn connect_direct_flight<'a>(
        &'a self,
        flight: &'a DirectFlight,
        resolved: &ResolvedTarget,
        endpoint: &DirectEndpoint,
        label: &str,
        budget: DirectAttemptBudget,
        close_epoch: u64,
    ) -> Option<Result<ConnectedDirect<'a>, ConnectFailure>> {
        let mut closed_rx = flight.outcome.clone();
        let wait_closed = async {
            let _ = closed_rx
                .wait_for(|outcome| matches!(outcome, Some(DirectFlightOutcome::Closed)))
                .await;
        };
        let connect_future = async {
            match &resolved.proxy_command {
                Some(argv) => {
                    self.connect_through_command(
                        resolved,
                        endpoint,
                        argv,
                        label,
                        Some(flight),
                        budget,
                        close_epoch,
                    )
                    .await
                }
                None => {
                    self.connect_direct(
                        resolved,
                        endpoint,
                        label,
                        Some(flight),
                        budget,
                        close_epoch,
                    )
                    .await
                }
            }
        };
        tokio::select! {
            biased;
            () = wait_closed => None,
            result = connect_future => Some(result),
        }
    }

    async fn lead_direct_flight(
        &self,
        mut leader: DirectFlightGuard,
        lead: DirectFlightLead<'_>,
    ) -> Result<(Session, bool), ConnectFailure> {
        if let Some((error, detail)) = recall_direct_in_epoch(
            &self.unreachable_direct,
            &lead.endpoint,
            lead.budget.nominal_connect,
            lead.budget.nominal_handshake,
            lead.label,
            lead.close_epoch,
        ) {
            leader.finish_failed(lead.label, error.clone(), Some(detail));
            return Err(error.into());
        }
        if let Some((phase, reported)) = lead.budget.exhausted_for(lead.initial_phase) {
            drop(leader);
            return Err(ConnectFailure::timed_out(
                phase,
                lead.budget.remaining_for(phase),
                false,
                TransportError::Unreachable {
                    host: lead.label.to_owned(),
                    message: format!(
                        "no answer within {} ms while waiting for shared connection",
                        reported.as_millis()
                    ),
                },
            ));
        }

        let began = Instant::now();
        let flight = Arc::clone(&leader.flight);
        let Some(connected) = self
            .connect_direct_flight(
                &flight,
                lead.resolved,
                &lead.endpoint,
                lead.label,
                lead.budget,
                lead.close_epoch,
            )
            .await
        else {
            leader.finish_closed();
            return Err(closed_transport_error(lead.label).into());
        };
        match connected {
            Ok(mut connected) => {
                clear_direct_in_epoch(&self.unreachable_direct, &lead.endpoint, lead.close_epoch);
                let session = Arc::new(LiveSession::direct_with_proxy(
                    connected.handle,
                    connected.proxy_stop,
                    connected.proxy_reaped,
                ));
                if let Err(unused) = leader.finish_connected(
                    Arc::clone(&session),
                    lead.owner,
                    &self.close_epoch,
                    lead.close_epoch,
                    &mut connected.cancel_guard,
                    connected.cancel_stop.as_mut(),
                ) {
                    drop(session);
                    disconnect_if_last(unused).await;
                    drop(connected.cancel_guard);
                    return Err(closed_transport_error(lead.label).into());
                }
                Ok((session, false))
            }
            Err(failure) => {
                if self.close_epoch.load(Ordering::Acquire) != lead.close_epoch {
                    leader.finish_closed();
                    return Err(closed_transport_error(lead.label).into());
                }
                record_direct_in_epoch(
                    &self.unreachable_direct,
                    &self.close_epoch,
                    lead.close_epoch,
                    lead.endpoint,
                    began,
                    &failure,
                );
                leader.finish_failed(lead.label, failure.error.clone(), failure.timeout);
                Err(failure)
            }
        }
    }

    async fn direct_session(
        &self,
        resolved: &ResolvedTarget,
        label: &str,
        owner: DirectOwner,
        close_epoch: u64,
    ) -> Result<(Session, bool), ConnectFailure> {
        let endpoint = DirectEndpoint::from_target(resolved);
        let connect_timeout = self.effective_connect_timeout(resolved);
        let initial_phase = if resolved.proxy_command.is_some() {
            DirectFlightPhase::ProxyHandshaking
        } else {
            DirectFlightPhase::Dialing
        };
        let mut budget = DirectAttemptBudget::new(connect_timeout, self.handshake_timeout);

        loop {
            if let Some((phase, reported)) = budget.exhausted_for(initial_phase) {
                return Err(ConnectFailure::timed_out(
                    phase,
                    budget.remaining_for(phase),
                    false,
                    TransportError::Unreachable {
                        host: label.to_owned(),
                        message: format!(
                            "no answer within {} ms while waiting for shared connection",
                            reported.as_millis()
                        ),
                    },
                ));
            }
            let Some(prune) = self.get_or_insert_direct_cell(&endpoint, close_epoch) else {
                return Err(closed_transport_error(label).into());
            };

            let (action, evicted) = Self::take_direct_action(
                &prune.cell,
                &owner,
                initial_phase,
                &self.close_epoch,
                close_epoch,
            );
            if let Some(old) = evicted {
                disconnect_if_last(old).await;
            }

            match action {
                DirectAction::Closed => return Err(closed_transport_error(label).into()),
                DirectAction::Reuse(session) => return Ok((session, true)),
                DirectAction::Wait(flight) => {
                    let wait = DirectFlightWait {
                        owner: &owner,
                        label,
                        close_epoch,
                    };
                    if let Some(result) = self
                        .await_direct_flight(&prune.cell, flight, &wait, &mut budget)
                        .await
                    {
                        return result;
                    }
                }
                DirectAction::Lead(leader) => {
                    return self
                        .lead_direct_flight(
                            leader,
                            DirectFlightLead {
                                resolved,
                                label,
                                owner,
                                endpoint,
                                initial_phase,
                                budget,
                                close_epoch,
                            },
                        )
                        .await;
                }
            }
        }
    }

    /// Returns a live session to a bastion, connecting if there is not one,
    /// together with its canonical endpoint and whether it came from the pool.
    async fn jump_session(
        &self,
        jump: &JumpSpec,
        close_epoch: u64,
    ) -> Result<(Session, DirectEndpoint, bool), ConnectFailure> {
        let resolved = self
            .resolve_jump(jump)
            .map_err(|error| ConnectFailure::from(error).on_bastion())?;
        let endpoint = DirectEndpoint::from_target(&resolved);
        let owner = DirectOwner::Jump(jump.clone());
        for _ in 0..2 {
            let pending = DirectOwner::Pending(self.owner_tickets.fetch_add(1, Ordering::Relaxed));
            let (session, reused) = self
                .direct_session(&resolved, &jump.host, pending.clone(), close_epoch)
                .await
                .map_err(|failure| ConnectFailure::from(failure.error).on_bastion())?;
            let mut pending_guard = PendingOwnerGuard {
                transport: self,
                endpoint: endpoint.clone(),
                session: Arc::clone(&session),
                pending,
                armed: true,
            };
            let previous = {
                let mut jump_map = self.jump_endpoints.lock().await;
                if self.close_epoch.load(Ordering::Acquire) != close_epoch {
                    drop(jump_map);
                    drop(pending_guard);
                    disconnect_if_last(session).await;
                    return Err(
                        ConnectFailure::from(closed_transport_error(&jump.host)).on_bastion()
                    );
                }
                if !session.is_usable()
                    || !self.commit_direct_owner(
                        &endpoint,
                        &session,
                        pending_guard.pending(),
                        owner.clone(),
                    )
                {
                    drop(jump_map);
                    drop(pending_guard);
                    disconnect_if_last(session).await;
                    if self.close_epoch.load(Ordering::Acquire) != close_epoch {
                        return Err(
                            ConnectFailure::from(closed_transport_error(&jump.host)).on_bastion()
                        );
                    }
                    continue;
                }
                pending_guard.disarm();
                jump_map.insert(jump.clone(), (endpoint.clone(), close_epoch))
            };
            if let Some((old_endpoint, _)) = previous
                && old_endpoint != endpoint
                && let Some(evicted) = self.release_direct_owner(&old_endpoint, &owner, None)
            {
                disconnect_if_last(evicted).await;
            }
            return Ok((session, endpoint, reused));
        }
        Err(ConnectFailure::from(TransportError::Unreachable {
            host: jump.host.clone(),
            message: "SSH bastion session closed before it could be used".to_owned(),
        })
        .on_bastion())
    }

    /// Opens a plain TCP connection and authenticates on it.
    async fn connect_direct<'a>(
        &'a self,
        target: &ResolvedTarget,
        endpoint: &DirectEndpoint,
        label: &str,
        flight: Option<&'a DirectFlight>,
        budget: DirectAttemptBudget,
        close_epoch: u64,
    ) -> Result<ConnectedDirect<'a>, ConnectFailure> {
        let verdict = Arc::new(AtomicU8::new(KeyVerdict::Silent.as_u8()));
        let verdict_file = Arc::new(std_sync::Mutex::new(None));
        let (handshake_cancel, abort_rx) = HandshakeCancel::new();
        let (verifier, config) = self.key_verifier(
            target,
            &verdict,
            &verdict_file,
            Arc::clone(&handshake_cancel),
        );

        // russh's `client::connect` is `TcpStream::connect` followed by
        // `connect_stream`, under one timeout. The two steps are inlined here
        // so they can carry separate bounds: the dial is "is this machine on",
        // which is fast and decisive, and the handshake is "is it too busy to
        // talk yet", which is neither. Sharing one bound made the second wear
        // the first one's sentence — "no answer within 1000 ms" about a host
        // that answered in one.
        let cancel_guard =
            HandshakeCancelGuard::new(self, Arc::clone(&handshake_cancel), close_epoch);
        if handshake_cancel.is_cancelled() {
            return Err(closed_transport_error(label).into());
        }
        let stream = self
            .dial_direct(target, label, &handshake_cancel, budget, close_epoch)
            .await?;
        clear_direct_phase_in_epoch(
            &self.unreachable_direct,
            endpoint,
            DirectFlightPhase::Dialing,
            close_epoch,
        );
        if let Some(active) = flight {
            active.set_phase(DirectFlightPhase::Handshaking);
        }
        let stream = AbortableStream::new(stream, &handshake_cancel, abort_rx);
        let mut session = self
            .handshake_direct(
                target,
                label,
                stream,
                config,
                verifier,
                &verdict,
                &verdict_file,
                budget,
            )
            .await?;
        clear_direct_phase_in_epoch(
            &self.unreachable_direct,
            endpoint,
            DirectFlightPhase::Handshaking,
            close_epoch,
        );
        if let Some(active) = flight {
            active.set_phase(DirectFlightPhase::Authenticating);
        }
        self.authenticate_within_timeout(&mut session, target, label, budget)
            .await?;
        self.connections_opened.fetch_add(1, Ordering::Relaxed);
        Ok(ConnectedDirect {
            handle: session,
            cancel_guard,
            cancel_stop: None,
            proxy_stop: None,
            proxy_reaped: None,
        })
    }

    fn spawn_direct_dial(
        &self,
        literal: Option<SocketAddr>,
        hostname: String,
        port: u16,
        label: &str,
        handshake_cancel: &Arc<HandshakeCancel>,
        close_epoch: u64,
    ) -> Result<DirectDial, ConnectFailure> {
        let _connect_gate = self
            .connect_gate
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        if self.shutting_down.load(Ordering::Acquire)
            || self.close_epoch.load(Ordering::Acquire) != close_epoch
            || handshake_cancel.is_cancelled()
        {
            return Err(closed_transport_error(label).into());
        }
        let slot: Arc<std_sync::Mutex<Option<TcpStream>>> = Arc::new(std_sync::Mutex::new(None));
        let slot_for_task = Arc::clone(&slot);
        let cancel_for_task = Arc::clone(handshake_cancel);
        let (done_tx, done_rx) = sync::watch::channel(false);
        let done = SetOnDrop(done_tx);
        self.record_cleanup(close_epoch, done_rx);
        let task = tokio::spawn(async move {
            let _done = done;
            if cancel_for_task.is_cancelled() {
                return Err(None);
            }
            let connected = match literal {
                Some(address) => TcpStream::connect(address).await,
                None => TcpStream::connect((hostname, port)).await,
            };
            match connected {
                Ok(stream) => {
                    let mut guard = slot_for_task.lock().unwrap_or_else(PoisonError::into_inner);
                    if cancel_for_task.is_cancelled() {
                        return Err(None);
                    }
                    *guard = Some(stream);
                    drop(guard);
                    if cancel_for_task.is_cancelled() {
                        drop(
                            slot_for_task
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner)
                                .take(),
                        );
                        return Err(None);
                    }
                    Ok(())
                }
                Err(error) => Err(Some(error)),
            }
        });
        let abort_handle = task.abort_handle();
        let slot_for_cancel = Arc::clone(&slot);
        handshake_cancel.set_drop_stream(Box::new(move || {
            abort_handle.abort();
            drop(
                slot_for_cancel
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take(),
            );
        }));
        Ok(DirectDial { task, slot })
    }

    /// Dials the target's TCP port under the connect timeout.
    async fn dial_direct(
        &self,
        target: &ResolvedTarget,
        label: &str,
        handshake_cancel: &Arc<HandshakeCancel>,
        budget: DirectAttemptBudget,
        close_epoch: u64,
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
        let (timeout, full_budget) = budget.phase_bound(DirectFlightPhase::Dialing);
        if timeout.is_zero() && !full_budget {
            return Err(ConnectFailure::timed_out(
                DirectFlightPhase::Dialing,
                timeout,
                false,
                TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "no answer within {} ms",
                        budget.nominal(DirectFlightPhase::Dialing).as_millis()
                    ),
                },
            ));
        }
        let DirectDial { mut task, slot } = self.spawn_direct_dial(
            literal,
            strip_brackets(&target.hostname).to_owned(),
            target.port,
            label,
            handshake_cancel,
            close_epoch,
        )?;
        let stream = match time::timeout(timeout, &mut task).await {
            Ok(Ok(Ok(()))) => {
                let Some(stream) = slot.lock().unwrap_or_else(PoisonError::into_inner).take()
                else {
                    return Err(closed_transport_error(label).into());
                };
                stream
            }
            Ok(Ok(Err(Some(e)))) => {
                return Err(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!("{}: {e}", host_port(&target.hostname, target.port)),
                }
                .into());
            }
            Ok(Ok(Err(None)) | Err(_)) => {
                if handshake_cancel.is_cancelled() {
                    return Err(closed_transport_error(label).into());
                }
                return Err(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "{}: TCP dial aborted",
                        host_port(&target.hostname, target.port)
                    ),
                }
                .into());
            }
            Err(_) => {
                task.abort();
                drop(slot.lock().unwrap_or_else(PoisonError::into_inner).take());
                return Err(ConnectFailure::timed_out(
                    DirectFlightPhase::Dialing,
                    timeout,
                    full_budget,
                    TransportError::Unreachable {
                        host: label.to_owned(),
                        message: format!("no answer within {} ms", timeout.as_millis()),
                    },
                ));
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
    #[allow(clippy::too_many_arguments)]
    async fn handshake_direct<R>(
        &self,
        target: &ResolvedTarget,
        label: &str,
        stream: R,
        config: Arc<client::Config>,
        verifier: KeyVerifier,
        verdict: &AtomicU8,
        verdict_file: &std_sync::Mutex<Option<PathBuf>>,
        budget: DirectAttemptBudget,
    ) -> Result<Handle<KeyVerifier>, ConnectFailure>
    where
        R: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (timeout, full_budget) = budget.phase_bound(DirectFlightPhase::Handshaking);
        if timeout.is_zero() && !full_budget {
            return Err(ConnectFailure::timed_out(
                DirectFlightPhase::Handshaking,
                timeout,
                false,
                TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "answered, then did not finish the SSH handshake within {} ms",
                        budget.nominal(DirectFlightPhase::Handshaking).as_millis()
                    ),
                },
            ));
        }
        let connecting = client::connect_stream(config, stream, verifier);
        match time::timeout(timeout, connecting).await {
            Ok(Ok(s)) => Ok(s),
            Ok(Err(e)) => {
                let (known_host, known_port) = target.verification_host_port();
                let scope = verification_scope(target, None);
                let kh_hint = target_known_hosts_hint(target, verdict_file);
                Err(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: describe_failure(
                        &e,
                        verdict,
                        label,
                        known_host,
                        known_port,
                        scope,
                        kh_hint.as_ref(),
                    ),
                }
                .into())
            }
            Err(_) => Err(ConnectFailure::timed_out(
                DirectFlightPhase::Handshaking,
                timeout,
                full_budget,
                TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "answered, then did not finish the SSH handshake within {} ms",
                        timeout.as_millis()
                    ),
                },
            )),
        }
    }

    /// Authenticates a handshaken session under the handshake timeout.
    async fn authenticate_within_timeout(
        &self,
        session: &mut Handle<KeyVerifier>,
        target: &ResolvedTarget,
        label: &str,
        budget: DirectAttemptBudget,
    ) -> Result<(), ConnectFailure> {
        let (timeout, full_budget) = budget.phase_bound(DirectFlightPhase::Authenticating);
        if timeout.is_zero() && !full_budget {
            return Err(ConnectFailure::timed_out(
                DirectFlightPhase::Authenticating,
                timeout,
                false,
                TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "SSH authentication did not finish within {} ms",
                        budget
                            .nominal(DirectFlightPhase::Authenticating)
                            .as_millis()
                    ),
                },
            ));
        }
        match time::timeout(timeout, authenticate(session, target, label)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(error.into()),
            Err(_) => Err(ConnectFailure::timed_out(
                DirectFlightPhase::Authenticating,
                timeout,
                full_budget,
                TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "SSH authentication did not finish within {} ms",
                        timeout.as_millis()
                    ),
                },
            )),
        }
    }

    fn record_cleanup(&self, close_epoch: u64, rx: sync::watch::Receiver<bool>) {
        push_cleanup_waiter(&self.pending_cleanup, close_epoch, rx, None);
    }

    fn record_proxy_cleanup(
        &self,
        close_epoch: u64,
        rx: sync::watch::Receiver<bool>,
        stop: Arc<sync::Notify>,
    ) {
        push_cleanup_waiter(&self.pending_cleanup, close_epoch, rx, Some(stop));
    }

    fn spawn_close_abandoned_channel(&self, channel: Channel<Msg>, close_epoch: u64) {
        if let Ok(handle) = runtime::Handle::try_current() {
            self.spawn_close_abandoned_channel_on(channel, close_epoch, &handle);
        }
    }

    fn spawn_close_abandoned_channel_on(
        &self,
        channel: Channel<Msg>,
        close_epoch: u64,
        handle: &runtime::Handle,
    ) {
        let (done_tx, done_rx) = sync::watch::channel(false);
        self.record_cleanup(close_epoch, done_rx);
        let done = SetOnDrop(done_tx);
        handle.spawn(async move {
            let _done = done;
            close_abandoned_channel(channel).await;
        });
    }

    fn collect_cleanup_through(
        &self,
        closing_epoch: u64,
    ) -> Vec<(sync::watch::Receiver<bool>, Option<Arc<sync::Notify>>)> {
        let mut pending = self
            .pending_cleanup
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut due = Vec::new();
        pending.retain(|entry| {
            if cleanup_finished(&entry.reaped) {
                return false;
            }
            if entry.close_epoch <= closing_epoch {
                due.push((entry.reaped.clone(), entry.stop.clone()));
            }
            true
        });
        due
    }

    fn prune_finished_cleanup(&self) {
        self.pending_cleanup
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|entry| !cleanup_finished(&entry.reaped));
    }

    fn cancel_handshakes_through(&self, closing_epoch: u64) {
        let handshakes_to_cancel: Vec<Arc<HandshakeCancel>> = {
            let mut active = self
                .active_handshakes
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let mut cancels = Vec::new();
            active.retain(|_, (epoch, weak)| {
                if *epoch <= closing_epoch {
                    if let Some(cancel) = weak.upgrade() {
                        cancels.push(cancel);
                    }
                    false
                } else {
                    true
                }
            });
            cancels
        };
        for cancel in handshakes_to_cancel {
            cancel.cancel();
        }
    }

    async fn probe_capabilities(
        &self,
        host: &Host,
        target: &ResolvedTarget,
        cell: &CapabilityCell,
        budget: CapabilityProbeBudget,
        close_epoch: u64,
    ) -> Result<WireCommand, TransportError> {
        let jump_host = target.proxy_jump.as_ref().map(|jump| jump.host.as_str());
        loop {
            if self.close_epoch.load(Ordering::Acquire) != close_epoch {
                return Err(closed_transport_error(&host.name));
            }
            match CapabilitySlot::begin_probe(cell, budget) {
                CapabilityProbeAction::Cached => {
                    if let Some(capabilities) = cell.value.get() {
                        return resolve_cached_capabilities(host, capabilities);
                    }
                }
                CapabilityProbeAction::Wait(mut rx) => {
                    let mut close_rx = self.close_watch.subscribe();
                    let outcome = tokio::select! {
                        biased;
                        _ = close_rx.wait_for(|&epoch| epoch > close_epoch) => {
                            return Err(closed_transport_error(&host.name));
                        }
                        res = rx.wait_for(Option::is_some) => {
                            res.ok().and_then(|value| value.clone())
                        }
                    };
                    if self.close_epoch.load(Ordering::Acquire) != close_epoch {
                        return Err(closed_transport_error(&host.name));
                    }
                    match outcome {
                        Some(CapabilityProbeOutcome::Ready) => {
                            if let Some(capabilities) = cell.value.get() {
                                return resolve_cached_capabilities(host, capabilities);
                            }
                        }
                        Some(CapabilityProbeOutcome::Failed {
                            leader_host,
                            leader_jump_host,
                            hop,
                            error,
                        }) => {
                            if let Some(capabilities) = cell.value.get() {
                                return resolve_cached_capabilities(host, capabilities);
                            }
                            return Err(relabel_capability_error(
                                error,
                                hop,
                                &leader_host,
                                leader_jump_host.as_deref(),
                                &host.name,
                                jump_host,
                            ));
                        }
                        Some(CapabilityProbeOutcome::Cancelled) | None => {}
                    }
                }
                CapabilityProbeAction::Lead(probe_guard) => {
                    return self
                        .run_capability_probe_leader(
                            host,
                            jump_host,
                            cell,
                            probe_guard,
                            close_epoch,
                        )
                        .await;
                }
            }
        }
    }

    async fn run_capability_probe_leader(
        &self,
        host: &Host,
        jump_host: Option<&str>,
        cell: &CapabilityCell,
        probe_guard: CapabilityProbeGuard,
        close_epoch: u64,
    ) -> Result<WireCommand, TransportError> {
        let command = capability::bootstrap_wire_command(capability::PROBE_SCRIPT);
        let out = match self
            .exec_in_epoch(
                host,
                &command,
                None,
                None,
                transport::OUTPUT_CEILING_BYTES,
                close_epoch,
            )
            .await
        {
            Ok(out) => out,
            Err(failure) => {
                probe_guard.finish(CapabilityProbeOutcome::Failed {
                    leader_host: host.name.clone(),
                    leader_jump_host: jump_host.map(str::to_owned),
                    hop: failure.hop,
                    error: failure.error.clone(),
                });
                if self.close_epoch.load(Ordering::Acquire) == close_epoch
                    && let Some(cached) = cell.value.get()
                {
                    return resolve_cached_capabilities(host, cached);
                }
                return Err(failure.error);
            }
        };
        if self.close_epoch.load(Ordering::Acquire) != close_epoch {
            drop(probe_guard);
            return Err(closed_transport_error(&host.name));
        }
        let capabilities = match capability::parse_probe_outcome(host, &out) {
            Ok(capabilities) => capabilities,
            Err(error) => {
                probe_guard.finish(CapabilityProbeOutcome::Failed {
                    leader_host: host.name.clone(),
                    leader_jump_host: jump_host.map(str::to_owned),
                    hop: ErrorHop::Target,
                    error: error.clone(),
                });
                if self.close_epoch.load(Ordering::Acquire) == close_epoch
                    && let Some(cached) = cell.value.get()
                {
                    return resolve_cached_capabilities(host, cached);
                }
                return Err(error);
            }
        };
        // A successful probe that found no usable decoder is still a
        // measured capability result. Keep it so every operation reports
        // the same refusal without probing the host again; only transport
        // failures above remain uncached and retryable. The cache is keyed
        // by target rather than inventory entry, so an identity refusal is
        // judged per call and never cached.
        let cached = {
            let _gate = self
                .connect_gate
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            if self.shutting_down.load(Ordering::Acquire)
                || self.close_epoch.load(Ordering::Acquire) != close_epoch
            {
                drop(probe_guard);
                return Err(closed_transport_error(&host.name));
            }
            cell.value.get_or_init(|| capabilities)
        };
        probe_guard.finish(CapabilityProbeOutcome::Ready);
        resolve_cached_capabilities(host, cached)
    }

    /// Permanently closes every pooled connection and refuses all subsequent operations.
    pub async fn shutdown(&self) {
        {
            let _connect_gate = self
                .connect_gate
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            self.shutting_down.store(true, Ordering::Release);
        }
        self.close().await;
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
        let (closing_epoch, direct_cells): (u64, Vec<DirectCell>) = {
            let _connect_gate = self
                .connect_gate
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let mut map = self
                .direct_sessions
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let prev = self.close_epoch.fetch_add(1, Ordering::AcqRel);
            self.close_watch.send_replace(prev + 1);
            (prev, map.drain().map(|(_, entry)| entry.cell).collect())
        };
        self.cancel_handshakes_through(closing_epoch);
        let mut reaped_waiters = StopWaitersOnDrop(self.collect_cleanup_through(closing_epoch));
        self.unreachable
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|_, seen| seen.epoch > closing_epoch);
        self.unreachable_direct
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|_, seen| seen.epoch > closing_epoch);
        self.jump_connects
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|_, (epoch, _)| *epoch > closing_epoch);
        let mut sessions_to_close = StopProxiesOnDrop(Vec::new());
        for cell in direct_cells {
            let state = {
                let mut guard = cell.lock().unwrap_or_else(PoisonError::into_inner);
                mem::replace(&mut *guard, DirectCellState::Empty)
            };
            match state {
                DirectCellState::Empty => {}
                DirectCellState::Connecting(flight) => {
                    flight.cancel_for_close();
                }
                DirectCellState::Ready(pooled) => {
                    pooled.session.mark_retired();
                    sessions_to_close.0.push(pooled.session);
                }
            }
        }
        let session_cells: Vec<SessionCell> = self
            .sessions
            .lock()
            .await
            .values()
            .map(Arc::clone)
            .collect();
        self.jump_endpoints
            .lock()
            .await
            .retain(|_, (_, epoch)| *epoch > closing_epoch);
        self.capabilities
            .lock()
            .await
            .retain(|_, (epoch, cell)| *epoch > closing_epoch || cell.value.get().is_some());
        for cell in session_cells {
            let pooled = {
                let mut guard = cell.lock().await;
                if guard
                    .as_ref()
                    .is_some_and(|current| current.close_epoch <= closing_epoch)
                {
                    guard.take()
                } else {
                    None
                }
            };
            if let Some(pooled) = pooled {
                pooled.session.mark_retired();
                sessions_to_close.0.push(pooled.session);
            }
        }
        let mut seen: HashSet<usize> = HashSet::new();
        sessions_to_close
            .0
            .retain(|session| seen.insert(Arc::as_ptr(session).addr()));
        let closing = mem::take(&mut sessions_to_close.0);
        future::join_all(closing.into_iter().map(disconnect_pooled_session)).await;
        for (reaped, stop) in &reaped_waiters.0 {
            if !cleanup_finished(reaped)
                && let Some(stop) = stop
            {
                stop.notify_one();
            }
        }
        let waiters = mem::take(&mut reaped_waiters.0);
        let _ = time::timeout(
            proxy_command::REAP_WAIT,
            future::join_all(waiters.into_iter().map(|(mut reaped, _)| async move {
                let _ = reaped.wait_for(|done| *done).await;
            })),
        )
        .await;
        self.prune_finished_cleanup();
    }
}

struct StopWaitersOnDrop(Vec<(sync::watch::Receiver<bool>, Option<Arc<sync::Notify>>)>);

impl Drop for StopWaitersOnDrop {
    fn drop(&mut self) {
        for (reaped, stop) in &self.0 {
            if !cleanup_finished(reaped)
                && let Some(stop) = stop
            {
                stop.notify_one();
            }
        }
    }
}

struct StopProxiesOnDrop(Vec<Session>);

impl Drop for StopProxiesOnDrop {
    fn drop(&mut self) {
        for session in &self.0 {
            session.stop_proxy();
        }
    }
}

struct StopProxyOnDrop<'a>(Option<&'a LiveSession>);

impl<'a> StopProxyOnDrop<'a> {
    fn new(session: &'a LiveSession) -> Self {
        Self(Some(session))
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for StopProxyOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(session) = self.0.take() {
            session.stop_proxy();
        }
    }
}

async fn disconnect_pooled_session(session: Session) {
    let mut current = Some(session);
    while let Some(node) = current {
        current = match Arc::try_unwrap(node) {
            Ok(owned) => {
                let LiveSession {
                    handle,
                    proxy_stop,
                    proxy_reaped,
                    bastion,
                    retired,
                    abandoned_opens: _,
                    session_dropped,
                } = owned;
                let mut stop_bastion = bastion.as_deref().map(StopProxyOnDrop::new);
                retired.store(true, Ordering::Release);
                drop(session_dropped);
                disconnect_owned_handle(handle, proxy_stop, proxy_reaped).await;
                if let Some(guard) = &mut stop_bastion {
                    guard.disarm();
                }
                drop(stop_bastion);
                bastion
            }
            Err(shared) => {
                let _stop = StopProxyOnDrop::new(&shared);
                shared.mark_retired();
                let _ = time::timeout(
                    proxy_command::EXIT_GRACE,
                    shared.disconnect(Disconnect::ByApplication, "", "en"),
                )
                .await;
                shared.stop_proxy();
                shared.bastion.clone()
            }
        };
    }
}

/// The host-key algorithms a server may prove with a certificate, most
/// preferred first. `ssh-rsa` with SHA-1 is not among them.
const HOST_CERTIFICATE_ALGORITHMS: &[Algorithm] = &[
    Algorithm::Ed25519,
    Algorithm::Ecdsa {
        curve: EcdsaCurve::NistP256,
    },
    Algorithm::Ecdsa {
        curve: EcdsaCurve::NistP384,
    },
    Algorithm::Ecdsa {
        curve: EcdsaCurve::NistP521,
    },
    Algorithm::Rsa {
        hash: Some(HashAlg::Sha512),
    },
    Algorithm::Rsa {
        hash: Some(HashAlg::Sha256),
    },
];

/// The russh client configuration, asking for a host certificate or not.
fn client_config(host_certificates: bool) -> client::Config {
    let mut config = client::Config {
        inactivity_timeout: Some(Duration::from_secs(300)),
        keepalive_interval: Some(Duration::from_secs(30)),
        ..client::Config::default()
    };
    if host_certificates {
        config.preferred.host_key_certificates = Cow::Borrowed(HOST_CERTIFICATE_ALGORITHMS);
    }
    config
}

/// The files whose `@cert-authority` lines may vouch for `target`:
/// `UserKnownHostsFile` when the configuration sets it, else
/// `~/.ssh/known_hosts`.
fn authority_files(target: &ResolvedTarget) -> Vec<PathBuf> {
    match &target.user_known_hosts_files {
        Some(files) => files.clone(),
        None => home_dir()
            .map(|home| home.join(".ssh").join("known_hosts"))
            .into_iter()
            .collect(),
    }
}

/// What a failed connection says about how its `ProxyCommand` ended.
fn command_ending(ended: Option<&proxy_command::Ended>) -> String {
    ended
        .and_then(proxy_command::Ended::describe)
        .map_or_else(String::new, |ending| format!(" The command {ending}."))
}

/// Seconds since the Unix epoch, as certificates count validity.
fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

/// The default `known_hosts` path russh uses, for error messages.
///
/// russh does not expose its resolved path. Read `$HOME` here rather than cache
/// it, so diagnostics report the current location.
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

struct CancelStop<'a> {
    stop: Option<Arc<sync::Notify>>,
    flight: Option<&'a DirectFlight>,
}

impl<'a> CancelStop<'a> {
    fn new(stop: Arc<sync::Notify>, flight: Option<&'a DirectFlight>) -> Self {
        if let Some(flight) = flight {
            flight.register_stop(Arc::clone(&stop));
        }
        Self {
            stop: Some(stop),
            flight,
        }
    }

    fn disarm(&mut self) {
        if let Some(flight) = self.flight.take() {
            flight.clear_stop();
        }
        self.stop = None;
    }
}

impl Drop for CancelStop<'_> {
    fn drop(&mut self) {
        if let Some(flight) = self.flight.take() {
            flight.clear_stop();
        }
        if let Some(stop) = self.stop.take() {
            stop.notify_one();
        }
    }
}

#[derive(Clone, Copy)]
enum VerificationScope<'a> {
    Direct,
    Bastion(&'a str),
    HostKeyAlias,
}

fn verification_scope<'a>(
    target: &ResolvedTarget,
    through: Option<&'a str>,
) -> VerificationScope<'a> {
    if target.host_key_alias.is_some() {
        VerificationScope::HostKeyAlias
    } else if let Some(jump) = through {
        VerificationScope::Bastion(jump)
    } else {
        VerificationScope::Direct
    }
}

#[derive(Debug, Clone)]
enum KnownHostsHint {
    CustomFile(PathBuf),
    NoneConfigured,
}

fn target_known_hosts_hint(
    target: &ResolvedTarget,
    verdict_file: &std_sync::Mutex<Option<PathBuf>>,
) -> Option<KnownHostsHint> {
    let files = target.user_known_hosts_files.as_deref()?;
    if files.is_empty() {
        return Some(KnownHostsHint::NoneConfigured);
    }
    let recorded = verdict_file
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    recorded
        .or_else(|| files.first().cloned())
        .map(KnownHostsHint::CustomFile)
}

fn shell_quote_path(path: &Path) -> String {
    let text = path.to_string_lossy();
    let bare = !text.is_empty()
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '/' | '.' | '-' | '_' | ':' | '+'));
    if bare {
        text.into_owned()
    } else {
        format!("'{}'", text.replace('\'', "'\\''"))
    }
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
    scope_kind: VerificationScope<'_>,
    known_hosts_hint: Option<&KnownHostsHint>,
) -> String {
    // `hostname` is the bare literal (brackets already stripped): it is
    // what the entry is keyed by, and what `ssh-keygen -R` must be handed.
    let remove = keygen_remove_target(hostname, port);
    let (kh_path, remove_command) = match known_hosts_hint {
        None => (known_hosts_path_hint(), format!("ssh-keygen -R {remove}")),
        Some(KnownHostsHint::CustomFile(path)) => (
            path.display().to_string(),
            format!("ssh-keygen -f {} -R {remove}", shell_quote_path(path)),
        ),
        Some(KnownHostsHint::NoneConfigured) => (
            "UserKnownHostsFile none".to_owned(),
            format!("ssh-keygen -R {remove}"),
        ),
    };
    // Behind a bastion, the key is indexed by the address the bastion resolves,
    // as with OpenSSH. Report that address so `ssh-keygen -R` targets the entry
    // even when the inventory uses another name.
    let scope = match scope_kind {
        VerificationScope::Direct => String::new(),
        VerificationScope::Bastion(jump) => format!(
            " The entry is keyed by {hostname}, which is the address as bastion {jump} resolves it."
        ),
        VerificationScope::HostKeyAlias => {
            format!(" The entry is keyed by HostKeyAlias {hostname}.")
        }
    };
    let is_alias = matches!(scope_kind, VerificationScope::HostKeyAlias);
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
             with `{remove_command}` (in {kh_path}). `--accept-new` will not override this. ({error}){scope}"
        ),
        // Refused, and the reason is local: the key was acceptable to
        // `--accept-new` and could not be recorded, so accepting it would have
        // been a promise the next connection cannot keep.
        KeyVerdict::CouldNotLearn => format!(
            "the host key for {hostname} was new and could not be written to {kh_path}. \
             `--accept-new` records a key once and checks it forever after; a key it cannot \
             record would be re-accepted unchecked on every later connection, so the connection \
             was refused instead. Make the file writable, or run `ssh {label}` and answer the \
             prompt. ({error}){scope}"
        ),
        KeyVerdict::Revoked => format!(
            "the host key for {hostname} is REVOKED by a `@revoked` line in {kh_path} and \
             spacedeck refused it. `--accept-new` will not override a revocation. ({error}){scope}"
        ),
        KeyVerdict::KnownHostsUnreadable => format!(
            "the configured known_hosts file ({kh_path}) could not be read whole (unreadable, \
             non-regular, over the size bound, or contains a corrupt matching entry), so \
             spacedeck refused the host key for {hostname} rather than skip possible revocations \
             or pins. ({error}){scope}"
        ),
        KeyVerdict::AuthorityExpected => format!(
            "an `@cert-authority` line in {kh_path} already covers {hostname}, so `--accept-new` \
             refused to record an unrecognized plain host key for it; fix the server's host \
             certificate, narrow the `@cert-authority` pattern, or record the plain key \
             explicitly with `ssh {label}`. ({error}){scope}"
        ),
        // Nothing to record and nothing to remove: a certificate is checked
        // against authorities the operator installed, on every connection.
        KeyVerdict::Certificate(refusal) => format!(
            "{hostname} presented a host certificate and spacedeck refused it: {}. \
             Authorities are the `@cert-authority` lines of the host's UserKnownHostsFile, or \
             of ~/.ssh/known_hosts without one, and `--accept-new` never records one. \
             ({error}){scope}",
            certificate_refusal_reason(refusal, hostname, is_alias)
        ),
    }
}

/// Why a host certificate was refused, as the reader needs it.
fn certificate_refusal_reason(
    refusal: CertificateRefusal,
    hostname: &str,
    is_alias: bool,
) -> String {
    match refusal {
        CertificateRefusal::NotAHostCertificate => {
            "it is a user certificate, not a host certificate".to_owned()
        }
        CertificateRefusal::NoAuthority => {
            format!("no `@cert-authority` line for {hostname} is on file")
        }
        CertificateRefusal::UnknownAuthority => format!(
            "it is signed by an authority that no `@cert-authority` line for {hostname} names; \
             if the authority was replaced, install its line the way the old one was installed \
             (for Teleport: `tsh login`)"
        ),
        CertificateRefusal::Revoked => {
            "a `@revoked` line names its key or its authority".to_owned()
        }
        CertificateRefusal::WeakSignature => {
            "its authority signed it with ssh-rsa, which is SHA-1".to_owned()
        }
        CertificateRefusal::BadSignature => "its signature does not verify".to_owned(),
        CertificateRefusal::NotYetValid => {
            "it is not valid yet; check this machine's clock".to_owned()
        }
        CertificateRefusal::Expired => {
            "it has expired; the host must renew it, unless this machine's clock is wrong"
                .to_owned()
        }
        CertificateRefusal::WrongPrincipal => {
            let setting = if is_alias { "HostKeyAlias" } else { "HostName" };
            format!(
                "it was not issued for the name {hostname}; connect by a name the certificate \
                 lists, set as {setting} in ~/.ssh/config"
            )
        }
        CertificateRefusal::CriticalOptions => {
            "it carries critical options, which a host certificate may not".to_owned()
        }
    }
}

/// Why a host key was refused, so the connect site can distinguish the cases.
///
/// An unseen key can be accepted with `ping --accept-new`. A changed key may
/// indicate a reinstall or a machine-in-the-middle attack. These remain
/// distinct from first contact and require confirmation.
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
    /// A `@revoked` line matched the server's key.
    Revoked,
    /// An existing configured `known_hosts` file could not be read whole.
    KnownHostsUnreadable,
    /// A `@cert-authority` line covers the host, so `--accept-new` refused to
    /// downgrade to an unrecognized plain host key.
    AuthorityExpected,
    /// The host presented a certificate, and it did not pass.
    ///
    /// No policy accepts it and nothing is recorded: the authorities are the
    /// operator's to install.
    Certificate(CertificateRefusal),
}

/// The first byte of the certificate verdicts; the plain-key verdicts are
/// below it.
const CERTIFICATE_VERDICT_BASE: u8 = 16;

impl KeyVerdict {
    fn from_u8(raw: u8) -> Self {
        match raw {
            1 => Self::Unknown,
            2 => Self::Changed,
            3 => Self::CouldNotLearn,
            4 => Self::Revoked,
            5 => Self::KnownHostsUnreadable,
            6 => Self::AuthorityExpected,
            raw if raw >= CERTIFICATE_VERDICT_BASE => {
                CertificateRefusal::from_u8(raw - CERTIFICATE_VERDICT_BASE)
                    .map_or(Self::Silent, Self::Certificate)
            }
            _ => Self::Silent,
        }
    }

    const fn as_u8(self) -> u8 {
        match self {
            Self::Silent => 0,
            Self::Unknown => 1,
            Self::Changed => 2,
            Self::CouldNotLearn => 3,
            Self::Revoked => 4,
            Self::KnownHostsUnreadable => 5,
            Self::AuthorityExpected => 6,
            Self::Certificate(refusal) => CERTIFICATE_VERDICT_BASE + refusal.as_u8(),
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
    learn_timeout: Duration,
    verdict: Arc<AtomicU8>,
    verdict_file: Arc<std_sync::Mutex<Option<PathBuf>>>,
    cancel: Arc<HandshakeCancel>,
    /// The files whose `@cert-authority` lines may vouch for a certificate.
    authority_files: Vec<PathBuf>,
}

struct CancelOnDrop(Option<Arc<HandshakeCancel>>);

impl CancelOnDrop {
    fn new(cancel: Arc<HandshakeCancel>) -> Self {
        Self(Some(cancel))
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(cancel) = self.0.take() {
            cancel.cancel();
        }
    }
}

impl KeyVerifier {
    fn record_file(&self, path: Option<&Path>) {
        if let Some(path) = path {
            *self
                .verdict_file
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(path.to_owned());
        }
    }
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
        if self.cancel.is_cancelled() {
            return Ok(false);
        }
        let authorities = Authorities::load(&self.authority_files, &self.host, self.port);
        if authorities.failed() {
            self.record_file(authorities.failed_file());
            self.verdict
                .store(KeyVerdict::KnownHostsUnreadable.as_u8(), Ordering::Relaxed);
            return Ok(false);
        }
        let key = match key {
            PublicKeyOrCertificate::PublicKey { key, .. } => key,
            PublicKeyOrCertificate::Certificate(certificate) => {
                // The policy is not consulted. `--accept-new` is a decision
                // about one unknown host; an authority vouches for every host
                // its pattern covers, so one is never learned here.
                let checked = authorities.verify(certificate, &self.host, unix_now());
                if let Err(refusal) = checked {
                    self.verdict
                        .store(KeyVerdict::Certificate(refusal).as_u8(), Ordering::Relaxed);
                }
                return Ok(checked.is_ok());
            }
        };
        if authorities.is_revoked(key.key_data()) {
            self.record_file(authorities.revoked_file(key.key_data()));
            self.verdict
                .store(KeyVerdict::Revoked.as_u8(), Ordering::Relaxed);
            return Ok(false);
        }
        let answer = if authorities.matches_plain_key(key.key_data()) {
            KnownHostsAnswer::Match
        } else if authorities.has_plain_key() {
            self.record_file(authorities.plain_conflict_file());
            KnownHostsAnswer::Changed
        } else {
            KnownHostsAnswer::Unknown
        };
        if answer == KnownHostsAnswer::Unknown && self.policy == HostKeyPolicy::AcceptNew {
            if authorities.any() {
                self.record_file(authorities.authority_file());
                self.verdict
                    .store(KeyVerdict::AuthorityExpected.as_u8(), Ordering::Relaxed);
                return Ok(false);
            }
            let mut cancel_on_drop = CancelOnDrop::new(Arc::clone(&self.cancel));
            let cancel = Arc::clone(&self.cancel);
            let deadline = Instant::now().checked_add(self.learn_timeout);
            let verifier = KeyVerifier {
                host: self.host.clone(),
                port: self.port,
                policy: self.policy,
                learn_timeout: self.learn_timeout,
                verdict: Arc::clone(&self.verdict),
                verdict_file: Arc::clone(&self.verdict_file),
                cancel: Arc::clone(&self.cancel),
                authority_files: self.authority_files.clone(),
            };
            let key = key.clone();
            let accepted = task::spawn_blocking(move || {
                verifier.learn_plain_key(&key, deadline, &cancel.cancelled)
            })
            .await
            .unwrap_or_else(|_| {
                self.verdict
                    .store(KeyVerdict::CouldNotLearn.as_u8(), Ordering::Relaxed);
                false
            });
            cancel_on_drop.disarm();
            return Ok(accepted);
        }
        let (accept, verdict) = decide_host_key(answer, self.policy, || false);
        if let Some(verdict) = verdict {
            self.verdict.store(verdict.as_u8(), Ordering::Relaxed);
        }
        Ok(accept)
    }
}

enum RecheckDecision {
    Unreadable(Option<PathBuf>),
    Revoked(Option<PathBuf>),
    Matched,
    Changed(Option<PathBuf>),
    AuthorityExpected(Option<PathBuf>),
    Unknown,
}

impl KeyVerifier {
    fn learn_plain_key(
        &self,
        key: &keys::PublicKey,
        deadline: Option<Instant>,
        cancelled: &AtomicBool,
    ) -> bool {
        self.learn_plain_key_with_hooks(key, deadline, cancelled, || {}, || {})
    }

    fn learn_plain_key_with_hooks(
        &self,
        key: &keys::PublicKey,
        deadline: Option<Instant>,
        cancelled: &AtomicBool,
        mut on_contended: impl FnMut(),
        mut after_recheck: impl FnMut(),
    ) -> bool {
        #[cfg(not(unix))]
        let _guard = KNOWN_HOSTS_LEARN_LOCK
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(path) = self.authority_files.first() else {
            self.verdict
                .store(KeyVerdict::CouldNotLearn.as_u8(), Ordering::Relaxed);
            return false;
        };
        if !is_safe_known_hosts_name(&self.host) {
            self.record_file(Some(path));
            self.verdict
                .store(KeyVerdict::CouldNotLearn.as_u8(), Ordering::Relaxed);
            return false;
        }
        for _ in 0..KNOWN_HOSTS_REPLACE_ATTEMPTS {
            if cancelled.load(Ordering::Acquire) || deadline_expired(deadline) {
                self.record_file(Some(path));
                self.verdict
                    .store(KeyVerdict::CouldNotLearn.as_u8(), Ordering::Relaxed);
                return false;
            }
            let Ok(mut file) =
                open_known_hosts_append_locked(path, deadline, cancelled, &mut on_contended)
            else {
                self.record_file(Some(path));
                self.verdict
                    .store(KeyVerdict::CouldNotLearn.as_u8(), Ordering::Relaxed);
                return false;
            };
            let decision = self.recheck_plain_key_locked(&mut file, key);
            after_recheck();
            if !same_active_file(&file, path) {
                continue;
            }
            match decision {
                RecheckDecision::Unreadable(file_path) => {
                    self.record_file(file_path.as_deref());
                    self.verdict
                        .store(KeyVerdict::KnownHostsUnreadable.as_u8(), Ordering::Relaxed);
                    return false;
                }
                RecheckDecision::Revoked(file_path) => {
                    self.record_file(file_path.as_deref());
                    self.verdict
                        .store(KeyVerdict::Revoked.as_u8(), Ordering::Relaxed);
                    return false;
                }
                RecheckDecision::Matched => return true,
                RecheckDecision::Changed(file_path) => {
                    self.record_file(file_path.as_deref());
                    self.verdict
                        .store(KeyVerdict::Changed.as_u8(), Ordering::Relaxed);
                    return false;
                }
                RecheckDecision::AuthorityExpected(file_path) => {
                    self.record_file(file_path.as_deref());
                    self.verdict
                        .store(KeyVerdict::AuthorityExpected.as_u8(), Ordering::Relaxed);
                    return false;
                }
                RecheckDecision::Unknown => {}
            }
            if cancelled.load(Ordering::Acquire) || deadline_expired(deadline) {
                self.record_file(Some(path));
                self.verdict
                    .store(KeyVerdict::CouldNotLearn.as_u8(), Ordering::Relaxed);
                return false;
            }
            if append_known_hosts_to_file(&mut file, &self.host, self.port, key).is_err() {
                self.record_file(Some(path));
                self.verdict
                    .store(KeyVerdict::CouldNotLearn.as_u8(), Ordering::Relaxed);
                return false;
            }
            if same_active_file(&file, path) {
                return true;
            }
        }
        self.record_file(Some(path));
        self.verdict
            .store(KeyVerdict::CouldNotLearn.as_u8(), Ordering::Relaxed);
        false
    }

    fn recheck_plain_key_locked(&self, file: &mut File, key: &keys::PublicKey) -> RecheckDecision {
        let latest =
            Authorities::load_with_locked_first(file, &self.authority_files, &self.host, self.port);
        if latest.failed() {
            return RecheckDecision::Unreadable(latest.failed_file().map(Path::to_owned));
        }
        if latest.is_revoked(key.key_data()) {
            return RecheckDecision::Revoked(
                latest.revoked_file(key.key_data()).map(Path::to_owned),
            );
        }
        if latest.matches_plain_key(key.key_data()) {
            return RecheckDecision::Matched;
        }
        if latest.has_plain_key() {
            return RecheckDecision::Changed(latest.plain_conflict_file().map(Path::to_owned));
        }
        if latest.any() {
            return RecheckDecision::AuthorityExpected(latest.authority_file().map(Path::to_owned));
        }
        RecheckDecision::Unknown
    }
}

const KNOWN_HOSTS_REPLACE_ATTEMPTS: usize = 4;
#[cfg(unix)]
const KNOWN_HOSTS_LOCK_POLL_INTERVAL: Duration = Duration::from_millis(5);
#[cfg(not(unix))]
static KNOWN_HOSTS_LEARN_LOCK: std_sync::Mutex<()> = std_sync::Mutex::new(());

fn same_active_file(file: &File, path: &Path) -> bool {
    #[cfg(unix)]
    {
        let Ok(file_meta) = file.metadata() else {
            return false;
        };
        let Ok(path_meta) = fs::metadata(path) else {
            return false;
        };
        path_meta.dev() == file_meta.dev() && path_meta.ino() == file_meta.ino()
    }
    #[cfg(not(unix))]
    {
        let _ = (file, path);
        true
    }
}

fn deadline_expired(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|limit| Instant::now() >= limit)
}

fn check_known_hosts_lock_wait(
    deadline: Option<Instant>,
    cancelled: &AtomicBool,
) -> io::Result<()> {
    if cancelled.load(Ordering::Acquire) {
        return Err(io::Error::new(
            ErrorKind::Interrupted,
            "known_hosts lock cancelled",
        ));
    }
    if deadline_expired(deadline) {
        return Err(io::Error::new(
            ErrorKind::TimedOut,
            "timed out waiting for known_hosts lock",
        ));
    }
    Ok(())
}

#[cfg(unix)]
fn lock_known_hosts_file_exclusive(
    file: &File,
    deadline: Option<Instant>,
    cancelled: &AtomicBool,
    on_contended: &mut impl FnMut(),
) -> io::Result<()> {
    loop {
        check_known_hosts_lock_wait(deadline, cancelled)?;
        match flock(file, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => return Ok(()),
            Err(Errno::INTR) => {}
            Err(error) if error == Errno::AGAIN || error == Errno::WOULDBLOCK => {
                on_contended();
                check_known_hosts_lock_wait(deadline, cancelled)?;
                let sleep = deadline.map_or(KNOWN_HOSTS_LOCK_POLL_INTERVAL, |limit| {
                    limit
                        .saturating_duration_since(Instant::now())
                        .min(KNOWN_HOSTS_LOCK_POLL_INTERVAL)
                });
                thread::sleep(sleep);
            }
            Err(error) => return Err(io::Error::from(error)),
        }
    }
}

fn open_known_hosts_append_locked(
    path: &Path,
    deadline: Option<Instant>,
    cancelled: &AtomicBool,
    on_contended: &mut impl FnMut(),
) -> io::Result<File> {
    check_known_hosts_lock_wait(deadline, cancelled)?;
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        let mut builder = DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        builder.mode(0o700);
        builder.create(parent)?;
    }
    #[cfg(unix)]
    {
        for _ in 0..KNOWN_HOSTS_REPLACE_ATTEMPTS {
            let fd = open_nonblocking(
                path,
                OFlags::RDWR | OFlags::APPEND | OFlags::CREATE | OFlags::NONBLOCK | OFlags::CLOEXEC,
                Mode::from_raw_mode(0o600),
            )
            .map_err(io::Error::from)?;
            let file = File::from(fd);
            let metadata = file.metadata()?;
            if !metadata.is_file() {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    "known_hosts target is not a regular file",
                ));
            }
            lock_known_hosts_file_exclusive(&file, deadline, cancelled, on_contended)?;
            if same_active_file(&file, path) {
                return Ok(file);
            }
        }
        Err(io::Error::other(
            "known_hosts file was replaced repeatedly while acquiring lock",
        ))
    }
    #[cfg(not(unix))]
    {
        let _ = (deadline, cancelled, on_contended);
        let file = OpenOptions::new()
            .read(true)
            .create(true)
            .append(true)
            .open(path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "known_hosts target is not a regular file",
            ));
        }
        Ok(file)
    }
}

fn append_known_hosts_to_file(
    file: &mut File,
    host: &str,
    port: u16,
    key: &keys::PublicKey,
) -> io::Result<()> {
    let metadata = file.metadata()?;
    let needs_leading_newline = if metadata.len() > 0 {
        file.seek(SeekFrom::End(-1))?;
        let mut last = [0u8; 1];
        file.read_exact(&mut last)?;
        last[0] != b'\n'
    } else {
        false
    };
    let encoded = key
        .to_openssh()
        .map_err(|error| io::Error::new(ErrorKind::InvalidData, error.to_string()))?;
    let entry_host = if port == 22 {
        host.to_owned()
    } else {
        format!("[{host}]:{port}")
    };
    let prefix = if needs_leading_newline { "\n" } else { "" };
    let line = format!("{prefix}{entry_host} {encoded}\n");
    let added = u64::try_from(line.len()).unwrap_or(u64::MAX);
    if metadata.len().saturating_add(added) > host_ca::KNOWN_HOSTS_MAX_BYTES {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "appending host key would exceed known_hosts size bound",
        ));
    }
    file.write_all(line.as_bytes())?;
    file.flush()
}

#[cfg(test)]
fn append_known_hosts_entry(
    host: &str,
    port: u16,
    key: &keys::PublicKey,
    path: &Path,
) -> io::Result<()> {
    if !is_safe_known_hosts_name(host) {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "host name is not safe to write into known_hosts",
        ));
    }
    let cancelled = AtomicBool::new(false);
    let mut noop = || {};
    let mut file = open_known_hosts_append_locked(
        path,
        Instant::now().checked_add(Duration::from_secs(5)),
        &cancelled,
        &mut noop,
    )?;
    append_known_hosts_to_file(&mut file, host, port, key)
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

/// The host-key decision, separate from the `known_hosts` path.
///
/// Keeping policy separate makes it testable without changing `$HOME`.
/// Call `learn` only where `--accept-new` would write. `false` means the
/// key could not be recorded.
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

        let identity_files = encode_paths(&target.identity_files);
        let known_hosts_files = encode_paths(&authority_files(&target));
        let host_key_policy = match self.policy {
            HostKeyPolicy::Strict => "strict",
            HostKeyPolicy::AcceptNew => "accept-new",
        };
        let connect_timeout = self.effective_connect_timeout(&target);
        let proxy_jump = target
            .proxy_jump
            .as_ref()
            .map(|jump| self.approval_jump_identity(jump, connect_timeout))
            .transpose()?;
        let mut identity = serde_json::json!({
            "backend": "ssh",
            "alias": host.addr,
            "hostname": target.hostname,
            "user": target.user,
            "port": target.port,
            "proxy_jump": proxy_jump,
            "identity_files": identity_files,
            "known_hosts_files": known_hosts_files,
            "host_key_policy": host_key_policy,
            "connect_timeout_secs": connect_timeout.as_secs(),
            "connect_timeout_nanos": connect_timeout.subsec_nanos(),
            "handshake_timeout_secs": self.handshake_timeout.as_secs(),
            "handshake_timeout_nanos": self.handshake_timeout.subsec_nanos(),
        });
        insert_optional_approval_fields(&mut identity, &target);
        Ok(identity)
    }

    fn wire_command_for<'a>(
        &'a self,
        host: &'a Host,
        _wire: &'a WireCommand,
    ) -> BoxFuture<'a, Result<WireCommand, TransportError>> {
        Box::pin(async move {
            if self.shutting_down.load(Ordering::Acquire) {
                return Err(closed_transport_error(&host.name));
            }
            let close_epoch = self.close_epoch.load(Ordering::Acquire);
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
            let key = self.full_session_endpoint(&target)?;
            let jump_connect_timeout = match &target.proxy_jump {
                Some(jump) => Some(self.effective_connect_timeout(&self.resolve_jump(jump)?)),
                None => None,
            };
            let budget = CapabilityProbeBudget {
                connect: self.effective_connect_timeout(&target),
                handshake: self.handshake_timeout,
                jump_connect: jump_connect_timeout,
            };
            let cell = {
                let mut map = self.capabilities.lock().await;
                let entry = map
                    .entry(key)
                    .or_insert_with(|| (close_epoch, CapabilityCell::default()));
                if entry.0 < close_epoch && entry.1.value.get().is_none() {
                    *entry = (close_epoch, CapabilityCell::default());
                }
                Arc::clone(&entry.1)
            };
            if let Some(capabilities) = cell.value.get() {
                if self.shutting_down.load(Ordering::Acquire)
                    || self.close_epoch.load(Ordering::Acquire) != close_epoch
                {
                    return Err(closed_transport_error(&host.name));
                }
                return resolve_cached_capabilities(host, capabilities);
            }
            self.probe_capabilities(host, &target, &cell, budget, close_epoch)
                .await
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
            if self.shutting_down.load(Ordering::Acquire) {
                return Err(closed_transport_error(&host.name));
            }
            let close_epoch = self.close_epoch.load(Ordering::Acquire);
            self.exec_in_epoch(host, command, stdin, None, max_bytes, close_epoch)
                .await
                .map_err(|failure| failure.error)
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
            if self.shutting_down.load(Ordering::Acquire) {
                return Err(closed_transport_error(&host.name));
            }
            let close_epoch = self.close_epoch.load(Ordering::Acquire);
            self.exec_in_epoch(host, command, stdin, Some(&chunks), max_bytes, close_epoch)
                .await
                .map_err(|failure| failure.error)
        })
    }
}

impl SshTransport {
    async fn exec_in_epoch(
        &self,
        host: &Host,
        command: &str,
        stdin: Option<&[u8]>,
        chunks: Option<&mpsc::Sender<Chunk>>,
        max_bytes: usize,
        close_epoch: u64,
    ) -> Result<ExecOutcome, SessionError> {
        // A pooled session may have gone stale. Retry once on a fresh
        // connection only when opening the channel failed. An exec failure
        // may follow a request the target already accepted. Replaying it
        // could duplicate a launch, `kill` or rsync.
        match self
            .exec_once(host, command, stdin, chunks, max_bytes, close_epoch)
            .await
        {
            Err(SessionError {
                error: TransportError::ChannelOpenFailed { .. },
                ..
            }) => {
                self.exec_once(host, command, stdin, chunks, max_bytes, close_epoch)
                    .await
            }
            other => other,
        }
    }
    /// Resolves a bastion, refusing one that is itself reached through
    /// another hop.
    fn resolve_jump(&self, jump: &JumpSpec) -> Result<ResolvedTarget, TransportError> {
        self.ssh_config
            .resolve_jump_target(jump, &self.default_user, &self.proxy_commands)
            .map_err(|message| TransportError::ExecFailed {
                host: jump.host.clone(),
                message,
            })
    }

    /// Resolves a proxy alias without opening a connection.
    fn approval_jump_identity(
        &self,
        jump: &JumpSpec,
        target_connect_timeout: Duration,
    ) -> Result<serde_json::Value, TransportError> {
        let target = self.resolve_jump(jump)?;
        let mut identity = serde_json::json!({
            "alias": jump.host,
            "hostname": target.hostname,
            "user": target.user,
            "port": target.port,
            "identity_files": encode_paths(&target.identity_files),
            "known_hosts_files": encode_paths(&authority_files(&target)),
        });
        let effective = self.effective_connect_timeout(&target);
        if effective != target_connect_timeout
            && let Some(map) = identity.as_object_mut()
        {
            map.insert(
                "connect_timeout_secs".to_owned(),
                serde_json::json!(effective.as_secs()),
            );
            map.insert(
                "connect_timeout_nanos".to_owned(),
                serde_json::json!(effective.subsec_nanos()),
            );
        }
        insert_optional_approval_fields(&mut identity, &target);
        Ok(identity)
    }
}

fn encode_path(path: &Path) -> serde_json::Value {
    if let Some(text) = path.to_str() {
        serde_json::Value::String(text.to_owned())
    } else {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let bytes = path.as_os_str().as_encoded_bytes();
        let mut hex = String::with_capacity(bytes.len() * 2);
        for &byte in bytes {
            hex.push(HEX[usize::from(byte >> 4)] as char);
            hex.push(HEX[usize::from(byte & 0x0f)] as char);
        }
        serde_json::json!({ "bytes_hex": hex })
    }
}

fn encode_paths(files: &[PathBuf]) -> Vec<serde_json::Value> {
    files.iter().map(|path| encode_path(path)).collect()
}

fn insert_optional_approval_fields(identity: &mut serde_json::Value, target: &ResolvedTarget) {
    let Some(map) = identity.as_object_mut() else {
        return;
    };
    if let Some(alias) = &target.host_key_alias {
        map.insert("host_key_alias".to_owned(), serde_json::json!(alias));
    }
    if let Some(command) = &target.proxy_command {
        map.insert("proxy_command".to_owned(), serde_json::json!(command));
    }
    if target.identity_files_disabled {
        map.insert(
            "identity_files_disabled".to_owned(),
            serde_json::json!(true),
        );
    }
    if !target.certificate_files.is_empty() {
        map.insert(
            "certificate_files".to_owned(),
            serde_json::json!(encode_paths(&target.certificate_files)),
        );
    }
    if let Some(files) = &target.user_known_hosts_files {
        map.insert(
            "user_known_hosts_files".to_owned(),
            serde_json::json!(encode_paths(files)),
        );
    }
}

struct ExecChannelGuard<'a> {
    transport: &'a SshTransport,
    close_epoch: u64,
    runtime: runtime::Handle,
    channel: Option<Channel<Msg>>,
}

impl<'a> ExecChannelGuard<'a> {
    fn new(transport: &'a SshTransport, close_epoch: u64, channel: Channel<Msg>) -> Self {
        Self {
            transport,
            close_epoch,
            runtime: runtime::Handle::current(),
            channel: Some(channel),
        }
    }

    fn channel_mut(&mut self) -> Option<&mut Channel<Msg>> {
        self.channel.as_mut()
    }

    fn disarm(&mut self) {
        self.channel = None;
    }
}

impl Drop for ExecChannelGuard<'_> {
    fn drop(&mut self) {
        if let Some(channel) = self.channel.take() {
            self.transport.spawn_close_abandoned_channel_on(
                channel,
                self.close_epoch,
                &self.runtime,
            );
        }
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
        close_epoch: u64,
    ) -> Result<ExecOutcome, SessionError> {
        let session = self.session_in_epoch(host, close_epoch).await?;

        let channel = self
            .open_exec_channel(host, &session, close_epoch)
            .await
            .map_err(SessionError::target)?;
        let mut guard = ExecChannelGuard::new(self, close_epoch, channel);
        let Some(channel) = guard.channel_mut() else {
            return Err(SessionError::target(TransportError::ExecFailed {
                host: host.name.clone(),
                message: "SSH exec channel missing".to_owned(),
            }));
        };
        channel.exec(true, command).await.map_err(|e| {
            SessionError::target(TransportError::ExecFailed {
                host: host.name.clone(),
                message: e.to_string(),
            })
        })?;

        Self::send_exec_stdin(host, channel, stdin)
            .await
            .map_err(SessionError::target)?;
        let outcome = Self::read_exec_output(channel, chunks, max_bytes).await;
        guard.disarm();
        Ok(outcome)
    }

    /// Opens an exec channel, evicting the failed session before a retry.
    async fn open_exec_channel(
        &self,
        host: &Host,
        session: &Session,
        close_epoch: u64,
    ) -> Result<Channel<Msg>, TransportError> {
        let open_rx = self.spawn_exec_channel_open(session, close_epoch);
        match open_rx.recv().await {
            Some(Ok(channel)) => {
                if self.close_epoch.load(Ordering::Acquire) != close_epoch {
                    self.spawn_close_abandoned_channel(channel, close_epoch);
                    return Err(closed_transport_error(&host.name));
                }
                Ok(channel)
            }
            Some(Err(e)) => {
                if self.close_epoch.load(Ordering::Acquire) != close_epoch {
                    return Err(closed_transport_error(&host.name));
                }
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
            None => {
                if self.close_epoch.load(Ordering::Acquire) != close_epoch {
                    return Err(closed_transport_error(&host.name));
                }
                self.forget_session(&host.name, session).await;
                Err(TransportError::ChannelOpenFailed {
                    host: host.name.clone(),
                    message: "SSH session closed before opening an exec channel".to_owned(),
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

/// Authenticates with a configured certificate, then the agent, then key
/// files.
///
/// A `CertificateFile` comes first: it is the credential the configuration
/// names for this host, and it does not depend on an agent being present.
/// The agent comes before bare key files because it is what the user's own
/// `ssh` uses, so spacedeck inherits an unlocked key rather than asking for a
/// passphrase it has no way to prompt for.
async fn authenticate(
    session: &mut client::Handle<KeyVerifier>,
    target: &ResolvedTarget,
    host_name: &str,
) -> Result<(), TransportError> {
    let mut attempts: Vec<String> = Vec::new();

    for path in &target.certificate_files {
        if authenticate_with_certificate(session, target, path, &mut attempts).await {
            return Ok(());
        }
    }

    // `SSH_AUTH_SOCK` is a Unix socket; elsewhere (a compile surface only,
    // native Windows being a non-goal) authentication goes to key files.
    #[cfg(unix)]
    if authenticate_with_agent(session, target, &mut attempts).await {
        return Ok(());
    }

    let candidates: Vec<PathBuf> = if target.identity_files_disabled {
        Vec::new()
    } else if target.identity_files.is_empty() {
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

const CREDENTIAL_FILE_MAX_BYTES: u64 = 1 << 20;

/// Tries one certificate file with the identity file that holds its private
/// key, when it exists; `true` once it is accepted.
async fn authenticate_with_certificate(
    session: &mut client::Handle<KeyVerifier>,
    target: &ResolvedTarget,
    path: &Path,
    attempts: &mut Vec<String>,
) -> bool {
    let text = match host_ca::read_regular_text_bounded(path, CREDENTIAL_FILE_MAX_BYTES) {
        host_ca::RegularFileRead::Missing => return false,
        host_ca::RegularFileRead::NonRegular | host_ca::RegularFileRead::Unreadable => {
            attempts.push(format!(
                "{}: could not be loaded as a certificate",
                path.display()
            ));
            return false;
        }
        host_ca::RegularFileRead::Text(text) => text,
    };
    let Ok(certificate) = Certificate::from_openssh(&text) else {
        attempts.push(format!(
            "{}: could not be loaded as a certificate",
            path.display()
        ));
        return false;
    };
    // A certificate outside its validity window is not offered: the server
    // would count the attempt and refuse it.
    if let Some(problem) = certificate_validity_problem(&certificate, unix_now()) {
        attempts.push(format!("certificate {} {problem}", path.display()));
        return false;
    }
    let Some(key) = certificate_private_key(&certificate, target) else {
        attempts.push(format!(
            "certificate {}: no IdentityFile holds its private key",
            path.display()
        ));
        return false;
    };
    match session
        .authenticate_openssh_cert(target.user.clone(), Arc::new(key), certificate)
        .await
    {
        Ok(res) if res.success() => true,
        Ok(_) => {
            attempts.push(format!("certificate {}: rejected", path.display()));
            false
        }
        Err(e) => {
            attempts.push(format!("certificate {}: {e}", path.display()));
            false
        }
    }
}

/// The private key a certificate was issued for, from the target's identity
/// files.
fn certificate_private_key(
    certificate: &Certificate,
    target: &ResolvedTarget,
) -> Option<PrivateKey> {
    let candidates = if target.identity_files_disabled {
        Vec::new()
    } else if target.identity_files.is_empty() {
        default_identity_files()
    } else {
        target.identity_files.clone()
    };
    candidates
        .iter()
        .filter_map(|path| {
            match host_ca::read_regular_text_bounded(path, CREDENTIAL_FILE_MAX_BYTES) {
                host_ca::RegularFileRead::Text(text) => keys::decode_secret_key(&text, None).ok(),
                _ => None,
            }
        })
        .find(|key| key.public_key().key_data() == certificate.public_key())
}

/// Why `certificate` cannot authenticate at Unix time `now`, when its
/// validity window says so: a predicate for "certificate <path> …".
fn certificate_validity_problem(certificate: &Certificate, now: u64) -> Option<String> {
    if certificate.cert_type() != CertType::User {
        return Some(
            "is not a user certificate; log in again to replace it (for Teleport: `tsh login`)"
                .to_owned(),
        );
    }
    if now >= certificate.valid_before() {
        return Some(format!(
            "expired at {}; log in again to renew it (for Teleport: `tsh login`)",
            utc_time(certificate.valid_before())
        ));
    }
    if now < certificate.valid_after() {
        return Some(format!(
            "is not valid until {}; check this machine's clock",
            utc_time(certificate.valid_after())
        ));
    }
    None
}

/// A Unix time as a UTC timestamp, or as the number when it is out of range.
fn utc_time(unix_seconds: u64) -> String {
    i64::try_from(unix_seconds)
        .ok()
        .and_then(|seconds| Timestamp::from_second(seconds).ok())
        .map_or_else(
            || format!("Unix time {unix_seconds}"),
            |timestamp| timestamp.to_string(),
        )
}

pub(crate) fn certificate_file_problem(path: &Path, now: u64) -> Option<String> {
    let text = match host_ca::read_regular_text_bounded(path, CREDENTIAL_FILE_MAX_BYTES) {
        host_ca::RegularFileRead::Missing => {
            return Some(
                "does not exist; log in to obtain it (for Teleport: `tsh login`), or remove its \
                 CertificateFile line"
                    .to_owned(),
            );
        }
        host_ca::RegularFileRead::NonRegular => {
            return Some(
                "is not a regular file; log in again to replace it (for Teleport: `tsh login`)"
                    .to_owned(),
            );
        }
        host_ca::RegularFileRead::Unreadable => {
            return Some(
                "could not be read as an OpenSSH certificate; log in again to replace it \
                 (for Teleport: `tsh login`)"
                    .to_owned(),
            );
        }
        host_ca::RegularFileRead::Text(text) => text,
    };
    match Certificate::from_openssh(&text) {
        Ok(certificate) => certificate_validity_problem(&certificate, now),
        Err(_) => Some(
            "could not be read as an OpenSSH certificate; log in again to replace it \
             (for Teleport: `tsh login`)"
                .to_owned(),
        ),
    }
}

/// Refuses a `ProxyCommand` connection whose configured certificate cannot
/// authenticate, before the command is started.
///
/// Every `CertificateFile` of the target must exist, load, and be inside its
/// validity window. On any other route a certificate that fails these is
/// skipped and the next credential is tried.
///
/// # Errors
///
/// What is wrong with the first certificate that cannot be used, and what to
/// do about it.
fn refuse_unusable_certificates(target: &ResolvedTarget, now: u64) -> Result<(), String> {
    for path in &target.certificate_files {
        if let Some(problem) = certificate_file_problem(path, now) {
            return Err(format!(
                "certificate {} {problem}. The ProxyCommand was not started",
                path.display()
            ));
        }
    }
    Ok(())
}

/// Tries one key file, when it exists; `true` once it is accepted.
async fn authenticate_with_key_file(
    session: &mut client::Handle<KeyVerifier>,
    target: &ResolvedTarget,
    path: &Path,
    attempts: &mut Vec<String>,
) -> bool {
    let text = match host_ca::read_regular_text_bounded(path, CREDENTIAL_FILE_MAX_BYTES) {
        host_ca::RegularFileRead::Missing => return false,
        host_ca::RegularFileRead::NonRegular | host_ca::RegularFileRead::Unreadable => {
            attempts.push(format!("{}: could not be loaded", path.display()));
            return false;
        }
        host_ca::RegularFileRead::Text(text) => text,
    };
    let Ok(key) = keys::decode_secret_key(&text, None) else {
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
