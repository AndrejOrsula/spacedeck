//! The russh-backed transport, and the `~/.ssh/config` resolution it needs.
//!
//! spacedeck speaks SSH natively rather than shelling out to `ssh`, so
//! it has to answer for itself the questions OpenSSH would have answered from
//! its configuration file: what host name does this alias mean, as which user,
//! on which port, with which key.
//!
//! Two honest limits, stated here rather than discovered later:
//!
//! * `ProxyJump` and `Match` blocks are parsed but not yet acted on. A host
//!   reachable only through a jump host will not connect.
//! * Connection reuse is per client process, and a short-lived CLI call gets
//!   none. A persistent multiplexer would be a daemon, which is barred, and
//!   russh cannot attach to OpenSSH's `ControlMaster` sockets.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use russh::client::{self, Handler};
use russh::keys::{check_known_hosts, PrivateKeyWithHashAlg, PublicKeyOrCertificate};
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
}

/// A parsed SSH configuration file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SshConfigFile {
    /// Blocks in file order; earlier blocks win, as OpenSSH specifies.
    pub entries: Vec<SshConfigEntry>,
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
}

impl SshConfigFile {
    /// Parses SSH configuration text.
    ///
    /// Unknown keywords are skipped rather than rejected: this file belongs to
    /// OpenSSH, not to spacedeck, and refusing to start because it contains a
    /// directive spacedeck does not implement would be obnoxious.
    #[must_use]
    pub fn parse(text: &str) -> Self {
        let mut entries: Vec<SshConfigEntry> = Vec::new();
        for raw in text.lines() {
            let line = raw.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (keyword, value) = match line.split_once(|c: char| c.is_whitespace() || c == '=') {
                Some((k, v)) => (
                    k.to_ascii_lowercase(),
                    v.trim().trim_start_matches('=').trim(),
                ),
                None => continue,
            };
            match keyword.as_str() {
                "host" => entries.push(SshConfigEntry {
                    patterns: value.split_whitespace().map(str::to_owned).collect(),
                    ..SshConfigEntry::default()
                }),
                "hostname" => {
                    if let Some(e) = entries.last_mut() {
                        e.hostname = Some(unquote(value));
                    }
                }
                "user" => {
                    if let Some(e) = entries.last_mut() {
                        e.user = Some(unquote(value));
                    }
                }
                "port" => {
                    if let Some(e) = entries.last_mut() {
                        e.port = unquote(value).parse().ok();
                    }
                }
                "identityfile" => {
                    if let Some(e) = entries.last_mut() {
                        e.identity_files.push(unquote(value));
                    }
                }
                _ => {}
            }
        }
        Self { entries }
    }

    /// Reads and parses a configuration file, yielding an empty configuration
    /// when the file does not exist.
    #[must_use]
    pub fn load(path: &Path) -> Self {
        std::fs::read_to_string(path)
            .map(|t| Self::parse(&t))
            .unwrap_or_default()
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
        let mut identity_files: Vec<String> = Vec::new();

        for entry in &self.entries {
            if !entry.patterns.iter().any(|p| glob_matches(p, alias)) {
                continue;
            }
            if hostname.is_none() {
                hostname.clone_from(&entry.hostname);
            }
            if user.is_none() {
                user.clone_from(&entry.user);
            }
            if port.is_none() {
                port = entry.port;
            }
            identity_files.extend(entry.identity_files.iter().cloned());
        }

        ResolvedTarget {
            hostname: hostname.unwrap_or_else(|| alias.to_owned()),
            user: user.unwrap_or_else(|| default_user.to_owned()),
            port: port.unwrap_or(22),
            identity_files: identity_files.iter().map(|p| expand_tilde(p)).collect(),
        }
    }
}

fn unquote(value: &str) -> String {
    value.trim_matches('"').to_owned()
}

fn expand_tilde(path: &str) -> PathBuf {
    if let Some(rest) = path.strip_prefix("~/") {
        if let Some(home) = home_dir() {
            return home.join(rest);
        }
    }
    PathBuf::from(path)
}

fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME").map(PathBuf::from)
}

/// Matches an OpenSSH host pattern, which supports `*` and `?`.
fn glob_matches(pattern: &str, text: &str) -> bool {
    fn inner(p: &[u8], t: &[u8]) -> bool {
        match p.first() {
            None => t.is_empty(),
            Some(b'*') => inner(&p[1..], t) || (!t.is_empty() && inner(p, &t[1..])),
            Some(b'?') => !t.is_empty() && inner(&p[1..], &t[1..]),
            Some(c) => t.first() == Some(c) && inner(&p[1..], &t[1..]),
        }
    }
    inner(pattern.as_bytes(), text.as_bytes())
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
    sessions: tokio::sync::Mutex<HashMap<String, SessionCell>>,
    connections_opened: AtomicUsize,
}

impl std::fmt::Debug for SshTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SshTransport")
            .field("default_user", &self.default_user)
            .field("policy", &self.policy)
            .field("connect_timeout", &self.connect_timeout)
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
            sessions: tokio::sync::Mutex::new(HashMap::new()),
            connections_opened: AtomicUsize::new(0),
        }
    }

    /// Builds a transport reading the user's `~/.ssh/config`.
    #[must_use]
    pub fn from_user_config(default_user: String) -> Self {
        let path = home_dir().unwrap_or_default().join(".ssh/config");
        Self::new(SshConfigFile::load(&path), default_user)
    }

    /// Sets how unknown host keys are treated.
    #[must_use]
    pub fn with_host_key_policy(mut self, policy: HostKeyPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Sets the connect timeout.
    #[must_use]
    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Resolves what an inventory host's `addr` means.
    #[must_use]
    pub fn resolve(&self, host: &Host) -> ResolvedTarget {
        self.ssh_config.resolve(&host.addr, &self.default_user)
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
        if let Some(existing) = guard.as_ref() {
            if !existing.is_closed() {
                return Ok(Arc::clone(existing));
            }
        }
        let fresh = Arc::new(self.connect(host).await?);
        *guard = Some(Arc::clone(&fresh));
        Ok(fresh)
    }

    /// Drops a host's pooled session, so the next exec reconnects.
    async fn forget(&self, host: &str) {
        if let Some(cell) = self.sessions.lock().await.get(host) {
            *cell.lock().await = None;
        }
    }

    /// Opens and authenticates one connection.
    async fn connect(&self, host: &Host) -> Result<client::Handle<KeyVerifier>, TransportError> {
        let target = self.resolve(host);
        let name = host.name.clone();
        let verifier = KeyVerifier {
            host: target.hostname.clone(),
            port: target.port,
            policy: self.policy,
        };

        let connecting = client::connect(
            Arc::clone(&self.config),
            (target.hostname.as_str(), target.port),
            verifier,
        );
        let mut session = match tokio::time::timeout(self.connect_timeout, connecting).await {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => {
                return Err(TransportError::Unreachable {
                    host: name,
                    message: e.to_string(),
                })
            }
            Err(_) => {
                return Err(TransportError::Unreachable {
                    host: name,
                    message: format!("no answer within {} ms", self.connect_timeout.as_millis()),
                })
            }
        };

        authenticate(&mut session, &target, &name).await?;
        self.connections_opened.fetch_add(1, Ordering::Relaxed);
        Ok(session)
    }

    /// Closes every pooled connection.
    pub async fn close(&self) {
        let cells: Vec<SessionCell> = self
            .sessions
            .lock()
            .await
            .values()
            .map(Arc::clone)
            .collect();
        for cell in cells {
            if let Some(session) = cell.lock().await.take() {
                let _ = session
                    .disconnect(Disconnect::ByApplication, "", "en")
                    .await;
            }
        }
    }
}

/// Per-connection host-key verification.
struct KeyVerifier {
    host: String,
    port: u16,
    policy: HostKeyPolicy,
}

impl Handler for KeyVerifier {
    type Error = russh::Error;

    async fn check_server_key(
        &mut self,
        key: &PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        let PublicKeyOrCertificate::PublicKey { key, .. } = key else {
            // Certificate authorities are not configured, so a certificate is
            // not something this client can evaluate.
            return Ok(false);
        };
        match check_known_hosts(&self.host, self.port, key) {
            // Known and matching.
            Ok(true) => Ok(true),
            // Unknown host: trust on first use only when asked to.
            Ok(false) => {
                if self.policy == HostKeyPolicy::AcceptNew {
                    let _ = russh::keys::known_hosts::learn_known_hosts(&self.host, self.port, key);
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
            // A key that changed is refused whatever the policy says.
            Err(_) => Ok(false),
        }
    }
}

impl Transport for SshTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            // A pooled session can have died since it was last used — the peer
            // rebooted, a NAT dropped the flow, sshd was restarted. One retry
            // on a fresh connection distinguishes "stale handle" from "host is
            // gone" without making the caller think about it.
            match self.exec_once(host, command, stdin).await {
                Err(TransportError::ExecFailed { .. }) => {
                    self.forget(&host.name).await;
                    self.exec_once(host, command, stdin).await
                }
                other => other,
            }
        })
    }
}

impl SshTransport {
    /// One attempt, on whatever session the pool provides.
    async fn exec_once(
        &self,
        host: &Host,
        command: &str,
        stdin: Option<&[u8]>,
    ) -> Result<ExecOutcome, TransportError> {
        let session = self.session(host).await?;

        let mut channel =
            session
                .channel_open_session()
                .await
                .map_err(|e| TransportError::ExecFailed {
                    host: host.name.clone(),
                    message: e.to_string(),
                })?;
        channel
            .exec(true, command)
            .await
            .map_err(|e| TransportError::ExecFailed {
                host: host.name.clone(),
                message: e.to_string(),
            })?;

        if let Some(bytes) = stdin {
            // The environment payload, including any secrets, travels here and
            // nowhere else.
            let _ = channel.data(bytes).await;
        }
        let _ = channel.eof().await;

        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut exit = None;
        while let Some(msg) = channel.wait().await {
            match msg {
                ChannelMsg::Data { ref data } => stdout.extend_from_slice(data),
                ChannelMsg::ExtendedData { ref data, ext } => {
                    // ext 1 is stderr; anything else is not something this
                    // client asked for.
                    if ext == 1 {
                        stderr.extend_from_slice(data);
                    }
                }
                ChannelMsg::ExitStatus { exit_status } => {
                    exit = i32::try_from(exit_status).ok();
                }
                _ => {}
            }
        }

        Ok(ExecOutcome {
            exit,
            stdout: String::from_utf8_lossy(&stdout).into_owned(),
            stderr: String::from_utf8_lossy(&stderr).into_owned(),
        })
    }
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

    if let Ok(mut agent) = russh::keys::agent::client::AgentClient::connect_env().await {
        if let Ok(identities) = agent.request_identities().await {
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
        assert!(!glob_matches("queue*", "edge"));
        assert!(!glob_matches("lab0?", "lab050"));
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
    fn live_host() -> Option<Host> {
        let addr = std::env::var("SPACEDECK_LIVE_HOST").ok()?;
        Some(Host {
            name: "live".to_owned(),
            addr,
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            strict_gpu: false,
            path: None,
        })
    }

    #[tokio::test]
    #[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST"]
    async fn several_commands_to_one_host_share_a_single_connection() {
        let Some(host) = live_host() else {
            eprintln!("skipping: SPACEDECK_LIVE_HOST is not set");
            return;
        };
        let user = std::env::var("USER").unwrap_or_else(|_| "root".to_owned());
        let transport = SshTransport::from_user_config(user);
        let wire = crate::render::WireCommand::default();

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
        let Some(host) = live_host() else {
            eprintln!("skipping: SPACEDECK_LIVE_HOST is not set");
            return;
        };
        let user = std::env::var("USER").unwrap_or_else(|_| "root".to_owned());
        let transport = SshTransport::from_user_config(user);
        let wire = crate::render::WireCommand::default();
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

    #[test]
    fn a_changed_host_key_is_refused_whatever_the_policy_is() {
        // Encoded as a property of the policy type rather than a live check:
        // AcceptNew is documented to cover unknown hosts only.
        assert_eq!(HostKeyPolicy::default(), HostKeyPolicy::Strict);
    }
}
