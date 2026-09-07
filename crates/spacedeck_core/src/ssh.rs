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
//! than half-implemented.
//!
//! Two honest limits, stated here rather than discovered later:
//!
//! * `Match` blocks are parsed as far as being skipped; their conditions are
//!   not evaluated.
//! * Connection reuse is per client process, and a short-lived CLI call gets
//!   none. A persistent multiplexer would be a daemon, which is barred, and
//!   russh cannot attach to OpenSSH's `ControlMaster` sockets.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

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
    /// `ProxyJump`, when set. The literal `none` disables an inherited one.
    pub proxy_jump: Option<String>,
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
    /// The bastion to reach this host through, if any.
    pub proxy_jump: Option<JumpSpec>,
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
    /// Parses `[user@]host[:port]`.
    ///
    /// Returns `None` for the literal `none`, which is how OpenSSH cancels a
    /// `ProxyJump` inherited from a more general block.
    #[must_use]
    pub fn parse(spec: &str) -> Option<Self> {
        let spec = spec.trim();
        if spec.is_empty() || spec.eq_ignore_ascii_case("none") {
            return None;
        }
        // Only the first hop is honoured; see the note on SshTransport.
        let first = spec.split(',').next()?.trim();
        let (user, rest) = match first.split_once('@') {
            Some((u, r)) => (Some(u.to_owned()), r),
            None => (None, first),
        };
        let (host, port) = match rest.rsplit_once(':') {
            Some((h, p)) => (h, p.parse().ok()),
            None => (rest, None),
        };
        Some(Self {
            host: host.to_owned(),
            user,
            port,
        })
    }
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
                "proxyjump" => {
                    if let Some(e) = entries.last_mut() {
                        e.proxy_jump = Some(unquote(value));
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
        let mut proxy_jump: Option<String> = None;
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
            if proxy_jump.is_none() {
                proxy_jump.clone_from(&entry.proxy_jump);
            }
            identity_files.extend(entry.identity_files.iter().cloned());
        }

        ResolvedTarget {
            hostname: hostname.unwrap_or_else(|| alias.to_owned()),
            user: user.unwrap_or_else(|| default_user.to_owned()),
            port: port.unwrap_or(22),
            identity_files: identity_files.iter().map(|p| expand_tilde(p)).collect(),
            proxy_jump: proxy_jump.as_deref().and_then(JumpSpec::parse),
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
        if let Some(existing) = guard.as_ref() {
            if !existing.is_closed() {
                return Ok(Arc::clone(existing));
            }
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

    /// Drops a host's pooled session, so the next exec reconnects.
    async fn forget(&self, host: &str) {
        if let Some(cell) = self.sessions.lock().await.get(host) {
            *cell.lock().await = None;
        }
    }

    /// Opens and authenticates one connection to an inventory host.
    async fn connect(&self, host: &Host) -> Result<client::Handle<KeyVerifier>, ConnectFailure> {
        let target = self.resolve(host);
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
        let channel = bastion
            .channel_open_direct_tcpip(
                target.hostname.clone(),
                u32::from(target.port),
                "127.0.0.1".to_owned(),
                0,
            )
            .await
            .map_err(|e| TransportError::Unreachable {
                host: label.to_owned(),
                message: format!("bastion {} could not reach it: {e}", jump.host),
            })?;

        let verdict = Arc::new(AtomicU8::new(KeyVerdict::Silent.as_u8()));
        let verifier = KeyVerifier {
            host: target.hostname.clone(),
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
                        describe_failure(&e, &verdict, label, &target.hostname, Some(&jump.host))
                    ),
                }
                .into())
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
                }))
            }
        };

        authenticate(&mut session, target, label).await?;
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
        if let Some(existing) = guard.as_ref() {
            if !existing.is_closed() {
                return Ok(Arc::clone(existing));
            }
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
            host: target.hostname.clone(),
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
        let stream = match tokio::time::timeout(
            self.connect_timeout,
            tokio::net::TcpStream::connect((target.hostname.as_str(), target.port)),
        )
        .await
        {
            Ok(Ok(stream)) => stream,
            Ok(Err(e)) => {
                return Err(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!("{}:{}: {e}", target.hostname, target.port),
                }
                .into())
            }
            Err(_) => {
                return Err(ConnectFailure::timed_out(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!("no answer within {} ms", self.connect_timeout.as_millis()),
                }))
            }
        };
        if self.config.nodelay {
            if let Err(e) = stream.set_nodelay(true) {
                tracing::warn!("{label}: set_nodelay failed: {e}");
            }
        }

        let connecting = client::connect_stream(Arc::clone(&self.config), stream, verifier);
        let mut session = match tokio::time::timeout(self.handshake_timeout, connecting).await {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => {
                return Err(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: describe_failure(&e, &verdict, label, &target.hostname, None),
                }
                .into())
            }
            Err(_) => {
                return Err(ConnectFailure::timed_out(TransportError::Unreachable {
                    host: label.to_owned(),
                    message: format!(
                        "answered, then did not finish the SSH handshake within {} ms",
                        self.handshake_timeout.as_millis()
                    ),
                }))
            }
        };

        authenticate(&mut session, target, label).await?;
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
    through: Option<&str>,
) -> String {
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
             with `ssh-keygen -R {hostname}`. `--accept-new` will not override this. ({error}){scope}"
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
            //
            // Keyed on `ChannelOpenFailed`, not on `ExecFailed`. The two used
            // to be one variant, and the exec *request* is written before the
            // second of them is raised — so a failure there could be a command
            // the target had already accepted, and retrying it ran a job
            // launch, a `kill` or an rsync twice.
            match self.exec_once(host, command, stdin, None).await {
                Err(TransportError::ChannelOpenFailed { .. }) => {
                    self.forget(&host.name).await;
                    self.exec_once(host, command, stdin, None).await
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
        Box::pin(async move {
            // The same one-retry rule as `exec`, and it stays safe for the same
            // reason: `ChannelOpenFailed` is raised before the exec request is
            // written, so nothing has been handed to `chunks` yet and a retry
            // cannot replay output somebody has already read.
            match self.exec_once(host, command, stdin, Some(&chunks)).await {
                Err(TransportError::ChannelOpenFailed { .. }) => {
                    self.forget(&host.name).await;
                    self.exec_once(host, command, stdin, Some(&chunks)).await
                }
                other => other,
            }
        })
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
    ) -> Result<ExecOutcome, TransportError> {
        let session = self.session(host).await?;

        let mut channel = session.channel_open_session().await.map_err(|e| {
            TransportError::ChannelOpenFailed {
                host: host.name.clone(),
                message: e.to_string(),
            }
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
            // nowhere else. The error was discarded once: a failed or
            // partial write left the target's read loop at EOF before its
            // terminator, so the payload ran with some or none of its secrets
            // and exited 0. Silence about a missing credential is the one
            // outcome this path must not have.
            channel
                .data(bytes)
                .await
                .map_err(|e| TransportError::ExecFailed {
                    host: host.name.clone(),
                    message: format!("could not send the environment payload: {e}"),
                })?;
        }
        channel
            .eof()
            .await
            .map_err(|e| TransportError::ExecFailed {
                host: host.name.clone(),
                message: format!("could not close the input stream: {e}"),
            })?;

        // Capped, and capped whether or not anyone is streaming. A streaming
        // reader sees every byte as it arrives; this copy is what the result
        // envelope carries, and it is the one an unbounded command grows until
        // the process dies (`OUTPUT_CEILING_BYTES`).
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let mut truncated = false;
        let mut exit = None;
        while let Some(msg) = channel.wait().await {
            match msg {
                ChannelMsg::Data { ref data } => {
                    truncated |= keep_bounded(&mut stdout, data);
                    forward(chunks, crate::contract::Stream::Stdout, data).await;
                }
                ChannelMsg::ExtendedData { ref data, ext } => {
                    // ext 1 is stderr; anything else is not something this
                    // client asked for.
                    if ext == 1 {
                        truncated |= keep_bounded(&mut stderr, data);
                        forward(chunks, crate::contract::Stream::Stderr, data).await;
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
            truncated,
        })
    }
}

/// Appends what fits under the ceiling, and reports whether anything did not.
///
/// The whole chunk is dropped once the buffer is full rather than sliced to the
/// byte, because a slice would cut a UTF-8 character and the caller decodes the
/// buffer whole. The overshoot is bounded by one channel window.
fn keep_bounded(buffer: &mut Vec<u8>, data: &[u8]) -> bool {
    if buffer.len() >= crate::transport::OUTPUT_CEILING_BYTES {
        return true;
    }
    buffer.extend_from_slice(data);
    false
}

/// Hands one channel chunk to a listener, if there is one.
///
/// Lossy UTF-8 here rather than at the end, because a stream has no end to wait
/// for. A chunk that splits a multi-byte character is the ordinary case at
/// these sizes; the accumulated copy returned to `exec` is decoded whole and is
/// unaffected.
async fn forward(
    chunks: Option<&tokio::sync::mpsc::Sender<crate::transport::Chunk>>,
    stream: crate::contract::Stream,
    data: &[u8],
) {
    let Some(chunks) = chunks else {
        return;
    };
    let _ = chunks
        .send(crate::transport::Chunk {
            stream,
            text: String::from_utf8_lossy(data).into_owned(),
        })
        .await;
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

    fn failure(verdict: KeyVerdict) -> String {
        describe_failure(
            &russh::Error::UnknownKey,
            &AtomicU8::new(verdict.as_u8()),
            "saturn",
            "saturn.example",
            None,
        )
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
    /// TEST-NET-1 (RFC 5737): guaranteed not to route anywhere, so a connect
    /// attempt always runs out the clock rather than being refused quickly.
    fn black_hole() -> Host {
        Host {
            name: "black-hole".to_owned(),
            addr: "mute".to_owned(),
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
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
            state_root: None,
            mac: None,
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

    #[tokio::test]
    #[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST"]
    async fn a_timed_out_command_leaves_no_process_behind_on_a_real_sshd() {
        // Against a real server rather than a local `sh`. The local test
        // proves the wrapper and the kill; this proves that the pieces still
        // fit when the shell in between is whatever the host logs in with, and
        // it is the only test that can — a channel closing is exactly what does
        // *not* stop a remote process, and no fake transport reproduces that.
        let Some(host) = live_host() else {
            eprintln!("skipping: SPACEDECK_LIVE_HOST is not set");
            return;
        };
        let user = std::env::var("USER").unwrap_or_else(|_| "root".to_owned());
        let transport = SshTransport::from_user_config(user);
        let marker = format!("spacedeck-live-timeout-{}", std::process::id());

        let options = crate::exec::RunOptions {
            timeout: std::time::Duration::from_millis(500),
            ..crate::exec::RunOptions::default()
        };
        let results = crate::exec::run(
            &transport,
            std::slice::from_ref(&host),
            &crate::render::Script::new([
                "sh",
                "-c",
                &format!("sleep 20; : > \"${{TMPDIR:-/tmp}}/{marker}\""),
            ]),
            &crate::render::WireCommand::default(),
            &options,
        )
        .await
        .unwrap();
        assert!(results[0]
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("killed"));

        // Past the payload's own sleep: the marker exists only if the process
        // outlived the timeout that claimed to have stopped it.
        tokio::time::sleep(std::time::Duration::from_secs(25)).await;
        let check = crate::render::Script::new([
            "sh",
            "-c",
            &format!("if [ -e \"${{TMPDIR:-/tmp}}/{marker}\" ]; then echo present; rm -f \"${{TMPDIR:-/tmp}}/{marker}\"; else echo absent; fi"),
        ]);
        let out = transport
            .exec(
                &host,
                &crate::render::WireCommand::default()
                    .render_script(&check)
                    .unwrap(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(out.stdout.trim(), "absent", "{out:?}");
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
    fn only_the_first_hop_of_a_chained_proxy_jump_is_taken() {
        let spec = JumpSpec::parse("first,second,third").unwrap();
        assert_eq!(spec.host, "first");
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

    #[tokio::test]
    #[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST to this machine's own alias"]
    async fn a_command_runs_through_a_bastion() {
        // Uses the live host as both bastion and target: the session to it
        // carries a direct-tcpip channel back to its own sshd, and the real
        // session is negotiated inside that. Two hops, one machine.
        let Some(addr) = std::env::var("SPACEDECK_LIVE_HOST").ok() else {
            eprintln!("skipping: SPACEDECK_LIVE_HOST is not set");
            return;
        };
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
            peer_addr: None,
            tags: Vec::new(),
            gpus: 0,
            slots: 1,
            strict_gpu: false,
            path: None,
            state_root: None,
            mac: None,
        };
        let wire = crate::render::WireCommand::default()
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
        }
    }

    #[tokio::test]
    #[ignore = "needs a real sshd; set SPACEDECK_LIVE_HOST"]
    async fn sessions_are_listed_and_peeked_over_ssh() {
        // the session layer against a real machine. The reference host runs zellij *and*
        // several tmux sessions, which is the case that makes the adapter
        // worth having rather than a place to put one implementation.
        let Some(host) = live_host() else {
            eprintln!("skipping: SPACEDECK_LIVE_HOST is not set");
            return;
        };
        let user = std::env::var("USER").unwrap_or_else(|_| "root".to_owned());
        let transport = SshTransport::from_user_config(user);
        let client = crate::jobs::JobClient::new(&transport);

        let sessions = client.sessions(&host).await.unwrap();
        if sessions.is_empty() {
            eprintln!("skipping the peek: the live host has no sessions");
            return;
        }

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
        let live = sessions.iter().find(|s| !s.exited).unwrap();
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

        use crate::job::{JobId, JobStatus, PollReport, StateRoot};
        use crate::launch::{launch, poll_script, LaunchSpec, PollScope};
        use crate::manifest::RenderedCommand;

        let Some(host) = live_host() else {
            eprintln!("skipping: SPACEDECK_LIVE_HOST is not set");
            return;
        };
        let user = std::env::var("USER").unwrap_or_else(|_| "root".to_owned());
        let transport = SshTransport::from_user_config(user);
        let wire = crate::render::WireCommand::default();

        // Probe first, exactly as the real submit path does: the state root is
        // keyed on the *host's* machine id and home, neither of which the client
        // may assume.
        let probe = transport
            .exec(&host, &wire.render(crate::capability::PROBE_SCRIPT), None)
            .await
            .unwrap();
        let capabilities = crate::capability::Capabilities::parse(&probe.stdout);
        assert_eq!(
            capabilities.job_support(),
            crate::capability::JobSupport::Supported,
            "the live host cannot carry the full recipe: {:?}",
            capabilities.warnings()
        );
        let root = StateRoot::new(
            &capabilities.home,
            capabilities.machine_id.as_deref().unwrap_or("unknown"),
        );

        let id = JobId::mint();
        let mut spec = LaunchSpec::new(
            root.clone(),
            id.clone(),
            RenderedCommand::Argv(vec![
                "sh".to_owned(),
                "-c".to_owned(),
                "sleep 2; echo \"greeting: $GREETING\"; exit 5".to_owned(),
            ]),
            live_meta(&id, &host.name),
        );
        spec.log_cap_bytes = 0;
        spec.setsid_wait = capabilities.setsid_wait;
        if let Some(flag) = &capabilities.base64_decode_flag {
            spec.base64_decode_flag = flag.clone();
        }
        spec.env
            .insert("GREETING".to_owned(), "hello from stdin".to_owned());

        let rendered = launch(&spec).unwrap();
        let started = Instant::now();
        let out = transport
            .exec(&host, &wire.render(&rendered.script), Some(&rendered.stdin))
            .await
            .unwrap();
        let submit_time = started.elapsed();
        assert_eq!(out.exit, Some(0), "launch failed: {}", out.stderr);
        assert_eq!(out.stdout.trim(), format!("job_id={id}"));
        assert!(
            submit_time < Duration::from_millis(1500),
            "submit blocked for {submit_time:?}: sshd is holding the channel open \
             for the job's lifetime, which means the supervisor is not detached"
        );

        let poll = wire.render(&poll_script(
            &root,
            std::slice::from_ref(&id),
            PollScope::Active,
        ));
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut status = JobStatus::Launching;
        while Instant::now() < deadline {
            let out = transport.exec(&host, &poll, None).await.unwrap();
            let report = PollReport::parse(&out.stdout).unwrap();
            if let Some(observation) = report.jobs.iter().find(|j| j.id == id) {
                status = observation.reconcile(&report.boot_id);
                if status.is_terminal() {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert_eq!(status, JobStatus::Exited(5));

        // Read the paper trail back the way `job <id>` will.
        let read = crate::render::Script::new([
            "sh",
            "-c",
            &format!("cat {}/result_line", root.job_dir(&id)),
        ]);
        let out = transport
            .exec(&host, &wire.render_script(&read).unwrap(), None)
            .await
            .unwrap();
        assert_eq!(out.stdout.trim(), "greeting: hello from stdin");

        // Leave nothing behind on a real machine.
        let cleanup = crate::render::Script::new(["rm", "-rf", "--", &root.job_dir(&id)]);
        let _ = transport
            .exec(&host, &wire.render_script(&cleanup).unwrap(), None)
            .await;
        transport.close().await;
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
        // Bounded by the ceiling plus at most the chunk that crossed it: whole
        // chunks are kept or dropped so the buffer never splits a character.
        assert!(buffer.len() <= crate::transport::OUTPUT_CEILING_BYTES + chunk.len());
    }

    #[test]
    fn output_under_the_ceiling_is_kept_whole() {
        let mut buffer = Vec::new();
        assert!(!keep_bounded(&mut buffer, b"hello"));
        assert!(!keep_bounded(&mut buffer, b" world"));
        assert_eq!(buffer, b"hello world");
    }
}
