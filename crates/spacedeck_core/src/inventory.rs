//! Fleet hosts, their capabilities and permitted operations.
//!
//! The inventory is also the allowlist: unlisted hosts require an explicit override.
//! `config init` imports SSH hosts as proposals, not grants.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::hostset::{HostCatalog, HostSetError};
use crate::manifest::Window;

// Preserve the public path after sharing weekdays with windows.
pub use crate::manifest::Weekday;
use crate::sync::SyncProfile;
use crate::token::TokenAuthority;
use crate::usage::Usage;
use crate::{hostset, telemetry, wake};
#[cfg(feature = "system")]
use jiff::tz::TimeZone;
use std::fmt::{Display, Formatter};
use std::net::Ipv6Addr;
#[cfg(feature = "system")]
use std::process::Command;
#[cfg(feature = "system")]
use std::process::Stdio;
#[cfg(feature = "system")]
use std::thread;
use std::{fmt, time};

/// The tag that removes a host from `@all` and from every exec verb.
///
/// Used for hosts that are in the inventory only so `sync` can reach them —
/// the university clusters, which are sync-only scope.
pub const NO_EXEC_TAG: &str = "no-exec";

/// A parsed `config.toml`, before host patterns are expanded.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Client-wide defaults.
    #[serde(default)]
    pub defaults: Defaults,
    /// Blast-radius caps.
    #[serde(default)]
    pub limits: Limits,
    /// Host specifications, keyed by name or rangeset pattern.
    #[serde(default)]
    pub hosts: BTreeMap<String, HostSpec>,
    /// Named groups, each a list of host names or rangeset patterns.
    ///
    /// `all` is reserved: `@all` always means every host in the inventory.
    /// A name must be selectable as `@name`: it cannot be empty, begin or end
    /// with whitespace, contain `,` or `!` outside brackets, or leave a
    /// bracket open.
    #[serde(default)]
    pub groups: BTreeMap<String, Vec<String>>,
    /// Named sync profiles, keyed by profile name.
    ///
    /// These live beside the inventory because a profile names a host set, and
    /// a host set only means something against this file's hosts.
    #[serde(default)]
    pub sync: BTreeMap<String, SyncProfile>,
    /// Local commands run by whichever client observed an event.
    #[serde(default)]
    pub hooks: Hooks,
    /// What spacedeck's own SSH client may start on this machine.
    #[serde(default)]
    pub ssh: Ssh,
    /// Cockpit preferences.
    #[serde(default)]
    pub tui: Tui,
    /// The read-path counter, off unless enabled.
    #[serde(default)]
    pub usage: Usage,
    /// Stable target authority for idempotency tokens, shared by every client.
    ///
    /// No implicit authority is selected from placement candidates. Omitting
    /// this block disables new token claims without affecting untokened work.
    #[serde(default)]
    pub token_authority: Option<TokenAuthority>,
}

/// Expands and runs a local hook without blocking job completion.
///
/// Returns an error message if spawning fails, or `None` if it runs or is not
/// configured. The child is reaped on a separate thread; hook failures do not
/// change completed job results.
#[cfg(feature = "system")]
#[must_use]
pub fn fire_hook(argv: &[String], vars: &[(&str, &str)]) -> Option<String> {
    if argv.is_empty() {
        return None;
    }
    let rendered: Vec<String> = argv.iter().map(|a| expand_hook(a, vars)).collect();
    match Command::new(&rendered[0])
        .args(&rendered[1..])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
    {
        Ok(mut child) => {
            thread::spawn(move || {
                let _ = child.wait();
            });
            None
        }
        Err(e) => Some(format!(
            "hook {:?} could not be run: {e}",
            rendered.join(" ")
        )),
    }
}

/// Substitutes `{name}` placeholders in one hook argument.
///
/// One pass, left to right. Sequential `replace` calls would expand a
/// placeholder that arrived *inside* a substituted value — a job tag containing
/// `{status}` would be rewritten by the next substitution — and a value is
/// data, never template. An unknown placeholder is left as written, so a typo
/// is visible in the notification rather than silently blank.
#[cfg(feature = "system")]
fn expand_hook(text: &str, vars: &[(&str, &str)]) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(open) = rest.find('{') {
        out.push_str(&rest[..open]);
        let after = &rest[open + 1..];
        let Some(close) = after.find('}') else {
            out.push_str(&rest[open..]);
            return out;
        };
        let name = &after[..close];
        if let Some((_, value)) = vars.iter().find(|(n, _)| *n == name) {
            out.push_str(value);
        } else {
            out.push('{');
            out.push_str(name);
            out.push('}');
        }
        rest = &after[close + 1..];
    }
    out.push_str(rest);
    out
}

/// Local commands run when something happens on the fleet.
///
/// The generic answer to "notify me". A job's terminal transition is observed
/// by whichever client is watching — the drain client, `tail --follow`,
/// `watch`, or the cockpit's refresh — and that client runs the argv *locally*.
/// That serves `notify-send`, `ntfy`, a `zellij pipe` into a plugin, a phone
/// push through `termux-notification`, or a bell, and spacedeck learns none of
/// them.
///
/// Deliberately not a daemon. If no client is watching, nothing fires, and the
/// job record on the target is still the truth — the honesty about
/// supervision, applied to notifications. A hook is a convenience for a person
/// sitting there, never a delivery guarantee.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Hooks {
    /// Run when a job reaches a terminal state.
    ///
    /// An argv array, never a shell string. Each element may contain
    /// `{job_id}`, `{host}`, `{tag}`, `{manifest}`, or `{status}`.
    ///
    /// ```toml
    /// [hooks]
    /// job_done = ["notify-send", "spacedeck", "{job_id} on {host}: {status}"]
    /// ```
    ///
    /// A hook that fails, or that names a program this machine does not have,
    /// is reported once and does not fail the drain: the jobs ran, and a
    /// missing `notify-send` is not a reason to report otherwise.
    #[serde(default)]
    pub job_done: Vec<String>,
}

/// What spacedeck's own SSH client may start on this machine.
///
/// The inventory grants reaching a host. It does not grant running a program
/// here, and an `~/.ssh/config` `ProxyCommand` is one: a host whose
/// configuration names a `ProxyCommand` — directly or on its `ProxyJump`
/// bastion — is refused unless this table lists the command's program.
/// `sync`, `copy`, `fetch` and `shell` are not affected. They run the system
/// `ssh`, which follows `~/.ssh/config` itself.
///
/// The same client reads three more `~/.ssh/config` keywords, with or without
/// a `ProxyCommand`. `CertificateFile` logs in with an OpenSSH certificate
/// and the `IdentityFile` that holds its key, before the agent is asked.
/// `HostKeyAlias` names the host to look up in `known_hosts` and match
/// against a host certificate's principals instead of `HostName` and `Port`.
/// A server that proves itself with a host certificate is accepted only when
/// a `@cert-authority` line for the host names the authority that signed
/// it, in the host's `UserKnownHostsFile` or else in `~/.ssh/known_hosts`.
/// The certificate must list the `HostKeyAlias` (or `HostName` when none is
/// set) as a principal. `--accept-new` never records an authority.
///
/// Every key has a default, so the whole table may be absent.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Ssh {
    /// Absolute paths of the programs a `ProxyCommand` may start.
    ///
    /// Empty by default, which refuses every `ProxyCommand` host. A command
    /// is allowed when its first word is one of these paths, compared as
    /// written: no `PATH` search, no symlink resolution. spacedeck starts
    /// the program directly with the command's words as its arguments, and
    /// the SSH session runs over its standard input and output.
    ///
    /// No shell is involved, so a command that needs one is refused: quotes
    /// and backslashes group words, while variables, substitutions, pipes,
    /// redirections, globs and `~` are not interpreted. `%h`, `%p`, `%r`,
    /// `%n` and `%%` are expanded once; a host, user or alias that begins
    /// with `-` is never passed on. Nothing is started for a host tagged
    /// `no-exec`, or while a `CertificateFile` of the host is missing or
    /// expired.
    ///
    /// ```toml
    /// [ssh]
    /// proxy_commands = ["/usr/local/bin/tsh"]
    /// ```
    #[serde(default)]
    pub proxy_commands: Vec<String>,
}

/// Cockpit preferences.
///
/// Every key has a default, so the whole table may be absent — which it is on
/// every configuration written before it existed.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Tui {
    /// How often the Fleet and Jobs views re-read.
    ///
    /// The same default `status --watch` uses. Refresh pauses while a sweep is
    /// in flight and while a text field has focus, so this is a floor on how
    /// often the cockpit asks, not a promise about how often it redraws.
    #[serde(default = "default_tui_refresh", with = "duration_str")]
    pub refresh: Duration,
    /// Where the cockpit opens a shell, an editor or an attach.
    #[serde(default)]
    pub open_in: OpenIn,
    /// Directories the submit picker offers manifests from.
    #[serde(default = "default_manifest_dirs")]
    pub manifest_dirs: Vec<String>,
    /// Colour scheme.
    #[serde(default)]
    pub theme: Theme,
}

impl Default for Tui {
    fn default() -> Self {
        Self {
            refresh: default_tui_refresh(),
            open_in: OpenIn::default(),
            manifest_dirs: default_manifest_dirs(),
            theme: Theme::default(),
        }
    }
}

fn default_tui_refresh() -> Duration {
    Duration::from_secs(5)
}

fn default_manifest_dirs() -> Vec<String> {
    vec!["~/.config/spacedeck/manifests".to_owned()]
}

/// Where the cockpit puts something that needs a terminal of its own.
///
/// The cockpit is nearly always inside zellij — the fleet's shells auto-attach
/// one on every interactive login — and inside a multiplexer, suspending the
/// whole cockpit to hand over the terminal is the wrong default: the
/// multiplexer exists to hold both.
#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OpenIn {
    /// A pane inside zellij when `$ZELLIJ` is set, and [`Self::Suspend`]
    /// otherwise.
    #[default]
    Auto,
    /// A new zellij pane beside the cockpit.
    Pane,
    /// A new zellij tab.
    Tab,
    /// A floating zellij pane.
    Floating,
    /// Hand over this terminal and take it back on exit.
    Suspend,
}

/// The cockpit's colour scheme.
///
/// Colour is never the only carrier of state: a job's status is a word, not a
/// hue. `mono` exists for e-ink and for ssh-through-a-phone, and `NO_COLOR`
/// selects it whatever this says.
#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Theme {
    /// The default.
    #[default]
    Dark,
    /// For a light terminal background.
    Light,
    /// No colour at all.
    Mono,
}

/// Client-wide defaults.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Defaults {
    /// Login user, when neither the inventory nor `~/.ssh/config` says.
    #[serde(default)]
    pub user: Option<String>,
    /// In-flight SSH operations per command.
    #[serde(default = "default_max_concurrent")]
    pub max_concurrent: usize,
    /// How long to wait for the TCP dial before calling a host unreachable.
    ///
    /// The dial alone, which is what OpenSSH's `ConnectTimeout` bounds too. A
    /// host that does not answer it is off, so this can be short.
    #[serde(default = "default_connect_timeout", with = "duration_str")]
    pub connect_timeout: Duration,
    /// How long the SSH handshake may take after the dial succeeded.
    ///
    /// Separate from the TCP dial timeout: a busy host can accept the
    /// connection before key exchange finishes.
    #[serde(default = "default_handshake_timeout", with = "duration_str")]
    pub handshake_timeout: Duration,
    /// How long a remote command may run; zero means unlimited.
    #[serde(default = "default_command_timeout", with = "duration_str")]
    pub command_timeout: Duration,
    /// Telemetry cache lifetime.
    #[serde(default = "default_sampler_ttl", with = "duration_str")]
    pub sampler_ttl: Duration,
    /// Per-host telemetry, session-list and pane-read deadline; zero is unlimited.
    ///
    /// A cold SSH connect also needs `connect_timeout` + `handshake_timeout`,
    /// doubled through `ProxyJump`; `config check` warns if this is shorter.
    /// Authentication may add time. The target receives TERM, then KILL after
    /// a grace period when `timeout -k` is supported; uninterruptible sleep may
    /// survive. Unreachable results stay cached for `sampler_ttl`.
    #[serde(default = "default_telemetry_timeout", with = "duration_str")]
    pub telemetry_timeout: Duration,
    /// Samples kept per host in the telemetry ring under the state directory.
    ///
    /// Fresh probes append samples; `gpus --idle` reports how many it used.
    /// With no daemon, the time window depends on probe frequency. The default
    /// 288 spans one day at five-minute intervals; zero disables retention.
    #[serde(default = "default_ring_samples")]
    pub ring_samples: u32,
    /// Environment variable names lifted from the client environment into job
    /// environments.
    ///
    /// Values travel as channel data on stdin, never in argv.
    #[serde(default)]
    pub env_passthrough: Vec<String>,
    /// Days a finished job's directory is kept on the target. Zero never prunes.
    ///
    /// Pruning runs on `submit` and `jobs`, not on every drain poll. Job
    /// directories include the mode-0600 `env` file; choose a retention period
    /// that limits how long forwarded secrets remain at rest. Whole days match
    /// portable `find -mtime` behavior.
    #[serde(default = "default_job_retention_days")]
    pub job_retention_days: u32,
    /// Fleet-wide base directory for job state, overriding `~/.local/state`.
    ///
    /// A per-host `state_root` wins over this.
    #[serde(default)]
    pub state_root: Option<String>,
}

impl Default for Defaults {
    fn default() -> Self {
        Self {
            user: None,
            max_concurrent: default_max_concurrent(),
            connect_timeout: default_connect_timeout(),
            handshake_timeout: default_handshake_timeout(),
            command_timeout: default_command_timeout(),
            sampler_ttl: default_sampler_ttl(),
            telemetry_timeout: default_telemetry_timeout(),
            ring_samples: default_ring_samples(),
            env_passthrough: Vec::new(),
            job_retention_days: default_job_retention_days(),
            state_root: None,
        }
    }
}

fn default_max_concurrent() -> usize {
    16
}
fn default_connect_timeout() -> Duration {
    Duration::from_secs(15)
}
fn default_handshake_timeout() -> Duration {
    Duration::from_secs(10)
}
fn default_command_timeout() -> Duration {
    Duration::ZERO
}
fn default_sampler_ttl() -> Duration {
    Duration::from_secs(5)
}
fn default_telemetry_timeout() -> Duration {
    telemetry::DEFAULT_PROBE_DEADLINE
}

fn default_ring_samples() -> u32 {
    288
}

/// Operation caps. Faces may lower these limits, never raise them.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    /// Most hosts one operation may touch.
    ///
    /// If below the fleet size, `@all` exceeds this cap.
    #[serde(default = "default_max_hosts_per_op")]
    pub max_hosts_per_op: usize,
    /// Most jobs a manifest may expand to.
    #[serde(default = "default_max_jobs_per_manifest")]
    pub max_jobs_per_manifest: usize,
    /// Most jobs from one manifest that may run at once.
    #[serde(default = "default_max_running_per_manifest")]
    pub max_running_per_manifest: usize,
    /// Cap on zero-slot coordinator jobs per host.
    #[serde(default = "default_max_tenants")]
    pub max_tenants: usize,
    /// Host count at or below which MCP skips plan confirmation.
    #[serde(default = "default_autoconfirm_max_hosts")]
    pub autoconfirm_max_hosts: usize,
    /// Most authenticated event sockets this server accepts; zero disables them.
    #[serde(default = "default_max_event_connections")]
    pub max_event_connections: usize,
    /// Most active interactive watches; zero disables them, with a hard ceiling of 32.
    #[serde(default = "default_max_watch_operations")]
    pub max_watch_operations: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_hosts_per_op: default_max_hosts_per_op(),
            max_jobs_per_manifest: default_max_jobs_per_manifest(),
            max_running_per_manifest: default_max_running_per_manifest(),
            max_tenants: default_max_tenants(),
            autoconfirm_max_hosts: default_autoconfirm_max_hosts(),
            max_event_connections: default_max_event_connections(),
            max_watch_operations: default_max_watch_operations(),
        }
    }
}

fn default_max_hosts_per_op() -> usize {
    64
}
fn default_max_jobs_per_manifest() -> usize {
    256
}
fn default_max_running_per_manifest() -> usize {
    8
}
/// Long enough that a week-old log is still there when somebody asks why a
/// run failed, short enough that a secret's window at rest is a week and not
/// forever.
fn default_job_retention_days() -> u32 {
    7
}

fn default_max_tenants() -> usize {
    4
}
fn default_autoconfirm_max_hosts() -> usize {
    2
}
fn default_max_event_connections() -> usize {
    64
}
fn default_max_watch_operations() -> usize {
    16
}

/// One `[hosts.*]` block, as written.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostSpec {
    /// How *this client* reaches the host: a name, a tailscale name, an IP, or
    /// an `~/.ssh/config` Host alias. May itself be a rangeset.
    ///
    /// An IPv6 literal may be written bare or bracketed and may carry a
    /// `%zone` (`2001:db8::1`, `[2001:db8::1]`, `fe80::1%eth0`); it is taken
    /// as one address, never as a rangeset. A value that begins with
    /// `[` is read as an IPv6 literal; write a rangeset with a prefix
    /// (`n[1-3].lab`, not `[1-3].lab`).
    #[serde(default)]
    pub addr: Option<String>,
    /// Execute on this client account instead of opening SSH.
    ///
    /// A local host keeps its inventory name as the address-shaped projection
    /// used by older SSH records and by shared contracts. That value is a
    /// placeholder for local routing, never an SSH endpoint.
    #[serde(default)]
    pub local: bool,
    /// How other targets reach the host for gang rendezvous.
    ///
    /// The target address can differ from the client's address. IPv6 literals
    /// follow the same rule as `addr`: bare or bracketed, optional `%zone`,
    /// never a rangeset.
    #[serde(default)]
    pub peer_addr: Option<String>,
    /// Free-form labels, selectable as `%tag` and constrainable as `require`.
    ///
    /// A tag cannot be empty, begin or end with whitespace, contain `,` or `!`
    /// outside brackets, or leave a bracket open: the host-set grammar splits
    /// or trims there, so `tags = ["gpu,arm"]` could never be selected as one
    /// tag and `%gpu,arm` would quietly mean two.
    #[serde(default)]
    pub tags: Vec<String>,
    /// Number of GPUs, used to derive the default slot count.
    #[serde(default)]
    pub gpus: Option<u32>,
    /// Schedulable capacity. Defaults to the GPU count where GPUs exist, else 1.
    #[serde(default)]
    pub slots: Option<u32>,
    /// Refuse a slot when a foreign GPU process is present, rather than warning,
    /// and while the GPU probe cannot tell.
    #[serde(default)]
    pub strict_gpu: bool,
    /// Refuse a slot while a GitHub Actions job runs on the host, and while the
    /// runner probe cannot tell.
    #[serde(default)]
    pub strict_runner: bool,
    /// PATH for payloads, which run under `sh` and so source no rc file.
    #[serde(default)]
    pub path: Option<String>,
    /// The MAC address `wake` sends the magic packet to, when the host can be
    /// woken over the LAN.
    ///
    /// Six hex pairs, `02:aa:bb:12:34:56`. One NIC per host, so a pattern
    /// naming several hosts cannot carry one; give each host its own block.
    /// Enabling wake-on-LAN on the NIC (`ethtool -s <if> wol g`) needs `sudo`
    /// on the target and is the operator's, not spacedeck's.
    #[serde(default)]
    pub mac: Option<String>,
    /// Base directory for this host's job state, overriding `~/.local/state`.
    /// Use local scratch when home directories are shared over NFS. Machine-id
    /// scoping keeps roots distinct but does not isolate shared storage.
    #[serde(default)]
    pub state_root: Option<String>,
    /// The weekdays on which a broad request may place work here.
    ///
    /// `reserve = { tz = "Europe/Paris", days = ["sat", "sun"] }` keeps
    /// the host out of `@group`, `%tag`, range and `@all` selections on every
    /// other local weekday in `tz`, judged on this client's clock at each
    /// placement. A host-set term that is exactly this host's name still
    /// places work here on any day. Status, listings, logs and syncs ignore
    /// it, and work already launched keeps running past midnight.
    #[serde(default)]
    pub reserve: Option<Reservation>,
    /// The local hours in which spacedeck may start anything here.
    ///
    /// `window = { tz = "Europe/Paris", open = "22:00", close = "06:00" }`
    /// accepts optional `all_day = ["sat", "sun"]` to open those entire local
    /// weekdays in addition to the daily hours. It is a manifest `window`
    /// for every request: outside it, placement,
    /// `run` and workflow stages skip or refuse the host, judged on this
    /// client's clock in `tz` at each placement. Unlike `reserve`, naming
    /// the host exactly does not override it. Work already launched keeps
    /// running past the closing time. Observations, listings, logs, pulls and
    /// cancels ignore it; pushes, wake (including relays), shell and attach
    /// refuse a closed host.
    #[serde(default)]
    pub window: Option<Window>,
    /// The machine id this host must report before anything executes on it.
    ///
    /// Compared, ignoring case and surrounding whitespace, with the
    /// `/etc/machine-id` value of a fresh capability probe, the same value
    /// that keys the host's state root. A mismatch, or a probe that reports
    /// none, refuses with `identity_mismatch`, so an address that now reaches
    /// another machine runs nothing there. One machine has one identity: a
    /// pattern naming several hosts cannot carry it.
    #[serde(default)]
    pub machine_id: Option<String>,
    /// The kernel hostname (`uname -n`) this host must report before
    /// anything executes on it.
    ///
    /// Compared exactly, after trimming surrounding whitespace, with the
    /// fresh capability probe; refused like `machine_id`. Useful where
    /// evidence is keyed by hostname; `machine_id` is the stronger check.
    #[serde(default)]
    pub hostname: Option<String>,
}

/// A weekday reservation on an inventory host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reservation {
    /// IANA timezone whose local weekday decides, independent of target
    /// clocks.
    pub tz: String,
    /// The weekdays on which a broad request may place work on the host:
    /// `mon` to `sun`, at least one, none twice.
    pub days: Vec<Weekday>,
}

impl Reservation {
    /// `sat, sun (Europe/Paris)`: the days and zone, as messages name
    /// them.
    #[must_use]
    pub fn describe(&self) -> String {
        let days: Vec<&str> = self.days.iter().map(|day| day.as_str()).collect();
        format!("{} ({})", days.join(", "), self.tz)
    }

    /// Whether a broad request may place work at `now`: the local weekday in
    /// [`Reservation::tz`] is one of [`Reservation::days`].
    ///
    /// # Errors
    ///
    /// Returns jiff's error when the system has no such timezone.
    #[cfg(feature = "system")]
    pub fn is_open_at(&self, now: jiff::Timestamp) -> Result<bool, jiff::Error> {
        let local = now.to_zoned(TimeZone::get(&self.tz)?);
        let today = Weekday::from_civil(local.weekday());
        Ok(self.days.contains(&today))
    }

    fn validate(&self) -> Result<(), String> {
        if self.tz.trim().is_empty() {
            return Err("tz cannot be empty".to_owned());
        }
        #[cfg(feature = "system")]
        if let Err(error) = TimeZone::get(&self.tz) {
            return Err(format!("tz {:?}: {error}", self.tz));
        }
        if self.days.is_empty() {
            return Err("days names no weekday; name at least one".to_owned());
        }
        let mut seen = Vec::with_capacity(self.days.len());
        for day in &self.days {
            if seen.contains(day) {
                return Err(format!("days names {} twice", day.as_str()));
            }
            seen.push(*day);
        }
        Ok(())
    }
}

/// What a host must report about itself before anything executes on it.
/// At least one field is set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ExpectedIdentity {
    /// The expected `/etc/machine-id`, compared ignoring case.
    pub machine_id: Option<String>,
    /// The expected `uname -n`, compared exactly.
    pub hostname: Option<String>,
}

/// One expectation a probe contradicted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentityMismatch {
    /// `machine_id` or `hostname`.
    pub field: &'static str,
    /// What the inventory expects.
    pub expected: String,
    /// What the probe reported; empty when it reported nothing.
    pub probed: String,
}

impl Display for IdentityMismatch {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} expected {:?}, the host reports {:?}",
            self.field, self.expected, self.probed
        )
    }
}

impl ExpectedIdentity {
    /// The first expectation that a probe reporting `machine_id` and
    /// `hostname` contradicts, or `None` when it satisfies every one.
    ///
    /// Both sides are trimmed of ASCII whitespace; machine ids compare
    /// ignoring ASCII case. A probe that reports nothing for an expected
    /// field contradicts it: absence is not a match.
    #[must_use]
    pub fn mismatch(&self, machine_id: Option<&str>, hostname: &str) -> Option<IdentityMismatch> {
        let probed_id = machine_id.map_or("", |id| id.trim_ascii());
        if let Some(expected) = &self.machine_id
            && (probed_id.is_empty() || !expected.trim_ascii().eq_ignore_ascii_case(probed_id))
        {
            return Some(IdentityMismatch {
                field: "machine_id",
                expected: expected.trim_ascii().to_owned(),
                probed: probed_id.to_owned(),
            });
        }
        let probed_name = hostname.trim_ascii();
        if let Some(expected) = &self.hostname
            && (probed_name.is_empty() || expected.trim_ascii() != probed_name)
        {
            return Some(IdentityMismatch {
                field: "hostname",
                expected: expected.trim_ascii().to_owned(),
                probed: probed_name.to_owned(),
            });
        }
        None
    }
}

/// Non-probing identity of the account and kernel hosting a local backend.
///
/// Transport supplies this value from its native backend as JSON. Keeping the
/// model here makes approval and submission contracts available to WASM
/// consumers without exposing OS calls to the shared crate.
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalIdentity {
    /// Effective user ID of the process running the local backend.
    pub uid: u32,
    /// Kernel hostname of the local machine.
    pub hostname: String,
}

/// One concrete host, after pattern expansion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "independent inventory facts, not one state"
)]
pub struct Host {
    /// Inventory name — what a host-set expression matches.
    pub name: String,
    /// How this client connects.
    pub addr: String,
    /// Whether this host executes through the local account.
    pub local: bool,
    /// How other targets connect, when it differs.
    pub peer_addr: Option<String>,
    /// Labels.
    pub tags: Vec<String>,
    /// GPU count.
    pub gpus: u32,
    /// Schedulable slots.
    pub slots: u32,
    /// Whether `slots` was explicitly configured rather than derived from GPUs.
    pub slots_explicit: bool,
    /// Whether a foreign GPU process blocks placement.
    pub strict_gpu: bool,
    /// Whether a running GitHub Actions job blocks placement.
    pub strict_runner: bool,
    /// Payload PATH, when set.
    pub path: Option<String>,
    /// Base directory for job state, when the inventory overrides it.
    pub state_root: Option<String>,
    /// The MAC address `wake` sends to, when the host can be woken.
    pub mac: Option<String>,
    /// The weekdays broad requests may place work here, when reserved.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reserve: Option<Reservation>,
    /// The local hours in which new work may start here, when the inventory
    /// limits them.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub window: Option<Window>,
    /// What the host must report about itself before anything executes on
    /// it, when the inventory pins it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub identity: Option<ExpectedIdentity>,
}

impl Host {
    /// Whether this host is excluded from `@all` and from exec verbs.
    #[must_use]
    pub fn is_no_exec(&self) -> bool {
        self.tags.iter().any(|t| t == NO_EXEC_TAG)
    }
}

/// The `no-exec` hosts in a resolved set, in the order they appear.
///
/// Excluding the tagged hosts from `@all` is not enough on its own, and for a
/// long time it was all that happened: `run --on %hpc` and `run --on lab01`
/// both reached hosts the operator had marked as somewhere not to run things,
/// while `config check` printed "refused by run/submit" underneath. The tag is
/// most often on a shared login node, where fanning a command out is against
/// the site's policy rather than merely unwise.
///
/// Callers *refuse* rather than filter. Silently dropping a host somebody named
/// on the command line produces a run that looks complete and is not; the whole
/// value of the tag is that it says something out loud.
#[must_use]
pub fn no_exec_hosts(hosts: &[Host]) -> Vec<&str> {
    hosts
        .iter()
        .filter(|h| h.is_no_exec())
        .map(|h| h.name.as_str())
        .collect()
}

/// The refusal message for a set containing `no-exec` hosts, if it does.
///
/// One message, shared by every face, so the CLI and the MCP server cannot
/// drift into refusing on different grounds or with different wording.
#[must_use]
pub fn no_exec_refusal(hosts: &[Host]) -> Option<String> {
    let named = no_exec_hosts(hosts);
    if named.is_empty() {
        return None;
    }
    Some(format!(
        "{} is tagged {NO_EXEC_TAG}, so it is visible to sync and status but \
         will not run commands; drop it from the host set, or remove the tag \
         in the inventory if that is no longer true",
        named.join(", ")
    ))
}

/// The group name the host-set grammar reserves for every host (`@all`).
const RESERVED_GROUP_ALL: &str = "all";

/// An expanded, validated inventory.
#[derive(Debug, Clone, Default)]
pub struct Inventory {
    hosts: Vec<Host>,
    index: HashMap<String, usize>,
    groups: BTreeMap<String, Vec<String>>,
}

/// Errors produced while building an inventory.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InventoryError {
    /// A host pattern and its `addr` pattern expand to different counts.
    ///
    /// `[hosts."queue[1-10]"]` with `addr = "queue[1-3]…"` is a typo, and
    /// guessing which address belongs to which host would be worse than
    /// refusing.
    #[error(
        "host pattern {pattern:?} expands to {hosts} hosts but its {field} pattern \
         expands to {addrs}; the two must match one to one"
    )]
    PatternArityMismatch {
        /// The `[hosts.*]` key.
        pattern: String,
        /// Which field disagreed — `addr` or `peer_addr`.
        field: &'static str,
        /// How many hosts the key expands to.
        hosts: usize,
        /// How many addresses the field expands to.
        addrs: usize,
    },
    /// Two `[hosts.*]` blocks expand to the same host name.
    #[error("host {name:?} is defined more than once (from patterns {first:?} and {second:?})")]
    DuplicateHost {
        /// The colliding name.
        name: String,
        /// The pattern that defined it first.
        first: String,
        /// The pattern that redefined it.
        second: String,
    },
    /// A group names a host that no `[hosts.*]` block defines.
    ///
    /// The inventory is the allowlist, so this fails `config check` rather than
    /// silently refusing the host at run time.
    #[error("group {group:?} names host {host:?}, which is not defined in [hosts.*]")]
    GroupNamesUnknownHost {
        /// The group.
        group: String,
        /// The undefined host.
        host: String,
    },
    /// A `[groups]` entry uses a name the host-set grammar reserves.
    ///
    /// `@all` always means every inventory host eligible for it (every host
    /// not marked `no-exec`) and is resolved before
    /// configured groups are consulted, so a group spelled `all` could never
    /// narrow a set. Accepting it would let `all = ["queue1"]` read as a
    /// one-host group while `@all` still touches the whole fleet.
    #[error(
        "group {name:?} uses a reserved name; @{name} always means every inventory host eligible \
         for it, so rename the group"
    )]
    ReservedGroupName {
        /// The reserved name the group used.
        name: String,
    },
    /// A host pattern naming several hosts carries a `mac`, which is one
    /// NIC's address and cannot belong to all of them.
    #[error(
        "[hosts.{pattern:?}] names {count} hosts and one mac; a MAC address is one NIC's, so \
         give each host its own block"
    )]
    MacOnPattern {
        /// The pattern.
        pattern: String,
        /// How many hosts it names.
        count: usize,
    },
    /// A tag or group name the host-set grammar cannot select as one term.
    #[error(
        "{kind} {name:?} cannot be selected in a host set: a {kind} cannot be empty, begin or \
         end with whitespace, contain ',' or '!' outside brackets, or leave a bracket open"
    )]
    UnselectableName {
        /// `tag` or `group`.
        kind: &'static str,
        /// The name as configured.
        name: String,
    },
    /// A host name the host-set grammar cannot select as itself.
    #[error(
        "[hosts.{pattern:?}] names host {name:?}, which a host set cannot select: a host name \
         cannot be empty, begin or end with whitespace, begin with '@' or '%', or contain ',' \
         or '!'"
    )]
    UnselectableHost {
        /// The `[hosts.*]` key.
        pattern: String,
        /// The expanded host name.
        name: String,
    },
    /// A host name a job path cannot hold as one component.
    ///
    /// `{host}` renders into a job's `cwd`, and placement measures disk on
    /// the directory above it: a host named `..` would move every job past
    /// the directory measured.
    #[error(
        "[hosts.{pattern:?}] names host {name:?}, which a job path cannot hold as one \
         component: a host name cannot contain '/' or be '.' or '..'"
    )]
    PathUnsafeHost {
        /// The `[hosts.*]` key.
        pattern: String,
        /// The expanded host name.
        name: String,
    },
    /// An `addr` or `peer_addr` beginning with `-` could be read as an SSH
    /// option such as `-oProxyCommand=…`, which executes on the operator's
    /// machine. An inventory grant to reach a remote host does not grant local
    /// command execution.
    #[error(
        "[hosts.{pattern:?}] {field} {value:?} begins with '-', which an SSH client reads as an \
         option rather than as a host; an address that starts with a dash cannot be distinguished \
         from `-oProxyCommand=…` and is refused"
    )]
    OptionLikeAddress {
        /// The `[hosts.*]` key.
        pattern: String,
        /// Which field — `addr` or `peer_addr`.
        field: &'static str,
        /// The refused value.
        value: String,
    },
    /// A local host cannot also configure an explicit SSH address.
    #[error(
        "[hosts.{pattern:?}] local = true cannot be combined with an explicit addr; omit addr for local hosts"
    )]
    LocalWithAddress {
        /// The host pattern.
        pattern: String,
    },
    /// An `addr` or `peer_addr` written in brackets that is not an IPv6
    /// literal.
    ///
    /// Brackets around an address mean exactly one thing: an IPv6 literal,
    /// optionally with a `%zone`, as in `[2001:db8::1]` or `[fe80::1%eth0]`.
    /// A value that is bracketed but does not parse as one is neither an
    /// address nor a rangeset, and guessing which was meant would be worse
    /// than saying what the brackets mean.
    #[error(
        "[hosts.{pattern:?}] {field} {value:?} is bracketed but is not an IPv6 literal; brackets \
         around an address are only for IPv6 literals such as \"[2001:db8::1]\" or \
         \"[fe80::1%eth0]\", with no port, while a numeric rangeset is written inside a name such \
         as \"node[1-4]\""
    )]
    NotAnIpv6Literal {
        /// The `[hosts.*]` key.
        pattern: String,
        /// Which field — `addr` or `peer_addr`.
        field: &'static str,
        /// The refused value.
        value: String,
    },
    /// A `mac` that is not a MAC address.
    #[error("[hosts.{pattern:?}] mac: {reason}")]
    BadMac {
        /// The pattern.
        pattern: String,
        /// What was wrong with it.
        reason: String,
    },
    /// A `reserve` with no day, a day named twice, or a timezone that is
    /// empty or unknown to this system.
    #[error("[hosts.{pattern:?}] reserve: {reason}")]
    BadReserve {
        /// The pattern.
        pattern: String,
        /// What was wrong with it.
        reason: String,
    },
    /// A `window` without a timezone, with a time that is not strictly
    /// HH:MM, with equal open and close times, or with a timezone unknown to
    /// this system.
    #[error("[hosts.{pattern:?}] {reason}")]
    BadWindow {
        /// The pattern.
        pattern: String,
        /// What was wrong with it.
        reason: String,
    },
    /// A host pattern naming several hosts carries a `machine_id` or
    /// `hostname`, which belongs to one machine.
    #[error(
        "[hosts.{pattern:?}] names {count} hosts and one {field}; one machine has one identity, \
         so give each host its own block"
    )]
    IdentityOnPattern {
        /// The pattern.
        pattern: String,
        /// `machine_id` or `hostname`.
        field: &'static str,
        /// How many hosts it names.
        count: usize,
    },
    /// An empty `machine_id` or `hostname` expectation.
    #[error("[hosts.{pattern:?}] {field} cannot be empty")]
    EmptyIdentity {
        /// The pattern.
        pattern: String,
        /// `machine_id` or `hostname`.
        field: &'static str,
    },
    /// A `[ssh] proxy_commands` entry that is not an absolute path.
    ///
    /// The entry is compared with a `ProxyCommand`'s program as written, and
    /// a relative name would be found through `PATH`, which is whatever the
    /// calling environment says it is.
    #[error(
        "[ssh] proxy_commands entry {value:?} is not an absolute path; name the program by its \
         full path, such as \"/usr/local/bin/tsh\""
    )]
    ProxyCommandNotAbsolute {
        /// The refused entry.
        value: String,
    },
    /// The configured token authority is malformed, absent, or non-executable.
    #[error("invalid token authority: {message}")]
    InvalidTokenAuthority {
        /// The configuration rule that failed.
        message: String,
    },
    /// A pattern in the inventory could not be expanded.
    #[error("in host pattern: {0}")]
    Pattern(#[from] HostSetError),
    /// The configuration file could not be parsed.
    #[error("could not parse configuration: {message}")]
    Parse {
        /// The parser's message.
        message: String,
    },
}

/// Refuses a `[hosts.*]` block's weekday reservation or window
/// that placement could not honour.
fn validate_schedule(pattern: &str, spec: &HostSpec) -> Result<(), InventoryError> {
    if let Some(reserve) = &spec.reserve {
        reserve
            .validate()
            .map_err(|reason| InventoryError::BadReserve {
                pattern: pattern.to_owned(),
                reason,
            })?;
    }
    if let Some(window) = &spec.window {
        window
            .validate()
            .map_err(|reason| InventoryError::BadWindow {
                pattern: pattern.to_owned(),
                reason,
            })?;
    }
    Ok(())
}

/// The identity a `[hosts.*]` block pins, after refusing an empty value and
/// a pattern that names several hosts.
fn expected_identity(
    pattern: &str,
    spec: &HostSpec,
    count: usize,
) -> Result<Option<ExpectedIdentity>, InventoryError> {
    for (field, value) in [
        ("machine_id", spec.machine_id.as_deref()),
        ("hostname", spec.hostname.as_deref()),
    ] {
        let Some(value) = value else { continue };
        if value.trim_ascii().is_empty() {
            return Err(InventoryError::EmptyIdentity {
                pattern: pattern.to_owned(),
                field,
            });
        }
        if count > 1 {
            return Err(InventoryError::IdentityOnPattern {
                pattern: pattern.to_owned(),
                field,
                count,
            });
        }
    }
    if spec.machine_id.is_none() && spec.hostname.is_none() {
        return Ok(None);
    }
    Ok(Some(ExpectedIdentity {
        machine_id: spec.machine_id.clone(),
        hostname: spec.hostname.clone(),
    }))
}

impl Inventory {
    /// Expands and validates a [`Config`] into an inventory.
    ///
    /// # Errors
    ///
    /// See [`InventoryError`]. Every variant is a configuration mistake that is
    /// better caught by `config check` than at fan-out time.
    pub fn from_config(config: &Config) -> Result<Self, InventoryError> {
        let mut hosts: Vec<Host> = Vec::new();
        let mut index: HashMap<String, usize> = HashMap::new();
        let mut origin: HashMap<String, String> = HashMap::new();

        validate_tags(config)?;
        validate_proxy_commands(&config.ssh)?;
        for (pattern, spec) in &config.hosts {
            for host in pattern_hosts(config, pattern, spec)? {
                if let Some(first) = origin.get(&host.name) {
                    return Err(InventoryError::DuplicateHost {
                        name: host.name,
                        first: first.clone(),
                        second: pattern.clone(),
                    });
                }
                origin.insert(host.name.clone(), pattern.clone());
                index.insert(host.name.clone(), hosts.len());
                hosts.push(host);
            }
        }

        let groups = config.groups.clone();
        let inventory = Self {
            hosts,
            index,
            groups,
        };
        inventory.validate_groups()?;
        if let Some(authority) = &config.token_authority {
            validate_token_authority(authority, &inventory.hosts)?;
        }
        Ok(inventory)
    }

    /// Parses a `config.toml` and expands it in one step.
    ///
    /// # Errors
    ///
    /// Returns [`InventoryError::Parse`] for malformed TOML, plus anything
    /// [`Inventory::from_config`] can return.
    pub fn from_toml(text: &str) -> Result<(Config, Self), InventoryError> {
        let config: Config = toml::from_str(text).map_err(|e| InventoryError::Parse {
            message: explain_unknown_key(e.to_string()),
        })?;
        let inventory = Self::from_config(&config)?;
        Ok((config, inventory))
    }

    fn validate_groups(&self) -> Result<(), InventoryError> {
        for (group, members) in &self.groups {
            // `@all` is resolved before configured groups (see
            // `hostset::resolve_term`), so the name can never select a group.
            if group == RESERVED_GROUP_ALL {
                return Err(InventoryError::ReservedGroupName {
                    name: group.clone(),
                });
            }
            if !selectable_name(group) {
                return Err(InventoryError::UnselectableName {
                    kind: "group",
                    name: group.clone(),
                });
            }
            for member in members {
                for host in hostset::expand_rangeset(member)? {
                    if !self.index.contains_key(&host) {
                        return Err(InventoryError::GroupNamesUnknownHost {
                            group: group.clone(),
                            host,
                        });
                    }
                }
            }
        }
        Ok(())
    }

    /// Every host, in inventory order.
    #[must_use]
    pub fn hosts(&self) -> &[Host] {
        &self.hosts
    }

    /// Looks a host up by inventory name.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Host> {
        self.index.get(name).and_then(|i| self.hosts.get(*i))
    }

    /// The defined group names.
    pub fn group_names(&self) -> impl Iterator<Item = &str> {
        self.groups.keys().map(String::as_str)
    }
}

/// Refuses a `[ssh] proxy_commands` entry that does not name one program by
/// its absolute path.
fn validate_proxy_commands(ssh: &Ssh) -> Result<(), InventoryError> {
    match ssh
        .proxy_commands
        .iter()
        .find(|value| !value.starts_with('/'))
    {
        Some(value) => Err(InventoryError::ProxyCommandNotAbsolute {
            value: value.clone(),
        }),
        None => Ok(()),
    }
}

/// Whether `@name` or `%name` reaches `name` as one host-set term.
///
/// The host-set parser trims each term and splits on `,` and `!` outside
/// brackets.
fn selectable_name(name: &str) -> bool {
    !name.is_empty() && name.trim() == name && hostset::is_one_term(name)
}

/// At load, so that `config check` says it and every face inherits the
/// refusal — the addresses reach `ssh` and `rsync` argv, where a leading dash
/// is an option and not a host.
/// Checks the configured token authority and that its host may run work.
fn validate_token_authority(
    authority: &TokenAuthority,
    hosts: &[Host],
) -> Result<(), InventoryError> {
    authority
        .validate()
        .map_err(|error| InventoryError::InvalidTokenAuthority {
            message: error.to_string(),
        })?;
    let host = authority
        .host(hosts)
        .map_err(|error| InventoryError::InvalidTokenAuthority {
            message: error.to_string(),
        })?;
    if host.tags.iter().any(|tag| tag == NO_EXEC_TAG) {
        return Err(InventoryError::InvalidTokenAuthority {
            message: format!("host {:?} is tagged no-exec", host.name),
        });
    }
    Ok(())
}

/// Validates one host pattern and expands it into its hosts.
fn pattern_hosts(
    config: &Config,
    pattern: &str,
    spec: &HostSpec,
) -> Result<Vec<Host>, InventoryError> {
    let names = hostset::expand_rangeset(pattern)?;
    validate_host_names(pattern, &names)?;
    validate_host_spec(pattern, spec, names.len())?;
    let identity = expected_identity(pattern, spec, names.len())?;
    let (addrs, peers) = expand_addresses(pattern, spec, &names)?;
    Ok(names
        .into_iter()
        .zip(addrs)
        .zip(peers)
        .map(|((name, addr), peer)| expanded_host(config, spec, name, addr, peer, identity.clone()))
        .collect())
}

/// Checks one host pattern's address, wake and schedule settings.
fn validate_host_spec(pattern: &str, spec: &HostSpec, count: usize) -> Result<(), InventoryError> {
    if spec.local && spec.addr.is_some() {
        return Err(InventoryError::LocalWithAddress {
            pattern: pattern.to_owned(),
        });
    }
    if spec.mac.is_some() && count > 1 {
        return Err(InventoryError::MacOnPattern {
            pattern: pattern.to_owned(),
            count,
        });
    }
    if let Some(mac) = &spec.mac {
        wake::parse_mac(mac).map_err(|reason| InventoryError::BadMac {
            pattern: pattern.to_owned(),
            reason,
        })?;
    }
    validate_schedule(pattern, spec)
}

/// Expands a pattern's `addr` and `peer_addr` to one value per host name.
fn expand_addresses(
    pattern: &str,
    spec: &HostSpec,
    names: &[String],
) -> Result<(Vec<String>, Vec<Option<String>>), InventoryError> {
    let addrs = expand_field(pattern, "addr", spec.addr.as_deref(), names)?;
    let peers = match spec.peer_addr.as_deref() {
        Some(p) => expand_field(pattern, "peer_addr", Some(p), names)?
            .into_iter()
            .map(Some)
            .collect(),
        None => vec![None; names.len()],
    };
    refuse_option_like_addresses(pattern, &addrs, &peers)?;
    Ok((addrs, peers))
}

/// Builds one inventory host from its pattern's settings.
fn expanded_host(
    config: &Config,
    spec: &HostSpec,
    name: String,
    addr: String,
    peer: Option<String>,
    identity: Option<ExpectedIdentity>,
) -> Host {
    let gpus = spec.gpus.unwrap_or(0);
    // One key everywhere: GPUs feed slots, they are not a
    // parallel concept. A GPU-less host is a first-class host with
    // plain concurrency slots.
    let slots = spec.slots.unwrap_or(if gpus > 0 { gpus } else { 1 });
    Host {
        name,
        addr,
        local: spec.local,
        peer_addr: peer,
        tags: spec.tags.clone(),
        gpus,
        slots,
        slots_explicit: spec.slots.is_some(),
        strict_gpu: spec.strict_gpu,
        strict_runner: spec.strict_runner,
        path: spec.path.clone(),
        state_root: spec
            .state_root
            .clone()
            .or_else(|| config.defaults.state_root.clone()),
        mac: spec.mac.clone(),
        reserve: spec.reserve.clone(),
        window: spec.window.clone(),
        identity,
    }
}

fn refuse_option_like_addresses(
    pattern: &str,
    addrs: &[String],
    peers: &[Option<String>],
) -> Result<(), InventoryError> {
    for (field, value) in addrs
        .iter()
        .map(|a| ("addr", a))
        .chain(peers.iter().flatten().map(|p| ("peer_addr", p)))
    {
        if value.starts_with('-') {
            return Err(InventoryError::OptionLikeAddress {
                pattern: pattern.to_owned(),
                field,
                value: value.clone(),
            });
        }
    }
    Ok(())
}

/// Whether a job path can hold a host name as one component: `{host}`
/// renders into a job's `cwd`, so a name with a `/`, `.` or `..` would move
/// the job away from the directory placement measures.
pub(crate) fn path_safe_host_name(name: &str) -> bool {
    !name.contains('/') && name != "." && name != ".."
}

#[cfg(feature = "system")]
pub(crate) fn proposed_host_refusal(name: &str) -> Option<&'static str> {
    if !selectable_name(name) || name.starts_with(['@', '%']) {
        return Some("cannot be addressed as a single host-set term");
    }
    if !path_safe_host_name(name) {
        return Some("is not safe as a single path component");
    }
    if name.starts_with('-') {
        return Some("starts with '-', which ssh and rsync treat as an option");
    }
    None
}

/// A bare term is a host pattern unless it starts with `@` or `%`, so a host
/// named `foo!bar` would select `foo` minus `bar`.
fn validate_host_names(pattern: &str, names: &[String]) -> Result<(), InventoryError> {
    match names
        .iter()
        .find(|name| !selectable_name(name) || name.starts_with(['@', '%']))
    {
        Some(name) => Err(InventoryError::UnselectableHost {
            pattern: pattern.to_owned(),
            name: name.clone(),
        }),
        None => match names.iter().find(|name| !path_safe_host_name(name)) {
            Some(name) => Err(InventoryError::PathUnsafeHost {
                pattern: pattern.to_owned(),
                name: name.clone(),
            }),
            None => Ok(()),
        },
    }
}

fn validate_tags(config: &Config) -> Result<(), InventoryError> {
    match config
        .hosts
        .values()
        .flat_map(|spec| &spec.tags)
        .find(|tag| !selectable_name(tag))
    {
        Some(tag) => Err(InventoryError::UnselectableName {
            kind: "tag",
            name: tag.clone(),
        }),
        None => Ok(()),
    }
}

impl HostCatalog for Inventory {
    fn all_hosts(&self) -> Vec<String> {
        self.hosts
            .iter()
            .filter(|h| !h.is_no_exec())
            .map(|h| h.name.clone())
            .collect()
    }

    fn group(&self, name: &str) -> Option<Vec<String>> {
        self.groups.get(name).cloned()
    }

    fn group_names(&self) -> Vec<String> {
        self.groups.keys().cloned().collect()
    }

    fn hosts_with_tag(&self, tag: &str) -> Vec<String> {
        self.hosts
            .iter()
            .filter(|h| h.tags.iter().any(|t| t == tag))
            .map(|h| h.name.clone())
            .collect()
    }

    fn is_known(&self, host: &str) -> bool {
        self.index.contains_key(host)
    }

    fn host_names(&self) -> Vec<String> {
        self.hosts.iter().map(|h| h.name.clone()).collect()
    }
}

/// Expands an address-shaped field so it lines up with the host names.
///
/// When the field is absent, each host addresses itself by name — which is what
/// makes `[hosts.edge]` with no `addr` mean "connect to the `ssh_config` alias
/// `edge`".
fn expand_field(
    pattern: &str,
    field: &'static str,
    value: Option<&str>,
    names: &[String],
) -> Result<Vec<String>, InventoryError> {
    let Some(value) = value else {
        return Ok(names.to_vec());
    };
    // An IPv6 literal is an address, not a bracket group. Decided
    // before the rangeset expander sees the value, because `[2001:db8::1]`
    // *is* a bracket group to that parser and fails as an invalid range — a
    // sentence about ranges for a value that was never one.
    let expanded = match AddressShape::of(value) {
        AddressShape::Ipv6Literal => vec![value.to_owned()],
        AddressShape::BracketedNotIpv6 => {
            return Err(InventoryError::NotAnIpv6Literal {
                pattern: pattern.to_owned(),
                field,
                value: value.to_owned(),
            });
        }
        AddressShape::NameOrRangeset => hostset::expand_rangeset(value)?,
    };
    if expanded.len() == names.len() {
        return Ok(expanded);
    }
    // A single literal shared by one host is the ordinary case; a single
    // literal shared by many hosts is a mistake worth naming, because it would
    // silently point five machines at one address.
    if expanded.len() == 1 && names.len() == 1 {
        return Ok(expanded);
    }
    Err(InventoryError::PatternArityMismatch {
        pattern: pattern.to_owned(),
        field,
        hosts: names.len(),
        addrs: expanded.len(),
    })
}

/// What an `addr`/`peer_addr` value is before anything expands it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AddressShape {
    /// `2001:db8::1`, `[2001:db8::1]`, `fe80::1%eth0` or `[fe80::1%eth0]`.
    Ipv6Literal,
    /// Starts with `[` but is not an IPv6 literal: `[10.254.0.2]`,
    /// `[2001:db8::1]:22`, `[fe80::1%]`.
    BracketedNotIpv6,
    /// Everything else: a name, an IPv4 address, or a rangeset.
    NameOrRangeset,
}

impl AddressShape {
    fn of(value: &str) -> Self {
        let bracketed = value.starts_with('[');
        let inner = if bracketed {
            match value.strip_prefix('[').and_then(|v| v.strip_suffix(']')) {
                Some(inner) => inner,
                None => return Self::BracketedNotIpv6,
            }
        } else {
            value
        };
        if is_ipv6_literal(inner) {
            Self::Ipv6Literal
        } else if bracketed {
            Self::BracketedNotIpv6
        } else {
            Self::NameOrRangeset
        }
    }
}

/// Whether `value` is an unbracketed IPv6 address with an optional `%zone`.
///
/// The zone rule matches the gang's peer-address validation: an interface
/// name or index, made of the characters interface names are made of. No
/// resolver is consulted; this is a syntactic question.
fn is_ipv6_literal(value: &str) -> bool {
    let (address, zone) = match value.split_once('%') {
        Some((address, zone)) => (address, Some(zone)),
        None => (value, None),
    };
    if address.parse::<Ipv6Addr>().is_err() {
        return false;
    }
    zone.is_none_or(|zone| {
        !zone.is_empty()
            && zone
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-'))
    })
}

/// Serde helper for durations written as `"15s"`, `"250ms"`, `"2m"` or `"0"`.
mod duration_str {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer, de};

    pub(super) fn serialize<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
        if d.is_zero() {
            return s.serialize_str("0");
        }
        let ms = d.as_millis();
        if ms.is_multiple_of(1000) {
            s.serialize_str(&format!("{}s", ms / 1000))
        } else {
            s.serialize_str(&format!("{ms}ms"))
        }
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        let raw = String::deserialize(d)?;
        parse(&raw).ok_or_else(|| {
            de::Error::custom(format!(
                "expected a duration such as \"15s\", \"250ms\", \"2m\" or \"0\", got {raw:?}"
            ))
        })
    }

    pub(super) fn parse(raw: &str) -> Option<Duration> {
        super::parse_duration(raw)
    }
}

/// Reads a duration written as `15s`, `250ms`, `2m`, `1h` or `0`.
///
/// The one parser: the configuration's own durations, the command line's
/// `--wait` and `--window`, and the MCP face's arguments all mean the same
/// thing by `2h`, and three copies of a small parser is how they stop meaning
/// it.
#[must_use]
pub fn parse_duration(raw: &str) -> Option<time::Duration> {
    use std::time::Duration;

    let raw = raw.trim();
    if raw == "0" {
        return Some(Duration::ZERO);
    }
    let (digits, unit) = raw.split_at(raw.find(|c: char| !c.is_ascii_digit())?);
    let value: u64 = digits.parse().ok()?;
    duration_in_unit(value, unit)
}

/// `value` of `unit` (`ms`, `s`, `m` or `h`), or `None` for another unit or
/// an overflow.
fn duration_in_unit(value: u64, unit: &str) -> Option<time::Duration> {
    use std::time::Duration;

    match unit {
        "ms" => Some(Duration::from_millis(value)),
        "s" => Some(Duration::from_secs(value)),
        "m" => Some(Duration::from_secs(value.checked_mul(60)?)),
        "h" => Some(Duration::from_secs(value.checked_mul(3600)?)),
        _ => None,
    }
}

/// Says what an "unknown field" actually means, because there are two things
/// it can mean and the parser's sentence covers one.
///
/// Every table in the configuration is `deny_unknown_fields`, so a typo is a
/// parse error rather than a silently ignored key — the design. The same rule
/// makes a key from a *newer* spacedeck a parse error in an older binary, and
/// the person reading the message has usually just edited the file to match a
/// document that describes a release they are not running. The parser cannot
/// tell the two apart; the message can at least say which release is reading,
/// so the right fix — the binary, not the file — is the one they reach for.
fn explain_unknown_key(message: String) -> String {
    if !message.contains("unknown field") {
        return message;
    }
    format!(
        "{message}\n\nThis is spacedeck {}, and it checks every key: a key it does not know is either a \
         typo or one that a newer release reads. If the key is documented, update spacedeck \
         rather than the file.",
        env!("CARGO_PKG_VERSION")
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
#[path = "inventory/tests.rs"]
mod tests;
