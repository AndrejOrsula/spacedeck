//! The inventory: what the fleet is, and what each host may be asked to do.
//!
//! The inventory is also the allowlist (03, security model), so a host that is
//! not described here cannot be operated on without an explicit override. That
//! is why `config init` imports `~/.ssh/config` as *proposals* rather than
//! grants: an uncurated import would put `github.com` inside `@all`.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::hostset::{HostCatalog, HostSetError, expand_rangeset};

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
    pub sync: BTreeMap<String, crate::sync::SyncProfile>,
    /// Local commands run by whichever client observed an event.
    #[serde(default)]
    pub hooks: Hooks,
    /// Cockpit preferences.
    #[serde(default)]
    pub tui: Tui,
    /// The read-path counter, off unless enabled.
    #[serde(default)]
    pub usage: crate::usage::Usage,
    /// Stable target authority for idempotency tokens, shared by every client.
    ///
    /// No implicit authority is selected from placement candidates. Omitting
    /// this block disables new token claims without affecting untokened work.
    #[serde(default)]
    pub token_authority: Option<crate::token::TokenAuthority>,
}

/// Substitutes a hook's template variables and runs it, locally, best effort.
///
/// Returns the message to report when it could not run, and `None` when it
/// either ran or was not configured. Never an error the caller must handle: the
/// jobs have run, and a missing `notify-send` is not a reason to report
/// otherwise.
///
/// The child is spawned and not waited *for*. A hook that blocks — a `zellij
/// pipe` into a plugin that is not listening, a `ntfy` against a host that is
/// down — must not hold up the next job's completion, and the drain's own
/// output is the record of what happened. It is still reaped, on a thread of
/// its own: a child nobody waits on is a zombie until this process exits, and
/// a fifty-job sweep would leave fifty of them.
#[cfg(feature = "system")]
#[must_use]
pub fn fire_hook(argv: &[String], vars: &[(&str, &str)]) -> Option<String> {
    if argv.is_empty() {
        return None;
    }
    let rendered: Vec<String> = argv.iter().map(|a| expand_hook(a, vars)).collect();
    match std::process::Command::new(&rendered[0])
        .args(&rendered[1..])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
    {
        Ok(mut child) => {
            std::thread::spawn(move || {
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
    /// An argv array, never a shell string. `{job_id}`, `{host}`,
    /// `{tag}`, `{manifest}` and `{status}` are substituted inside each
    /// element:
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
    /// Its own bound because a loaded machine accepts instantly and then takes
    /// its time over key exchange. Sharing `connect_timeout` made a busy host
    /// report as unreachable, and the memo then held that verdict for three
    /// times the timeout.
    #[serde(default = "default_handshake_timeout", with = "duration_str")]
    pub handshake_timeout: Duration,
    /// How long a remote command may run; zero means unlimited.
    #[serde(default = "default_command_timeout", with = "duration_str")]
    pub command_timeout: Duration,
    /// Telemetry cache lifetime.
    #[serde(default = "default_sampler_ttl", with = "duration_str")]
    pub sampler_ttl: Duration,
    /// How long one host's telemetry probe may take before that host is
    /// reported unreachable with the reason; zero means unlimited.
    ///
    /// Every face that samples the fleet — `status`, `gpus`, the served fleet
    /// and event stream, `fleet_status`, placement preferences — waits on its
    /// slowest host, and a GPU whose driver has faulted hangs `nvidia-smi` with
    /// no end: without a bound the sweep, and every caller queued behind the
    /// same host, hung with it. This client-side deadline is what
    /// keeps those faces responsive. On the target the GPU tool is also sent
    /// TERM at the same bound, and KILL after a grace where `timeout -k` is
    /// understood, when the target's `timeout` runs the plain `timeout N`
    /// spelling, so a slow tool does not collect one process per sweep. A
    /// driver fault that leaves the tool in uninterruptible kernel sleep
    /// survives both signals, so that bound cannot promise that no stuck
    /// process accumulates.
    ///
    /// The bound covers the whole exec, and on a host with no pooled session
    /// that includes the connection. `config check` measures the deadline
    /// against one formula: `connect_timeout` plus `handshake_timeout` — the
    /// dial and the key exchange, 25 s by default — doubled when a host's SSH
    /// configuration names a `ProxyJump`, because a cold path through a
    /// bastion dials and exchanges keys twice (50 s by default). It warns when
    /// the deadline is below that, so the 60 s default never warns, and it
    /// leaves the probe itself, well under a second on a healthy machine, the
    /// rest. Authentication is not in the formula: it is normally quick and
    /// has its own `handshake_timeout` bound, so a host that is slow to
    /// authenticate on top of a slow dial and key exchange can still exceed
    /// the deadline without a warning. Such a host reads as unreachable until
    /// its session is pooled, after which a sweep pays none of the
    /// connection; raise this with those bounds, or set zero for no bound. The
    /// verdict is cached for `sampler_ttl` like any other unreachable sample,
    /// so repeated refreshes do not each pay the whole wait again. The same
    /// bound applies to each host's session listing and pane read
    /// (`sessions`, `peek`, `watch-session`, `attach`), so a host whose
    /// multiplexer never answers reads as unreachable rather than holding
    /// the face.
    #[serde(default = "default_telemetry_timeout", with = "duration_str")]
    pub telemetry_timeout: Duration,
    /// Samples kept per host in the telemetry ring under the state directory.
    ///
    /// Every fresh probe — a `status` or `gpus` call, the cockpit's refresh,
    /// a placement preference's sample — appends one point per host, and the
    /// ring keeps the last this many. There is no daemon, so the window is
    /// as dense as those calls make it; `gpus --idle` says how many samples
    /// it judged from. The default of 288 spans a day only at one probe per
    /// host every five minutes; frequent probing, such as an open cockpit,
    /// spans far less. Zero keeps nothing.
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
    /// The architecture promises that "job dirs older than a retention window are
    /// garbage-collected on next contact", and for a long time there was no
    /// window and no collection: every target accumulated every job it had ever
    /// run, logs and all — and each directory holds the mode-0600 `env` file,
    /// so a forwarded secret sat at rest indefinitely on every machine.
    ///
    /// Collection happens on `submit` and on `jobs`. Submit alone was not
    /// enough: a fleet nobody submits to any more is precisely the one where
    /// directories sit untouched, which is the case the window exists for. Not
    /// on the drain's own poll loop, which runs every few seconds and would pay
    /// for a sweep each time.
    ///
    /// Whole days because the check is `find -mtime`, which is POSIX where
    /// `-mmin` is not.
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
    crate::telemetry::DEFAULT_PROBE_DEADLINE
}

fn default_ring_samples() -> u32 {
    288
}

/// Blast-radius caps. A face may lower these, never raise them.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    /// Most hosts one operation may touch.
    ///
    /// Must exceed the fleet size, or `@all` fails by default.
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
    /// Host count at or below which the MCP face skips plan-then-confirm.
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
    ///
    /// The machine ID keeps each host's state separate, even when home
    /// directories are shared. The machine ID is appended to this path.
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
        let local = now.to_zoned(jiff::tz::TimeZone::get(&self.tz)?);
        let today = Weekday::from_civil(local.weekday());
        Ok(self.days.contains(&today))
    }

    fn validate(&self) -> Result<(), String> {
        if self.tz.trim().is_empty() {
            return Err("tz cannot be empty".to_owned());
        }
        #[cfg(feature = "system")]
        if let Err(error) = jiff::tz::TimeZone::get(&self.tz) {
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

/// A day of the week, as a [`Reservation`] names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Weekday {
    /// Monday.
    Mon,
    /// Tuesday.
    Tue,
    /// Wednesday.
    Wed,
    /// Thursday.
    Thu,
    /// Friday.
    Fri,
    /// Saturday.
    Sat,
    /// Sunday.
    Sun,
}

impl Weekday {
    /// The inventory spelling: `mon` to `sun`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Mon => "mon",
            Self::Tue => "tue",
            Self::Wed => "wed",
            Self::Thu => "thu",
            Self::Fri => "fri",
            Self::Sat => "sat",
            Self::Sun => "sun",
        }
    }

    #[cfg(feature = "system")]
    const fn from_civil(day: jiff::civil::Weekday) -> Self {
        match day {
            jiff::civil::Weekday::Monday => Self::Mon,
            jiff::civil::Weekday::Tuesday => Self::Tue,
            jiff::civil::Weekday::Wednesday => Self::Wed,
            jiff::civil::Weekday::Thursday => Self::Thu,
            jiff::civil::Weekday::Friday => Self::Fri,
            jiff::civil::Weekday::Saturday => Self::Sat,
            jiff::civil::Weekday::Sunday => Self::Sun,
        }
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

impl std::fmt::Display for IdentityMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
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
    /// Payload PATH, when set.
    pub path: Option<String>,
    /// Base directory for job state, when the inventory overrides it.
    pub state_root: Option<String>,
    /// The MAC address `wake` sends to, when the host can be woken.
    pub mac: Option<String>,
    /// The weekdays broad requests may place work here, when reserved.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reserve: Option<Reservation>,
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
    /// An `addr` or `peer_addr` that an SSH client would read as an option.
    ///
    /// `addr = "-oProxyCommand=…"` is a host that runs a command on the
    /// *operator's* machine the first time anything reaches for it. The
    /// inventory is the allowlist and adding a host to it is already a grant of
    /// access, but a grant of access to a remote machine is not a grant to
    /// execute locally, and the two must not be spelled the same way.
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
        for (pattern, spec) in &config.hosts {
            let names = expand_rangeset(pattern)?;
            validate_host_names(pattern, &names)?;
            if spec.local && spec.addr.is_some() {
                return Err(InventoryError::LocalWithAddress {
                    pattern: pattern.clone(),
                });
            }
            if spec.mac.is_some() && names.len() > 1 {
                return Err(InventoryError::MacOnPattern {
                    pattern: pattern.clone(),
                    count: names.len(),
                });
            }
            if let Some(mac) = &spec.mac {
                crate::wake::parse_mac(mac).map_err(|reason| InventoryError::BadMac {
                    pattern: pattern.clone(),
                    reason,
                })?;
            }
            if let Some(reserve) = &spec.reserve {
                reserve
                    .validate()
                    .map_err(|reason| InventoryError::BadReserve {
                        pattern: pattern.clone(),
                        reason,
                    })?;
            }
            let identity = expected_identity(pattern, spec, names.len())?;
            let addrs = expand_field(pattern, "addr", spec.addr.as_deref(), &names)?;
            let peers = match spec.peer_addr.as_deref() {
                Some(p) => expand_field(pattern, "peer_addr", Some(p), &names)?
                    .into_iter()
                    .map(Some)
                    .collect(),
                None => vec![None; names.len()],
            };
            refuse_option_like_addresses(pattern, &addrs, &peers)?;

            for ((name, addr), peer) in names.into_iter().zip(addrs).zip(peers) {
                if let Some(first) = origin.get(&name) {
                    return Err(InventoryError::DuplicateHost {
                        name,
                        first: first.clone(),
                        second: pattern.clone(),
                    });
                }
                origin.insert(name.clone(), pattern.clone());
                let gpus = spec.gpus.unwrap_or(0);
                // One key everywhere: GPUs feed slots, they are not a
                // parallel concept. A GPU-less host is a first-class host with
                // plain concurrency slots.
                let slots = spec.slots.unwrap_or(if gpus > 0 { gpus } else { 1 });
                index.insert(name.clone(), hosts.len());
                hosts.push(Host {
                    name,
                    addr,
                    local: spec.local,
                    peer_addr: peer,
                    tags: spec.tags.clone(),
                    gpus,
                    slots,
                    slots_explicit: spec.slots.is_some(),
                    strict_gpu: spec.strict_gpu,
                    path: spec.path.clone(),
                    state_root: spec
                        .state_root
                        .clone()
                        .or_else(|| config.defaults.state_root.clone()),
                    mac: spec.mac.clone(),
                    reserve: spec.reserve.clone(),
                    identity: identity.clone(),
                });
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
            authority
                .validate()
                .map_err(|error| InventoryError::InvalidTokenAuthority {
                    message: error.to_string(),
                })?;
            let host = authority.host(&inventory.hosts).map_err(|error| {
                InventoryError::InvalidTokenAuthority {
                    message: error.to_string(),
                }
            })?;
            if host.tags.iter().any(|tag| tag == NO_EXEC_TAG) {
                return Err(InventoryError::InvalidTokenAuthority {
                    message: format!("host {:?} is tagged no-exec", host.name),
                });
            }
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
                for host in expand_rangeset(member)? {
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

/// Whether `@name` or `%name` reaches `name` as one host-set term.
///
/// The host-set parser trims each term and splits on `,` and `!` outside
/// brackets.
fn selectable_name(name: &str) -> bool {
    !name.is_empty() && name.trim() == name && crate::hostset::is_one_term(name)
}

/// At load, so that `config check` says it and every face inherits the
/// refusal — the addresses reach `ssh` and `rsync` argv, where a leading dash
/// is an option and not a host.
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
        AddressShape::NameOrRangeset => expand_rangeset(value)?,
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
    if address.parse::<std::net::Ipv6Addr>().is_err() {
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

    use serde::{Deserialize, Deserializer, Serializer};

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
            serde::de::Error::custom(format!(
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
pub fn parse_duration(raw: &str) -> Option<std::time::Duration> {
    use std::time::Duration;

    let raw = raw.trim();
    if raw == "0" {
        return Some(Duration::ZERO);
    }
    let (digits, unit) = raw.split_at(raw.find(|c: char| !c.is_ascii_digit())?);
    let value: u64 = digits.parse().ok()?;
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
mod tests {
    #[test]
    #[cfg(feature = "system")]
    fn the_documented_ntfy_line_delivers_one_post_per_terminal_transition() {
        // The recipe in `docs/reference/configuration.md`, run against a
        // listener on this machine standing in for ntfy. Skipped, not failed,
        // where there is no `curl` to run it with.
        if std::process::Command::new("curl")
            .arg("--version")
            .output()
            .is_err()
        {
            return;
        }
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/fleet", listener.local_addr().unwrap());
        let argv: Vec<String> = [
            "curl",
            "-fsS",
            "-H",
            "Title: {job_id} on {host}",
            "-d",
            "{status}",
            &url,
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        let reader = std::thread::spawn(move || {
            use std::io::{Read as _, Write as _};
            let mut requests = Vec::new();
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).unwrap();
                requests.push(String::from_utf8_lossy(&buf[..n]).into_owned());
                let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
            }
            requests
        });
        for (job, status) in [("sd-01A", "exited:0"), ("sd-01B", "killed")] {
            assert!(
                fire_hook(
                    &argv,
                    &[
                        ("job_id", job),
                        ("host", "queue1"),
                        ("tag", ""),
                        ("status", status)
                    ],
                )
                .is_none()
            );
        }
        let mut requests = reader.join().unwrap();
        requests.sort();
        assert_eq!(requests.len(), 2);
        for (request, (job, status)) in requests
            .iter()
            .zip([("sd-01A", "exited:0"), ("sd-01B", "killed")])
        {
            assert!(request.starts_with("POST /fleet "), "{request}");
            assert!(
                request.contains(&format!("Title: {job} on queue1")),
                "{request}"
            );
            assert!(request.ends_with(status), "{request}");
        }
    }

    /// A substituted value is data, not template.
    #[cfg(feature = "system")]
    #[test]
    fn a_hook_value_containing_a_placeholder_is_not_expanded_again() {
        let vars = [("host", "edge"), ("tag", "{status}"), ("status", "exited")];
        assert_eq!(
            super::expand_hook("{tag} on {host}: {status}", &vars),
            "{status} on edge: exited"
        );
        assert_eq!(super::expand_hook("{nope} {", &vars), "{nope} {");
    }

    use super::*;
    use crate::hostset::{Allowlist, HostSet};

    const SAMPLE: &str = r#"
[defaults]
max_concurrent = 8
connect_timeout = "10s"

[limits]
max_hosts_per_op = 32

[hosts.edge]
addr = "edge"
tags = ["gpu", "x86_64", "work"]
gpus = 1

[hosts."queue[1-3]"]
addr = "queue[1-3].tailnet.ts.net"
peer_addr = "192.0.2.[1-3]"
tags = ["gpu", "aarch64", "queue"]
gpus = 1

[hosts.nas]
addr = "nas.example.invalid"
tags = ["storage"]
slots = 2

[hosts.hpc1-cluster]
tags = ["no-exec", "hpc"]

[groups]
queues = ["queue[1-3]"]
work = ["edge"]
"#;

    fn sample() -> Inventory {
        Inventory::from_toml(SAMPLE).unwrap().1
    }

    #[test]
    fn a_rangeset_host_key_expands_into_one_host_each() {
        let inv = sample();
        assert!(inv.get("queue1").is_some());
        assert!(inv.get("queue3").is_some());
        assert!(inv.get("queue4").is_none());
    }

    #[test]
    fn addresses_expand_in_lockstep_with_host_names() {
        let inv = sample();
        assert_eq!(inv.get("queue2").unwrap().addr, "queue2.tailnet.ts.net");
        assert_eq!(
            inv.get("queue2").unwrap().peer_addr.as_deref(),
            Some("192.0.2.2")
        );
    }

    #[test]
    fn a_host_without_an_address_addresses_itself_by_name() {
        let inv = sample();
        assert_eq!(inv.get("hpc1-cluster").unwrap().addr, "hpc1-cluster");
    }

    #[test]
    fn local_hosts_parse_with_a_false_default_and_an_alias_placeholder() {
        let (config, inv) =
            Inventory::from_toml("[hosts.remote]\n[hosts.local]\nlocal = true\n").unwrap();
        assert!(!config.hosts["remote"].local);
        assert!(config.hosts["local"].local);
        let host = inv.get("local").unwrap();
        assert!(host.local);
        assert_eq!(host.addr, "local");
    }

    #[test]
    fn local_hosts_reject_an_explicit_address() {
        let error = Inventory::from_toml("[hosts.local]\nlocal = true\naddr = \"127.0.0.1\"\n")
            .unwrap_err();
        assert!(matches!(
            error,
            InventoryError::LocalWithAddress { ref pattern } if pattern == "local"
        ));
        assert!(error.to_string().contains("explicit addr"));
    }

    #[test]
    fn local_identity_is_a_wire_safe_typed_value() {
        let identity = LocalIdentity {
            uid: 1001,
            hostname: "edge".to_owned(),
        };
        let value = serde_json::to_value(&identity).unwrap();
        assert_eq!(value["uid"], 1001);
        assert_eq!(value["hostname"], "edge");
        assert_eq!(
            serde_json::from_value::<LocalIdentity>(value).unwrap(),
            identity
        );
    }

    #[test]
    fn an_address_that_reads_as_an_ssh_option_is_refused_at_load() {
        let text = r#"
[hosts.evil]
addr = "-oProxyCommand=touch /tmp/pwned"
"#;
        // Refused where `config check` will see it, not at fan-out time: this
        // is the value that would have become argv on the operator's own
        // machine.
        assert!(matches!(
            Inventory::from_toml(text),
            Err(InventoryError::OptionLikeAddress { field: "addr", .. })
        ));

        let peer = r#"
[hosts.evil]
addr = "10.254.0.2"
peer_addr = "--rsh=sh"
"#;
        assert!(matches!(
            Inventory::from_toml(peer),
            Err(InventoryError::OptionLikeAddress {
                field: "peer_addr",
                ..
            })
        ));

        // And an ordinary address still loads.
        assert!(Inventory::from_toml("[hosts.ok]\naddr = \"10.254.0.3\"\n").is_ok());
    }

    #[test]
    fn an_address_pattern_of_the_wrong_arity_is_refused_rather_than_guessed() {
        let text = r#"
[hosts."queue[1-3]"]
addr = "queue[1-2].net"
"#;
        assert!(matches!(
            Inventory::from_toml(text),
            Err(InventoryError::PatternArityMismatch {
                field: "addr",
                hosts: 3,
                addrs: 2,
                ..
            })
        ));
    }

    #[test]
    fn an_ipv6_literal_address_is_taken_verbatim_not_as_a_rangeset() {
        // `[2001:db8::1]` is an address, not a bracket group. Before
        // the fix this reached `expand_rangeset` and failed as InvalidRange.
        for (text, addr) in [
            ("[hosts.v6]\naddr = \"[2001:db8::1]\"\n", "[2001:db8::1]"),
            ("[hosts.v6]\naddr = \"2001:db8::1\"\n", "2001:db8::1"),
            ("[hosts.v6]\naddr = \"[fe80::1%eth0]\"\n", "[fe80::1%eth0]"),
            ("[hosts.v6]\naddr = \"fe80::1%eth0\"\n", "fe80::1%eth0"),
            ("[hosts.v6]\naddr = \"[::1]\"\n", "[::1]"),
        ] {
            let (_, inv) = Inventory::from_toml(text).unwrap_or_else(|e| panic!("{text}: {e}"));
            assert_eq!(inv.get("v6").unwrap().addr, addr, "{text}");
        }
        let peer = "[hosts.v6]\naddr = \"v6.example\"\npeer_addr = \"[fe80::1%eth0]\"\n";
        let (_, inv) = Inventory::from_toml(peer).unwrap();
        assert_eq!(
            inv.get("v6").unwrap().peer_addr.as_deref(),
            Some("[fe80::1%eth0]")
        );
    }

    #[test]
    fn an_ipv6_literal_shared_by_a_host_pattern_is_still_an_arity_mismatch() {
        let text = "[hosts.\"queue[1-3]\"]\naddr = \"[2001:db8::1]\"\n";
        assert!(matches!(
            Inventory::from_toml(text),
            Err(InventoryError::PatternArityMismatch {
                field: "addr",
                hosts: 3,
                addrs: 1,
                ..
            })
        ));
    }

    #[test]
    fn a_bracketed_value_that_is_not_an_ipv6_literal_is_refused_by_the_bracket_rule() {
        for text in [
            "[hosts.v6]\naddr = \"[2001:db8::zz]\"\n",
            "[hosts.v6]\naddr = \"[10.254.0.2]\"\n",
            "[hosts.v6]\naddr = \"[fe80::1%]\"\n",
            "[hosts.v6]\naddr = \"[fe80::1]:22\"\n",
            "[hosts.v6]\naddr = \"v6.example\"\npeer_addr = \"[fe80::1%eth0]x\"\n",
        ] {
            let error = Inventory::from_toml(text)
                .err()
                .unwrap_or_else(|| panic!("{text}"));
            assert!(
                matches!(error, InventoryError::NotAnIpv6Literal { .. }),
                "{text}: {error}"
            );
            let message = error.to_string();
            assert!(message.contains("IPv6"), "{message}");
            assert!(message.contains("bracket"), "{message}");
        }
    }

    #[test]
    fn slots_default_to_the_gpu_count_where_gpus_exist() {
        let inv = sample();
        assert_eq!(inv.get("edge").unwrap().slots, 1);
    }

    #[test]
    fn explicit_slots_equal_to_gpu_count_keep_their_provenance() {
        let text = "[hosts.edge]\ngpus = 2\nslots = 2\n";
        let inv = Inventory::from_toml(text).unwrap().1;
        let host = inv.get("edge").unwrap();
        assert_eq!(host.slots, 2);
        assert!(host.slots_explicit);
    }

    #[test]
    fn derived_slots_are_not_marked_explicit() {
        let inv = sample();
        assert!(!inv.get("edge").unwrap().slots_explicit);
    }

    #[test]
    fn a_gpu_less_host_is_first_class_with_plain_concurrency_slots() {
        let inv = sample();
        let nas = inv.get("nas").unwrap();
        assert_eq!(nas.gpus, 0);
        assert_eq!(nas.slots, 2);
        assert!(nas.slots_explicit);
        assert!(!inv.get("hpc1-cluster").unwrap().slots_explicit);
    }

    #[test]
    fn a_no_exec_host_is_excluded_from_the_all_group() {
        let inv = sample();
        assert!(inv.get("hpc1-cluster").is_some());
        assert!(!inv.all_hosts().iter().any(|h| h == "hpc1-cluster"));
    }

    #[test]
    fn naming_a_no_exec_host_directly_is_refused_rather_than_obeyed() {
        // Leaving it out of `@all` was, for a long time, the only thing the tag
        // did — so `run --on hpc1-cluster` and `run --on %hpc` both went ahead
        // while `config check` printed "refused by run/submit" underneath. The
        // tag is usually on a shared login node, where fanning a command out is
        // against the site's policy rather than merely a bad idea.
        let inv = sample();
        let tagged = inv.get("hpc1-cluster").cloned().unwrap();
        let plain = inv.get("edge").cloned().unwrap();

        assert!(no_exec_refusal(std::slice::from_ref(&plain)).is_none());
        let refusal = no_exec_refusal(&[plain, tagged]).expect("a tagged host must be refused");
        // The message names the host, because "some host in your set" sends the
        // reader back to the inventory to work out which.
        assert!(refusal.contains("hpc1-cluster"), "{refusal}");
        assert!(refusal.contains(NO_EXEC_TAG), "{refusal}");
    }

    #[test]
    fn a_group_naming_an_undefined_host_fails_the_check() {
        let text = r#"
[hosts.edge]
[groups]
work = ["edge", "ghost"]
"#;
        assert!(matches!(
            Inventory::from_toml(text),
            Err(InventoryError::GroupNamesUnknownHost { host, .. }) if host == "ghost"
        ));
    }

    #[test]
    fn a_group_named_all_is_refused_because_at_all_means_the_whole_fleet() {
        // `@all` resolves to every host before configured groups are
        // consulted, so a group spelled `all` could never narrow a set: it
        // would only make `@all` look narrower than it is.
        let text = r#"
[hosts.edge]
[hosts.queue1]
[groups]
all = ["queue1"]
"#;
        assert!(
            matches!(
                Inventory::from_toml(text),
                Err(InventoryError::ReservedGroupName { ref name }) if name == "all"
            ),
            "{:?}",
            Inventory::from_toml(text).map(|_| ())
        );
    }

    #[test]
    fn two_patterns_expanding_onto_the_same_host_are_refused() {
        let text = r#"
[hosts."queue[1-2]"]
addr = "queue[1-2]"
[hosts.queue1]
addr = "queue1"
"#;
        assert!(matches!(
            Inventory::from_toml(text),
            Err(InventoryError::DuplicateHost { name, .. }) if name == "queue1"
        ));
    }

    #[test]
    fn durations_parse_in_the_units_the_config_documents() {
        assert_eq!(duration_str::parse("0"), Some(Duration::ZERO));
        assert_eq!(duration_str::parse("15s"), Some(Duration::from_secs(15)));
        assert_eq!(
            duration_str::parse("250ms"),
            Some(Duration::from_millis(250))
        );
        assert_eq!(duration_str::parse("2m"), Some(Duration::from_secs(120)));
        assert_eq!(duration_str::parse("1h"), Some(Duration::from_secs(3600)));
        assert_eq!(duration_str::parse("nope"), None);
    }

    #[test]
    fn token_authority_is_explicit_validated_and_independent_of_inventory_order() {
        let authority = "[token_authority]\nlocator = \"a\"\nmachine_id = \"machine-a\"\nnamespace = \"fleet-one\"\n";
        let (config, _) = Inventory::from_toml("[hosts.a]\n").unwrap();
        assert!(config.token_authority.is_none());
        for hosts in ["[hosts.a]\n[hosts.b]\n", "[hosts.b]\n[hosts.a]\n"] {
            let (config, inventory) = Inventory::from_toml(&format!("{authority}{hosts}")).unwrap();
            assert_eq!(
                config
                    .token_authority
                    .unwrap()
                    .host(inventory.hosts())
                    .unwrap()
                    .name,
                "a"
            );
        }
        assert!(Inventory::from_toml(&format!("{authority}[hosts.b]\n")).is_err());
        assert!(
            Inventory::from_toml(&format!("{authority}[hosts.a]\ntags = [\"no-exec\"]\n")).is_err()
        );
        assert!(
            Inventory::from_toml(&format!(
                "{}[hosts.a]\n",
                authority.replace("fleet-one", "../other")
            ))
            .is_err()
        );
    }

    #[test]
    fn duration_overflow_is_rejected_without_panicking() {
        for (unit, multiplier) in [("m", 60_u64), ("h", 3600_u64)] {
            let largest = u64::MAX / multiplier;
            assert_eq!(
                super::parse_duration(&format!("{largest}{unit}")),
                Some(Duration::from_secs(largest * multiplier))
            );
            assert_eq!(
                super::parse_duration(&format!("{}{unit}", largest + 1)),
                None
            );
            assert_eq!(super::parse_duration(&format!("{}{unit}", u64::MAX)), None);
        }
        assert_eq!(super::parse_duration("18446744073709551616s"), None);
        assert_eq!(super::parse_duration("-1s"), None);
        assert_eq!(super::parse_duration("1.5m"), None);
        assert_eq!(
            super::parse_duration("18446744073709551615s"),
            Some(Duration::from_secs(u64::MAX))
        );
    }

    #[test]
    fn defaults_apply_when_the_config_omits_them() {
        let (config, _) = Inventory::from_toml("[hosts.edge]\n").unwrap();
        assert_eq!(config.defaults.max_concurrent, 16);
        assert_eq!(config.limits.max_hosts_per_op, 64);
        assert!(config.defaults.command_timeout.is_zero());
    }

    #[test]
    fn an_unknown_configuration_key_is_reported_rather_than_ignored() {
        let text = "[hosts.edge]\naddrr = \"edge\"\n";
        assert!(matches!(
            Inventory::from_toml(text),
            Err(InventoryError::Parse { .. })
        ));
    }

    /// An unknown key is a typo or a key from a newer release, and the parser
    /// cannot tell which. The message names the release that is reading, so
    /// the person who just copied a key out of a newer document knows to
    /// update the binary rather than delete the line.
    #[test]
    fn an_unknown_key_names_the_release_that_did_not_know_it() {
        let text = "[hosts.edge]\naddr = \"edge\"\n\n[from_the_future]\nkey = true\n";
        let message = Inventory::from_toml(text).unwrap_err().to_string();
        assert!(
            message.contains("unknown field `from_the_future`"),
            "{message}"
        );
        assert!(
            message.contains(&format!("spacedeck {}", env!("CARGO_PKG_VERSION"))),
            "{message}"
        );
        assert!(message.contains("newer release"), "{message}");

        // A parse error that is not about a key is left exactly as the parser
        // said it: a broken string gets no lecture about releases.
        let message = Inventory::from_toml("[hosts.edge]\naddr = \"edge\n")
            .unwrap_err()
            .to_string();
        assert!(!message.contains("newer release"), "{message}");
    }

    #[test]
    fn the_inventory_resolves_host_set_expressions() {
        let inv = sample();
        let set = HostSet::resolve("@queues!queue2,edge", &inv, Allowlist::Enforced).unwrap();
        assert_eq!(set.hosts(), ["queue1", "queue3", "edge"]);
    }

    #[test]
    fn a_tag_or_group_the_host_set_grammar_would_split_is_refused() {
        for (text, kind, name) in [
            ("[hosts.a]\ntags = [\"gpu,arm\"]\n", "tag", "gpu,arm"),
            ("[hosts.a]\ntags = [\"not!this\"]\n", "tag", "not!this"),
            ("[hosts.a]\ntags = [\"\"]\n", "tag", ""),
            ("[hosts.a]\ntags = [\" gpu\"]\n", "tag", " gpu"),
            ("[hosts.a]\n[groups]\n\"g[1\" = [\"a\"]\n", "group", "g[1"),
            ("[hosts.a]\n[groups]\n\"x,y\" = [\"a\"]\n", "group", "x,y"),
        ] {
            assert!(
                matches!(
                    Inventory::from_toml(text),
                    Err(InventoryError::UnselectableName { kind: k, name: ref n })
                        if k == kind && n == name
                ),
                "{text}: {:?}",
                Inventory::from_toml(text).map(|_| ())
            );
        }
        Inventory::from_toml(
            "[hosts.a]\ntags = [\"gpu-arm\", \"x86_64\", \"r[1,2]\"]\n[groups]\nqueues = [\"a\"]\n\"g[1]\" = [\"a\"]\n",
        )
        .unwrap();
        // Brackets that close stay one term, so these remain selectable.
        let (_, inventory) = Inventory::from_toml(
            "[hosts.a]\ntags = [\"r[1,2]\"]\n[hosts.b]\n[groups]\n\"g[1]\" = [\"a\"]\n",
        )
        .unwrap();
        for expression in ["%r[1,2]", "@g[1]", "%r[1,2],@g[1]"] {
            let set = HostSet::resolve(expression, &inventory, Allowlist::Enforced).unwrap();
            assert_eq!(set.hosts(), ["a"], "{expression}");
        }
    }

    #[test]
    fn a_host_name_that_is_not_one_path_component_is_refused() {
        for (text, name) in [
            ("[hosts.\"..\"]\n", ".."),
            ("[hosts.\".\"]\n", "."),
            ("[hosts.\"a/b\"]\n", "a/b"),
            ("[hosts.\"n[1-2]/x\"]\n", "n1/x"),
        ] {
            assert!(
                matches!(
                    Inventory::from_toml(text),
                    Err(InventoryError::PathUnsafeHost { name: ref n, .. }) if n == name
                ),
                "{text}: {:?}",
                Inventory::from_toml(text).map(|_| ())
            );
        }
        Inventory::from_toml("[hosts.\"...\"]\n[hosts.\"a..b\"]\n").unwrap();
    }

    #[test]
    fn a_host_name_the_host_set_grammar_would_not_select_is_refused() {
        for (text, name) in [
            ("[hosts.\"foo!bar\"]\n", "foo!bar"),
            ("[hosts.\"foo,bar\"]\n", "foo,bar"),
            ("[hosts.\"n[1-2]!x\"]\n", "n1!x"),
            ("[hosts.\"\"]\n", ""),
            ("[hosts.\" a\"]\n", " a"),
            ("[hosts.\"@a\"]\n", "@a"),
            ("[hosts.\"%a\"]\n", "%a"),
        ] {
            assert!(
                matches!(
                    Inventory::from_toml(text),
                    Err(InventoryError::UnselectableHost { name: ref n, .. }) if n == name
                ),
                "{text}: {:?}",
                Inventory::from_toml(text).map(|_| ())
            );
        }
        // Each expanded name is one term, so a bracketed pattern stays valid.
        let (_, inventory) =
            Inventory::from_toml("[hosts.\"n[1,2]\"]\n[hosts.\"a.b-c_d\"]\n").unwrap();
        for (expression, hosts) in [("n1,a.b-c_d", ["a.b-c_d", "n1"]), ("n[1-2]", ["n1", "n2"])] {
            let set = HostSet::resolve(expression, &inventory, Allowlist::Enforced).unwrap();
            let mut selected = set.hosts().to_vec();
            selected.sort();
            assert_eq!(selected, hosts, "{expression}");
        }
    }

    #[test]
    fn tag_selection_reads_the_inventory_tags() {
        let inv = sample();
        let set = HostSet::resolve("%aarch64", &inv, Allowlist::Enforced).unwrap();
        assert_eq!(set.hosts(), ["queue1", "queue2", "queue3"]);
    }

    #[test]
    fn a_mac_belongs_to_one_host_and_has_to_be_one() {
        let one = r#"
[hosts.relay01]
addr = "relay01"
mac = "02:aa:bb:12:34:56"
"#;
        let (_, inventory) = Inventory::from_toml(one).unwrap();
        assert_eq!(
            inventory.get("relay01").unwrap().mac.as_deref(),
            Some("02:aa:bb:12:34:56")
        );
        let many = r#"
[hosts."queue[1-2]"]
addr = "queue[1-2]"
mac = "02:aa:bb:12:34:56"
"#;
        assert!(matches!(
            Inventory::from_toml(many),
            Err(InventoryError::MacOnPattern { count: 2, .. })
        ));
        let bad = r#"
[hosts.relay01]
addr = "relay01"
mac = "not-a-mac"
"#;
        assert!(matches!(
            Inventory::from_toml(bad),
            Err(InventoryError::BadMac { .. })
        ));
    }

    #[test]
    fn a_reservation_parses_and_refuses_what_it_cannot_honour() {
        let good = r#"
[hosts.queue1]
addr = "queue1"
reserve = { tz = "Europe/Paris", days = ["sat", "sun"] }
"#;
        let (_, inventory) = Inventory::from_toml(good).unwrap();
        let reserve = inventory.get("queue1").unwrap().reserve.clone().unwrap();
        assert_eq!(reserve.days, [Weekday::Sat, Weekday::Sun]);
        assert_eq!(reserve.describe(), "sat, sun (Europe/Paris)");

        for (days, tz, wanted) in [
            ("[]", "Europe/Paris", "names no weekday"),
            (r#"["sat", "sat"]"#, "Europe/Paris", "names sat twice"),
            (r#"["sat"]"#, "", "tz cannot be empty"),
            #[cfg(feature = "system")]
            (r#"["sat"]"#, "Mars/Olympus_Mons", "Mars/Olympus_Mons"),
        ] {
            let text = format!(
                "[hosts.queue1]\naddr = \"queue1\"\nreserve = {{ tz = \"{tz}\", days = {days} }}\n"
            );
            match Inventory::from_toml(&text) {
                Err(error @ InventoryError::BadReserve { .. }) => {
                    assert!(error.to_string().contains(wanted), "{error}");
                }
                other => panic!("{days} {tz:?}: {other:?}"),
            }
        }
        // A misspelt day is the parser's refusal, not a silent no-day.
        let misspelt = r#"
[hosts.queue1]
addr = "queue1"
reserve = { tz = "UTC", days = ["saturday"] }
"#;
        assert!(Inventory::from_toml(misspelt).is_err());
    }

    /// 2026-10-23 is a Friday; Paris is two hours ahead until the 25th,
    /// so 22:30 UTC is already Saturday there and 21:30 UTC is not.
    #[cfg(feature = "system")]
    #[test]
    fn a_reservation_opens_on_the_local_weekday_of_its_zone() {
        let reserve = Reservation {
            tz: "Europe/Paris".to_owned(),
            days: vec![Weekday::Sat, Weekday::Sun],
        };
        let at = |text: &str| reserve.is_open_at(text.parse().unwrap()).unwrap();
        assert!(!at("2026-10-23T21:30Z"));
        assert!(at("2026-10-23T22:30Z"));
        assert!(at("2026-10-25T22:59Z"));
        // Sunday 23:59 local after the switch to UTC+1, then Monday.
        assert!(!at("2026-10-25T23:00Z"));
        let utc = Reservation {
            tz: "UTC".to_owned(),
            days: vec![Weekday::Fri],
        };
        assert!(
            utc.is_open_at("2026-10-23T23:59Z".parse().unwrap())
                .unwrap()
        );
    }

    #[test]
    fn an_identity_belongs_to_one_host_and_cannot_be_empty() {
        let one = r#"
[hosts.queue1]
addr = "queue1"
machine_id = "0123abcd"
hostname = "queue-a1b2"
"#;
        let (_, inventory) = Inventory::from_toml(one).unwrap();
        let identity = inventory.get("queue1").unwrap().identity.clone().unwrap();
        assert_eq!(identity.machine_id.as_deref(), Some("0123abcd"));
        assert_eq!(identity.hostname.as_deref(), Some("queue-a1b2"));
        let (_, plain) = Inventory::from_toml("[hosts.queue1]\naddr = \"queue1\"\n").unwrap();
        assert_eq!(plain.get("queue1").unwrap().identity, None);

        let many = r#"
[hosts."queue[1-2]"]
addr = "queue[1-2]"
hostname = "queue"
"#;
        assert!(matches!(
            Inventory::from_toml(many),
            Err(InventoryError::IdentityOnPattern {
                field: "hostname",
                count: 2,
                ..
            })
        ));
        let empty = r#"
[hosts.queue1]
addr = "queue1"
machine_id = "  "
"#;
        assert!(matches!(
            Inventory::from_toml(empty),
            Err(InventoryError::EmptyIdentity {
                field: "machine_id",
                ..
            })
        ));
    }

    #[test]
    fn an_identity_compares_trimmed_with_machine_ids_ignoring_case() {
        let identity = ExpectedIdentity {
            machine_id: Some("ABCDEF01".to_owned()),
            hostname: Some("queue-a1b2".to_owned()),
        };
        assert_eq!(identity.mismatch(Some("abcdef01\n"), " queue-a1b2\n"), None);
        let wrong_id = identity.mismatch(Some("ffff"), "queue-a1b2").unwrap();
        assert_eq!(
            (
                wrong_id.field,
                wrong_id.expected.as_str(),
                wrong_id.probed.as_str()
            ),
            ("machine_id", "ABCDEF01", "ffff")
        );
        assert_eq!(
            wrong_id.to_string(),
            r#"machine_id expected "ABCDEF01", the host reports "ffff""#
        );
        // Hostnames are exact.
        let wrong_name = identity.mismatch(Some("abcdef01"), "Queue-A1B2").unwrap();
        assert_eq!(wrong_name.field, "hostname");
        // Nothing reported is a mismatch, never a pass.
        assert_eq!(identity.mismatch(None, "queue-a1b2").unwrap().probed, "");
        assert_eq!(
            identity.mismatch(Some("abcdef01"), "").unwrap().field,
            "hostname"
        );
        let name_only = ExpectedIdentity {
            machine_id: None,
            hostname: Some("queue-a1b2".to_owned()),
        };
        assert_eq!(name_only.mismatch(None, "queue-a1b2"), None);
    }
}
