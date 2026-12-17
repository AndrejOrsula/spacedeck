//! Checks for local state, credentials, stores, and target capabilities
//! reported by `spacedeck doctor`.
//!
//! Each result has an `ok`, `warn`, or `fail` verdict.

use std::fmt::Write as _;

use serde::Serialize;

use crate::audit::AuditLog;
use crate::capability::{HostCapabilities, JobSupport};
use crate::contract::ExitCode;
use crate::inventory::Defaults;
use crate::ledger::Ledger;
use crate::plan::PlanStore;
use crate::ring::Ring;
use crate::ssh::{SshConfigDiagnostic, SshConfigFile};
use crate::transport::Transport;
use crate::usage::UsageCounter;
use crate::{capability, contract, ledger, paths, plan, ring, ssh, statedir, telemetry};
use russh::keys;
#[cfg(unix)]
use rustix::fs::{Access, access};
#[cfg(unix)]
use rustix::io::Errno;
use std::fmt::{Display, Formatter};
use std::fs::OpenOptions;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic;
use std::sync::atomic::AtomicU64;
use std::time::{SystemTime, UNIX_EPOCH};
use std::{env, fmt, fs, process};

/// Local stores a face has already selected for its state reads.
///
/// A command line client can discover these from the process environment. A
/// long-lived server cannot: its constructor may have been given a scratch
/// audit log, plan store or telemetry ring, and reading `$HOME` here would
/// report a different machine from the one the server serves. The bundle is
/// owned so an async face can move it into its bounded blocking task.
#[derive(Debug, Clone, Default)]
pub struct LocalStores {
    /// The audit trail, when this face records one.
    pub audit: Option<AuditLog>,
    /// The usage counter, when counting is enabled for this face.
    pub usage: Option<UsageCounter>,
    /// The telemetry ring selected by this face.
    pub ring: Option<Ring>,
    /// The observed-job ledger selected by this face.
    pub ledger: Option<Ledger>,
    /// The pending-plan store selected by this face.
    pub plans: Option<PlanStore>,
}

impl LocalStores {
    /// Discovers the conventional stores for a local command line caller.
    #[must_use]
    pub fn discover(config: Option<&crate::Config>) -> Self {
        Self {
            audit: AuditLog::discover(),
            usage: config
                .and_then(|config| config.usage.enabled.then(UsageCounter::discover).flatten()),
            ring: config.and_then(|config| Ring::discover(config.defaults.ring_samples)),
            ledger: Ledger::discover(),
            plans: PlanStore::discover(),
        }
    }

    fn state_dir(&self) -> Option<PathBuf> {
        self.audit
            .as_ref()
            .and_then(|store| store.path().parent().map(Path::to_path_buf))
            .or_else(|| {
                self.usage
                    .as_ref()
                    .and_then(|store| store.path().parent().map(Path::to_path_buf))
            })
            .or_else(|| {
                self.ledger
                    .as_ref()
                    .and_then(|store| store.path().parent().map(Path::to_path_buf))
            })
            .or_else(|| self.ring.as_ref().map(|store| store.dir().to_path_buf()))
            .or_else(|| self.plans.as_ref().map(|store| store.path().to_path_buf()))
    }
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
/// The verdict on one check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// Nothing to do.
    Ok,
    /// Something that will bite a particular verb.
    Warn,
    /// Something spacedeck cannot work without here.
    Fail,
}

impl Verdict {
    /// The word a report prints, which is also its wire form.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Warn => "warn",
            Self::Fail => "fail",
        }
    }

    /// The exit code a report whose worst verdict is this one ends with.
    #[must_use]
    pub fn exit_code(self) -> ExitCode {
        match self {
            Self::Ok => ExitCode::Success,
            Self::Warn => ExitCode::PartialFailure,
            Self::Fail => ExitCode::TotalFailure,
        }
    }
}

impl Display for Verdict {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
/// One line of the report.
#[derive(Debug, Clone, Serialize)]
pub struct Check {
    /// What was checked.
    pub name: String,
    /// The verdict.
    pub verdict: Verdict,
    /// What was found.
    pub detail: String,
}

impl Check {
    /// A check with an explicit verdict.
    pub fn new(verdict: Verdict, name: &str, detail: impl Into<String>) -> Self {
        Self {
            name: name.to_owned(),
            verdict,
            detail: detail.into(),
        }
    }

    /// Nothing to do.
    pub fn ok(name: &str, detail: impl Into<String>) -> Self {
        Self::new(Verdict::Ok, name, detail)
    }

    /// Something that will bite a particular verb.
    pub fn warn(name: &str, detail: impl Into<String>) -> Self {
        Self::new(Verdict::Warn, name, detail)
    }

    /// Something spacedeck cannot work without here.
    pub fn fail(name: &str, detail: impl Into<String>) -> Self {
        Self::new(Verdict::Fail, name, detail)
    }
}

/// The worst verdict in a report, which is the report's own.
#[must_use]
pub fn worst(checks: &[Check]) -> Verdict {
    checks
        .iter()
        .map(|c| c.verdict)
        .max()
        .unwrap_or(Verdict::Ok)
}

/// Everything this machine can say about itself without reaching a host.
///
/// `config` is what the caller managed to load, which is why it is optional:
/// a machine whose configuration does not parse is exactly the machine this
/// report is for, and the checks that do not need it still answer.
#[must_use]
pub fn local_checks(config: Option<&crate::Config>) -> Vec<Check> {
    local_checks_with_stores(config, &LocalStores::discover(config))
}

/// Runs local checks against stores selected by the caller.
///
/// This is the entry point for a server or another long-lived face. It never
/// falls back to process-global discovery, so an injected test store and a
/// configured deployment remain the stores named by the report.
#[must_use]
pub fn local_checks_with_stores(
    config: Option<&crate::Config>,
    stores: &LocalStores,
) -> Vec<Check> {
    local_checks_for_hosts(config, stores, None)
}

/// Runs local checks against selected stores, scoping per-host SSH certificate
/// checks to `hosts` when a caller narrows `doctor` to a host subset.
#[must_use]
pub fn local_checks_for_hosts(
    config: Option<&crate::Config>,
    stores: &LocalStores,
    hosts: Option<&[crate::Host]>,
) -> Vec<Check> {
    let mut checks = vec![state_check_for(stores), ssh_agent()];
    if let Some(config) = config
        && let Some(check) = proxy_command_checks(config)
    {
        checks.push(check);
    }
    if let Some(path) = ssh::user_config_path() {
        checks.extend(ssh_include_checks(&path));
        if let Some(config) = config {
            checks.extend(ssh_certificate_checks_for_hosts(config, hosts, &path));
        }
    }
    checks.extend(store_checks_from(config, stores));
    checks.push(faces_check());
    checks
}

/// Every host's line, as the first-contact probe measures it.
#[must_use]
pub async fn host_checks(
    transport: &dyn Transport,
    hosts: &[crate::Host],
    max_concurrent: usize,
) -> Vec<Check> {
    capability::probe_all(transport, hosts, max_concurrent)
        .await
        .iter()
        .map(host_check)
        .collect()
}

/// The state directory, and whether `$HOME` is shared.
#[must_use]
pub fn state_check() -> Check {
    state_check_for(&LocalStores::discover(None))
}

fn state_check_for(stores: &LocalStores) -> Check {
    let Some(dir) = stores.state_dir() else {
        return Check::fail(
            "state",
            "no state directory: neither an absolute $XDG_STATE_HOME nor an absolute $HOME is set",
        );
    };
    let writable = statedir::create_private_dir(&dir).is_ok() && can_write_into(&dir);
    let mut detail = dir.display().to_string();
    if !writable {
        detail.push_str(": cannot be created or written");
    }
    if let Some((fstype, device)) = home_filesystem() {
        let _ = write!(detail, "; $HOME is {fstype} on {device}");
        if capability::looks_shared(Some(&fstype), Some(&device)) {
            detail.push_str(
                " — shared, so job state on the targets is keyed by machine id and the audit \
                 log records which machine wrote each line",
            );
        }
    } else {
        detail.push_str("; $HOME's filesystem not determined");
    }
    if writable {
        Check::ok("state", detail)
    } else {
        Check::fail("state", detail)
    }
}

/// Whether a file can be created in, and removed from, `dir`.
///
/// Creating a directory that already exists succeeds whatever its mode, so
/// `create_private_dir` alone would call a read-only state directory
/// writable. The probe is one uniquely named owner-only file, created with
/// `create_new` so it can never clobber or follow an existing name, and
/// removed again; the directory is writable only if both steps succeed. A
/// name that happens to exist is retried a bounded number of times.
fn can_write_into(dir: &Path) -> bool {
    /// So two probes in one process cannot pick the same name.
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    const ATTEMPTS: usize = 4;

    for _ in 0..ATTEMPTS {
        let unique = COUNTER.fetch_add(1, atomic::Ordering::Relaxed);
        let probe = dir.join(format!(
            ".spacedeck-doctor-probe.{}.{unique}",
            process::id()
        ));
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;

            options.mode(0o600);
        }
        match options.open(&probe) {
            Ok(file) => {
                drop(file);
                return fs::remove_file(&probe).is_ok();
            }
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            Err(_) => return false,
        }
    }
    false
}

/// The trail, the counter, the ring, the ledger, the plans.
#[must_use]
pub fn store_checks(config: Option<&crate::Config>) -> Vec<Check> {
    store_checks_from(config, &LocalStores::discover(config))
}

fn store_checks_from(config: Option<&crate::Config>, stores: &LocalStores) -> Vec<Check> {
    let mut checks = Vec::new();
    if let Some(log) = stores.audit.as_ref() {
        checks.push(audit_check(log));
    }
    if let Some(config) = config {
        checks.push(usage_check(config, stores.usage.as_ref()));
        checks.push(ring_check(config, stores.ring.as_ref()));
    }
    if let Some(ledger) = stores.ledger.as_ref() {
        checks.push(ledger_check(ledger));
    }
    if let Some(store) = stores.plans.as_ref() {
        checks.push(plans_check(store));
    }
    checks
}

/// The audit trail's record and malformed-line counts.
fn audit_check(log: &AuditLog) -> Check {
    let path = log.path().display().to_string();
    match log.count(&|_| true) {
        Ok(read) if read.records == 0 && read.skipped == 0 => {
            Check::ok("audit", format!("{path}: no record yet"))
        }
        Ok(read) if read.skipped > 0 => Check::warn(
            "audit",
            format!(
                "{path}: {} record(s), {} malformed or unsupported line(s)",
                read.records, read.skipped
            ),
        ),
        Ok(read) => Check::ok("audit", format!("{path}: {} record(s)", read.records)),
        Err(e) => Check::warn("audit", format!("{path}: {e}")),
    }
}

/// The ledger's recent job count and malformed-line count.
fn ledger_check(ledger: &Ledger) -> Check {
    let path = ledger.path().display().to_string();
    match ledger.read_counted(ring::now_unix_ms(), ledger::DEFAULT_DAYS) {
        Ok(read) if read.skipped > 0 => Check::warn(
            "ledger",
            format!(
                "{path}: {} job(s) seen ending in the last {} days; {} malformed or unsupported line(s)",
                read.entries.len(),
                ledger::DEFAULT_DAYS,
                read.skipped
            ),
        ),
        Ok(read) => Check::ok(
            "ledger",
            format!(
                "{path}: {} job(s) seen ending in the last {} days",
                read.entries.len(),
                ledger::DEFAULT_DAYS
            ),
        ),
        Err(error) => Check::warn("ledger", format!("{path}: {error}")),
    }
}

/// How many plan tokens wait to be confirmed.
fn plans_check(store: &PlanStore) -> Check {
    match store.pending(plan::now_secs()) {
        Ok(pending) => Check::ok(
            "plans",
            format!(
                "{}: {} token(s) waiting to be confirmed",
                store.path().display(),
                pending.len()
            ),
        ),
        Err(error) => Check::warn(
            "plans",
            format!(
                "{}: cannot inspect plan store: {error}",
                store.path().display()
            ),
        ),
    }
}

fn usage_check(config: &crate::Config, counter: Option<&UsageCounter>) -> Check {
    if !config.usage.enabled {
        return Check::ok(
            "usage",
            "off; `[usage] enabled = true` counts which verbs are used",
        );
    }
    let Some(counter) = counter else {
        return Check::warn(
            "usage",
            "enabled, but this face has no selected state path for the usage counter",
        );
    };
    let path = counter.path().display().to_string();
    match counter.tally(30) {
        Ok(tally) if tally.skipped > 0 => Check::warn(
            "usage",
            format!(
                "{path}: counting; {} line(s) in the last 30 days; {} malformed line(s)",
                tally.total, tally.skipped
            ),
        ),
        Ok(tally) => Check::ok(
            "usage",
            format!(
                "{path}: counting; {} line(s) in the last 30 days",
                tally.total
            ),
        ),
        Err(error) => Check::warn("usage", format!("{path}: {error}")),
    }
}

fn ring_check(config: &crate::Config, ring: Option<&Ring>) -> Check {
    if config.defaults.ring_samples == 0 {
        return Check::ok(
            "telemetry",
            "ring off (`defaults.ring_samples = 0`); `gpus --idle` and the trend column have \
             nothing to read",
        );
    }
    let Some(ring) = ring else {
        return Check::warn(
            "telemetry",
            "ring enabled, but this face has no selected state path for telemetry",
        );
    };
    let diagnostics = match ring.diagnostics() {
        Ok(diagnostics) => diagnostics,
        Err(error) => {
            return Check::warn(
                "telemetry",
                format!("{}: cannot inspect ring: {error}", ring.dir().display()),
            );
        }
    };
    let last = match ring.read_summary_result() {
        Ok(Some(summary)) => {
            let age = ring::now_unix_ms().saturating_sub(summary.at) / 1000;
            format!("last sweep {age}s ago: {}", summary.glyphs())
        }
        Ok(None) => "no sweep recorded".to_owned(),
        Err(error) => {
            return Check::warn(
                "telemetry",
                format!("{}: invalid sweep summary: {error}", ring.dir().display()),
            );
        }
    };
    let detail = format!(
        "{}: {} host file(s), {} sample(s), {} sample(s) kept each; {last}",
        ring.dir().display(),
        diagnostics.files,
        diagnostics.samples,
        config.defaults.ring_samples
    );
    if diagnostics.skipped > 0 {
        Check::warn(
            "telemetry",
            format!(
                "{detail}; {} malformed or ambiguous legacy item(s)",
                diagnostics.skipped
            ),
        )
    } else {
        Check::ok("telemetry", detail)
    }
}

/// The faces: what `serve` will find.
#[must_use]
pub fn faces_check() -> Check {
    faces_check_for(env::var("SPACEDECK_SERVE_TOKEN").is_ok_and(|t| !t.is_empty()))
}

/// The faces line for a given state of `SPACEDECK_SERVE_TOKEN`, so the text
/// can be checked without touching the process environment.
fn faces_check_for(token_set: bool) -> Check {
    if token_set {
        // Says the refusal as well as the acceptance: an operator who reads
        // "`serve` will take it" and then passes `--token` for a remote face
        // must not be surprised by a usage error.
        Check::ok(
            "serve",
            "SPACEDECK_SERVE_TOKEN is set; `serve` will take it, and a different `--token` \
             given beside it on `serve` or `tui --remote` is refused rather than resolved",
        )
    } else {
        Check::ok(
            "serve",
            "SPACEDECK_SERVE_TOKEN is not set; `serve` needs it or `--token`, `mcp --stdio` \
             needs neither",
        )
    }
}

/// Whether `defaults.telemetry_timeout` can hold the connection it covers.
///
/// The telemetry deadline bounds the whole exec, and on a host with no pooled
/// session that includes the TCP dial (`connect_timeout`) and the SSH key
/// exchange (`handshake_timeout`). A deadline below their sum can report a
/// slow but live host unreachable before its probe has even started. Through
/// a `ProxyJump` bastion a cold connection pays for two of them — the
/// bastion's dial and handshake, then the forwarded channel (bounded by
/// `connect_timeout`) and the target's handshake — so `jumped_hosts`, the
/// hosts whose SSH configuration names a jump, double the floor and are named
/// in the finding.
///
/// The floor is the dial plus the key exchange and not every bound in full:
/// authentication has its own `handshake_timeout` too, and counting it would
/// make the default configuration warn about itself over a case — a host that
/// is slow at every step at once — that is rare. It is a floor, not a
/// guarantee; the verdict is cached for `sampler_ttl` and a pooled session
/// pays none of it on the next sweep.
///
/// Zero means unbounded and is never too short. `None` when the deadline
/// fits.
#[must_use]
pub fn telemetry_deadline_check(defaults: &Defaults, jumped_hosts: &[String]) -> Option<Check> {
    let deadline = defaults.telemetry_timeout;
    if deadline.is_zero() {
        return None;
    }
    let connection = defaults
        .connect_timeout
        .saturating_add(defaults.handshake_timeout);
    let (floor, why) = if jumped_hosts.is_empty() {
        (
            connection,
            "connect_timeout + handshake_timeout, which a cold connection may use".to_owned(),
        )
    } else {
        (
            connection.saturating_mul(2),
            format!(
                "twice connect_timeout + handshake_timeout, which a cold connection through a \
                 ProxyJump bastion may use ({} host(s): {})",
                jumped_hosts.len(),
                jumped_hosts.join(", ")
            ),
        )
    };
    (deadline < floor).then(|| {
        Check::warn(
            "telemetry_timeout",
            format!(
                "telemetry_timeout = {} is below {} ({why}); the deadline covers the \
                 connection, so such a host can read as unreachable until a session is pooled",
                telemetry::display_duration(deadline),
                telemetry::display_duration(floor),
            ),
        )
    })
}

/// One host's line: what it lacks, or `ok`.
#[must_use]
pub fn host_check(host: &HostCapabilities) -> Check {
    let name = format!("host {}", host.host);
    let Some(caps) = &host.capabilities else {
        return Check::warn(
            &name,
            host.error
                .clone()
                .unwrap_or_else(|| "unreachable".to_owned()),
        );
    };
    let mut parts = vec![caps.uname.clone()];
    parts.push(match host.jobs {
        Some(JobSupport::Supported) => "jobs: ok".to_owned(),
        Some(JobSupport::Degraded) => "jobs: degraded".to_owned(),
        Some(JobSupport::Unsupported) => "jobs: unsupported".to_owned(),
        None => "jobs: unknown".to_owned(),
    });
    let missing: Vec<&str> = ["rsync", "chezmoi", "zellij", "tmux", "python3", "git"]
        .into_iter()
        .filter(|tool| caps.lacks(tool))
        .collect();
    if !missing.is_empty() {
        parts.push(format!("lacks {}", missing.join(", ")));
    }
    if caps.lacks("python3") {
        // Name what breaks, not just what is missing: the job liveness probe
        // is a python3 one-liner, so status never resolves here, and the
        // wake-on-LAN relay sender is python3 too.
        parts.push("no python3: job liveness cannot resolve, no wake sender".to_owned());
    }
    if caps.home_shared {
        parts.push("shared $HOME".to_owned());
    }
    let detail = parts.join("; ");
    if host.warnings.is_empty() && host.jobs == Some(JobSupport::Supported) {
        Check::ok(&name, detail)
    } else {
        Check::warn(&name, detail)
    }
}

/// One `warn` per `Include` in the SSH configuration at `path` that cannot
/// be followed, or for an unreadable root file, with the reason.
///
/// The transport loads that file strictly and refuses every host while the
/// root file or any include is unreadable, so this is exactly the kind of
/// thing `doctor` exists to name: every `ping` failed with "SSH configuration
/// is unresolved" while `doctor` said nothing. The file is read leniently here
/// so one bad include is reported without hiding the others. A missing root
/// file is not reported: no configuration is a normal state.
#[must_use]
pub fn ssh_include_checks(path: &Path) -> Vec<Check> {
    let config = match SshConfigFile::load_lenient(path) {
        Ok(config) => config,
        Err(error) => {
            return vec![Check::warn(
                "ssh include",
                format!(
                    "{error}; spacedeck will not connect to any host while this SSH \
                     configuration is unreadable"
                ),
            )];
        }
    };
    config
        .diagnostics()
        .iter()
        .filter_map(|diagnostic| match diagnostic {
            SshConfigDiagnostic::Include(error) => Some(Check::warn(
                "ssh include",
                format!(
                    "{error}; spacedeck will not connect to any host while this include is \
                     unreadable"
                ),
            )),
            _ => None,
        })
        .collect()
}

/// Verifies that every program granted in `[ssh] proxy_commands` exists, is a
/// regular file, and is executable by this user.
///
/// Returns `None` when no `ProxyCommand` programs are configured.
#[must_use]
pub fn proxy_command_checks(config: &crate::Config) -> Option<Check> {
    if config.ssh.proxy_commands.is_empty() {
        return None;
    }
    let problems: Vec<String> = config
        .ssh
        .proxy_commands
        .iter()
        .filter_map(|program| proxy_command_problem(program))
        .collect();
    if problems.is_empty() {
        Some(Check::ok(
            "ssh proxy",
            format!(
                "{} granted program(s) executable: {}",
                config.ssh.proxy_commands.len(),
                config.ssh.proxy_commands.join(", ")
            ),
        ))
    } else {
        Some(Check::warn("ssh proxy", problems.join("; ")))
    }
}

fn proxy_command_problem(program: &str) -> Option<String> {
    let path = Path::new(program);
    if !path.is_absolute() {
        return Some(format!("{program}: is not an absolute path"));
    }
    let meta = match fs::metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Some(format!("{program}: not found"));
        }
        Err(error) => return Some(format!("{program}: {error}")),
    };
    if !meta.is_file() {
        return Some(format!("{program}: is not a regular file"));
    }
    #[cfg(unix)]
    match access(path, Access::EXEC_OK) {
        Ok(()) => {}
        Err(Errno::ACCESS) => return Some(format!("{program}: is not executable")),
        Err(error) => return Some(format!("{program}: {error}")),
    }
    None
}

/// Checks `CertificateFile` entries that guard granted `ProxyCommand` routes
/// (directly or through a `ProxyJump` bastion), returning one warning per
/// unusable certificate file with its affected hosts folded.
#[must_use]
pub fn ssh_certificate_checks(config: &crate::Config, ssh_config_path: &Path) -> Vec<Check> {
    ssh_certificate_checks_for_hosts(config, None, ssh_config_path)
}

/// Checks `CertificateFile` entries for `hosts` (or every exec-eligible host
/// in `config` when `hosts` is `None`).
#[must_use]
pub fn ssh_certificate_checks_for_hosts(
    config: &crate::Config,
    hosts: Option<&[crate::Host]>,
    ssh_config_path: &Path,
) -> Vec<Check> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    ssh_certificate_checks_at(config, hosts, ssh_config_path, now)
}

pub(crate) fn ssh_certificate_checks_at(
    config: &crate::Config,
    hosts: Option<&[crate::Host]>,
    ssh_config_path: &Path,
    now: u64,
) -> Vec<Check> {
    let Ok(ssh_config) = SshConfigFile::load_lenient(ssh_config_path) else {
        return Vec::new();
    };
    let default_user = config
        .defaults
        .user
        .clone()
        .or_else(|| env::var("USER").ok())
        .unwrap_or_else(|| "root".to_owned());
    ssh_config
        .proxy_command_certificate_problems(config, hosts, &default_user, now)
        .into_iter()
        .map(|(path, problem, hosts)| {
            Check::warn(
                "ssh cert",
                format!(
                    "{}: certificate {} {problem}",
                    contract::fold_hosts(&hosts),
                    path.display()
                ),
            )
        })
        .collect()
}

/// The SSH agent: reachable, and how many identities it holds.
///
/// No agent — or an empty agent — is not by itself a problem. The transport
/// falls back to key files — each alias's `IdentityFile`, else
/// `~/.ssh/id_ed25519`, `id_ecdsa` and `id_rsa` — loaded without a passphrase,
/// because no face can prompt for one. So an unset `SSH_AUTH_SOCK` or a
/// reachable agent holding no identities beside a default key that loads
/// without a passphrase is `ok`, and says which key logins will use: scoring
/// it `warn` gave every machine that logs in with an unencrypted key a
/// permanent exit 1 from `doctor`, a check that could never be made to pass
/// without loading an agent nothing needed. It stays `warn` when no default
/// key loads, since then only an `IdentityFile` this check does not read per
/// host can log in.
#[must_use]
pub fn ssh_agent() -> Check {
    let Some(sock) = env::var_os("SSH_AUTH_SOCK").filter(|s| !s.is_empty()) else {
        return agentless_check(&default_key_candidates());
    };
    if !Path::new(&sock).exists() {
        return Check::warn(
            "ssh-agent",
            format!(
                "SSH_AUTH_SOCK names {} and nothing listens there",
                sock.to_string_lossy()
            ),
        );
    }
    match Command::new("ssh-add").arg("-l").output() {
        Ok(out) => ssh_agent_from_output(&out, &default_key_candidates()),
        Err(e) => Check::warn("ssh-agent", format!("could not run ssh-add: {e}")),
    }
}

fn ssh_agent_from_output(out: &Output, candidates: &[PathBuf]) -> Check {
    if out.status.success() {
        let keys = String::from_utf8_lossy(&out.stdout).lines().count();
        return Check::ok("ssh-agent", format!("{keys} identity(ies) loaded"));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    if out.status.code() == Some(1)
        && stderr.trim().is_empty()
        && stdout.contains("The agent has no identities")
    {
        return empty_agent_check(candidates);
    }
    let detail = if !stderr.trim().is_empty() {
        stderr.trim().to_owned()
    } else if !stdout.trim().is_empty() {
        stdout.trim().to_owned()
    } else {
        format!("ssh-add exited with status {}", out.status)
    };
    Check::warn("ssh-agent", detail)
}

fn default_key_candidates() -> Vec<PathBuf> {
    paths::home()
        .map(|home| {
            ["id_ed25519", "id_ecdsa", "id_rsa"]
                .iter()
                .map(|name| home.join(".ssh").join(name))
                .collect()
        })
        .unwrap_or_default()
}

fn usable_default_key(candidates: &[PathBuf]) -> Option<&Path> {
    candidates
        .iter()
        .find(|path| path.is_file() && keys::load_secret_key(path, None).is_ok())
        .map(PathBuf::as_path)
}

/// The `ssh-agent` line when there is no agent: `ok` when one of `candidates`
/// loads without a passphrase, `warn` otherwise.
fn agentless_check(candidates: &[PathBuf]) -> Check {
    match usable_default_key(candidates) {
        Some(path) => Check::ok(
            "ssh-agent",
            format!(
                "SSH_AUTH_SOCK is not set; logins use {}, which needs no passphrase \
                 (an alias's own IdentityFile takes precedence)",
                path.display()
            ),
        ),
        None => Check::warn(
            "ssh-agent",
            "SSH_AUTH_SOCK is not set, and no ~/.ssh/id_ed25519, id_ecdsa or id_rsa loads without \
             a passphrase; spacedeck cannot prompt for one, so each host needs an unencrypted \
             IdentityFile in ~/.ssh/config or an agent",
        ),
    }
}

fn empty_agent_check(candidates: &[PathBuf]) -> Check {
    match usable_default_key(candidates) {
        Some(path) => Check::ok(
            "ssh-agent",
            format!(
                "reachable and holds no identity; logins use {}, which needs no passphrase \
                 (an alias's own IdentityFile takes precedence)",
                path.display()
            ),
        ),
        None => Check::warn(
            "ssh-agent",
            "reachable and holds no identity; `ssh-add` one before the first fan-out",
        ),
    }
}

/// `$HOME`'s filesystem type and device, from `/proc/mounts`, on Linux.
fn home_filesystem() -> Option<(String, String)> {
    let home = paths::home()?;
    let mounts = fs::read_to_string("/proc/mounts").ok()?;
    // The longest mount point that is a prefix of `$HOME` is the one it is on.
    let mut best: Option<(usize, String, String)> = None;
    for line in mounts.lines() {
        let mut fields = line.split_whitespace();
        let (Some(device), Some(point), Some(fstype)) =
            (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if home.starts_with(point) && best.as_ref().is_none_or(|b| point.len() > b.0) {
            best = Some((point.len(), fstype.to_owned(), device.to_owned()));
        }
    }
    best.map(|(_, fstype, device)| (fstype, device))
}

#[cfg(test)]
#[path = "doctor/tests.rs"]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests;
