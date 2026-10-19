//! What a machine can say about itself, checked (`spacedeck doctor`).
//!
//! chezmoi's `doctor` is the first thing its documentation says to run when a
//! machine misbehaves. This is the set of facts spacedeck's answers with: the
//! state directory and whether `$HOME` is shared, the SSH agent and
//! the keys it holds, the audit trail, the usage counter, the telemetry ring,
//! the ledger, the plan store, the faces' token, and every host's capabilities
//! as the first-contact probe measures them.
//!
//! The checks live here rather than in the command line because they are not
//! the command line's: an agent asking "why can this fleet not run jobs" wants
//! the same answers an operator does, and the two must not be two different
//! reports of one machine. What stays with each face is the rendering,
//! and the one check a face has to make for itself — where its configuration
//! came from.
//!
//! Every line is a fact with a verdict: `ok`, `warn` or `fail`. A `fail` is
//! something spacedeck cannot work without on this machine; a `warn` is
//! something that will bite a particular verb.

use std::fmt::Write as _;

use serde::Serialize;

use crate::capability::{HostCapabilities, JobSupport};
use crate::contract::ExitCode;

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
    pub audit: Option<crate::audit::AuditLog>,
    /// The usage counter, when counting is enabled for this face.
    pub usage: Option<crate::usage::UsageCounter>,
    /// The telemetry ring selected by this face.
    pub ring: Option<crate::ring::Ring>,
    /// The observed-job ledger selected by this face.
    pub ledger: Option<crate::ledger::Ledger>,
    /// The pending-plan store selected by this face.
    pub plans: Option<crate::plan::PlanStore>,
}

impl LocalStores {
    /// Discovers the conventional stores for a local command line caller.
    #[must_use]
    pub fn discover(config: Option<&crate::Config>) -> Self {
        Self {
            audit: crate::audit::AuditLog::discover(),
            usage: config.and_then(|config| {
                config
                    .usage
                    .enabled
                    .then(crate::usage::UsageCounter::discover)
                    .flatten()
            }),
            ring: config
                .and_then(|config| crate::ring::Ring::discover(config.defaults.ring_samples)),
            ledger: crate::ledger::Ledger::discover(),
            plans: crate::plan::PlanStore::discover(),
        }
    }

    fn state_dir(&self) -> Option<std::path::PathBuf> {
        self.audit
            .as_ref()
            .and_then(|store| store.path().parent().map(std::path::Path::to_path_buf))
            .or_else(|| {
                self.usage
                    .as_ref()
                    .and_then(|store| store.path().parent().map(std::path::Path::to_path_buf))
            })
            .or_else(|| {
                self.ledger
                    .as_ref()
                    .and_then(|store| store.path().parent().map(std::path::Path::to_path_buf))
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

impl std::fmt::Display for Verdict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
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
    let mut checks = vec![state_check_for(stores), ssh_agent()];
    checks.extend(ssh_include_checks(&crate::ssh::user_config_path()));
    checks.extend(store_checks_from(config, stores));
    checks.push(faces_check());
    checks
}

/// Every host's line, as the first-contact probe measures it.
#[must_use]
pub async fn host_checks(
    transport: &dyn crate::transport::Transport,
    hosts: &[crate::Host],
    max_concurrent: usize,
) -> Vec<Check> {
    crate::capability::probe_all(transport, hosts, max_concurrent)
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
    let writable = crate::statedir::create_private_dir(&dir).is_ok() && can_write_into(&dir);
    let mut detail = dir.display().to_string();
    if !writable {
        detail.push_str(": cannot be created or written");
    }
    if let Some((fstype, device)) = home_filesystem() {
        let _ = write!(detail, "; $HOME is {fstype} on {device}");
        if crate::capability::looks_shared(Some(&fstype), Some(&device)) {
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
fn can_write_into(dir: &std::path::Path) -> bool {
    /// So two probes in one process cannot pick the same name.
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    const ATTEMPTS: usize = 4;

    for _ in 0..ATTEMPTS {
        let unique = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let probe = dir.join(format!(
            ".spacedeck-doctor-probe.{}.{unique}",
            std::process::id()
        ));
        let mut options = std::fs::OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;

            options.mode(0o600);
        }
        match options.open(&probe) {
            Ok(file) => {
                drop(file);
                return std::fs::remove_file(&probe).is_ok();
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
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
        let path = log.path().display().to_string();
        checks.push(match log.count(&|_| true) {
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
        });
    }
    if let Some(config) = config {
        checks.push(usage_check(config, stores.usage.as_ref()));
        checks.push(ring_check(config, stores.ring.as_ref()));
    }
    if let Some(ledger) = stores.ledger.as_ref() {
        let path = ledger.path().display().to_string();
        checks.push(match ledger.read_counted(
            crate::ring::now_unix_ms(),
            crate::ledger::DEFAULT_DAYS,
        ) {
            Ok(read) if read.skipped > 0 => Check::warn(
                "ledger",
                format!(
                    "{path}: {} job(s) seen ending in the last {} days; {} malformed or unsupported line(s)",
                    read.entries.len(),
                    crate::ledger::DEFAULT_DAYS,
                    read.skipped
                ),
            ),
            Ok(read) => Check::ok(
                "ledger",
                format!(
                    "{path}: {} job(s) seen ending in the last {} days",
                    read.entries.len(),
                    crate::ledger::DEFAULT_DAYS
                ),
            ),
            Err(error) => Check::warn("ledger", format!("{path}: {error}")),
        });
    }
    if let Some(store) = stores.plans.as_ref() {
        checks.push(match store.pending(crate::plan::now_secs()) {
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
        });
    }
    checks
}

fn usage_check(config: &crate::Config, counter: Option<&crate::usage::UsageCounter>) -> Check {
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

fn ring_check(config: &crate::Config, ring: Option<&crate::ring::Ring>) -> Check {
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
            let age = crate::ring::now_unix_ms().saturating_sub(summary.at) / 1000;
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
    faces_check_for(std::env::var("SPACEDECK_SERVE_TOKEN").is_ok_and(|t| !t.is_empty()))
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
pub fn telemetry_deadline_check(
    defaults: &crate::inventory::Defaults,
    jumped_hosts: &[String],
) -> Option<Check> {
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
                crate::telemetry::display_duration(deadline),
                crate::telemetry::display_duration(floor),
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
/// be followed, with the reason.
///
/// The transport loads that file strictly and refuses every host while any
/// include is unreadable, so this is exactly the kind of thing `doctor`
/// exists to name: every `ping` failed with "SSH configuration is unresolved"
/// while `doctor` said nothing. The file is read leniently here so one bad
/// include is reported without hiding the others. A missing or unreadable
/// root file is not reported: no configuration is a normal state.
#[must_use]
pub fn ssh_include_checks(path: &std::path::Path) -> Vec<Check> {
    let Ok(config) = crate::ssh::SshConfigFile::load_lenient(path) else {
        return Vec::new();
    };
    config
        .diagnostics()
        .iter()
        .filter_map(|diagnostic| match diagnostic {
            crate::ssh::SshConfigDiagnostic::Include(error) => Some(Check::warn(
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

/// The SSH agent: reachable, and how many identities it holds.
///
/// No agent is not by itself a problem. The transport falls back to key files
/// — each alias's `IdentityFile`, else `~/.ssh/id_ed25519`, `id_ecdsa` and
/// `id_rsa` — loaded without a passphrase, because no face can prompt for one.
/// So an unset `SSH_AUTH_SOCK` beside a default key that loads without one is
/// `ok`, and says which key logins will use: scoring it `warn` gave every
/// machine that logs in with an unencrypted key a permanent exit 1 from
/// `doctor`, a check that could never be made to pass without adding an agent
/// nothing needed. It stays `warn` when no default key loads, since then only
/// an `IdentityFile` this check does not read per host can log in.
#[must_use]
pub fn ssh_agent() -> Check {
    let Some(sock) = std::env::var_os("SSH_AUTH_SOCK").filter(|s| !s.is_empty()) else {
        let home = std::env::var_os("HOME").map(std::path::PathBuf::from);
        let candidates: Vec<std::path::PathBuf> = home
            .map(|home| {
                ["id_ed25519", "id_ecdsa", "id_rsa"]
                    .iter()
                    .map(|name| home.join(".ssh").join(name))
                    .collect()
            })
            .unwrap_or_default();
        return agentless_check(&candidates);
    };
    if !std::path::Path::new(&sock).exists() {
        return Check::warn(
            "ssh-agent",
            format!(
                "SSH_AUTH_SOCK names {} and nothing listens there",
                sock.to_string_lossy()
            ),
        );
    }
    match std::process::Command::new("ssh-add").arg("-l").output() {
        Ok(out) if out.status.success() => {
            let keys = String::from_utf8_lossy(&out.stdout).lines().count();
            Check::ok("ssh-agent", format!("{keys} identity(ies) loaded"))
        }
        Ok(out) if out.status.code() == Some(1) => Check::warn(
            "ssh-agent",
            "reachable and holds no identity; `ssh-add` one before the first fan-out",
        ),
        Ok(out) => Check::warn(
            "ssh-agent",
            String::from_utf8_lossy(&out.stderr).trim().to_owned(),
        ),
        Err(e) => Check::warn("ssh-agent", format!("could not run ssh-add: {e}")),
    }
}

/// The `ssh-agent` line when there is no agent: `ok` when one of `candidates`
/// loads without a passphrase, `warn` otherwise.
fn agentless_check(candidates: &[std::path::PathBuf]) -> Check {
    let usable = candidates
        .iter()
        .find(|path| path.is_file() && russh::keys::load_secret_key(path, None).is_ok());
    match usable {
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

/// `$HOME`'s filesystem type and device, from `/proc/mounts`, on Linux.
fn home_filesystem() -> Option<(String, String)> {
    let home = std::path::PathBuf::from(std::env::var_os("HOME")?);
    let mounts = std::fs::read_to_string("/proc/mounts").ok()?;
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
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::{
        LocalStores, Verdict, agentless_check, host_check, local_checks_with_stores,
        ssh_include_checks,
    };

    /// An include that cannot be followed is a named `warn`; a good one and a
    /// missing root file are silent.
    #[test]
    fn an_unreadable_ssh_include_is_a_warning_with_its_reason() {
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-doctor-inc-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("good")).unwrap();
        std::fs::write(dir.join("good/a"), "Host a\n").unwrap();
        let root = dir.join("config");
        std::fs::write(&root, "Include good/*\nInclude nothere\n").unwrap();
        let checks = ssh_include_checks(&root);
        assert_eq!(checks.len(), 1, "{checks:?}");
        assert_eq!(checks[0].verdict, Verdict::Warn);
        assert!(checks[0].detail.contains("nothere"), "{}", checks[0].detail);

        std::fs::write(&root, "Include good/*\n").unwrap();
        assert!(ssh_include_checks(&root).is_empty());
        assert!(ssh_include_checks(&dir.join("absent")).is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Without an agent, a default key that loads without a passphrase is a
    /// working login, so the line is `ok` and names the key; no such key is
    /// still `warn`.
    #[test]
    fn no_agent_with_an_unencrypted_key_is_ok_and_names_the_key() {
        use russh::keys::ssh_key::{LineEnding, PrivateKey, private::Ed25519Keypair};

        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-doctor-key-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let key = PrivateKey::from(Ed25519Keypair::from_seed(&[7; 32]));
        let path = dir.join("id_ed25519");
        std::fs::write(&path, key.to_openssh(LineEnding::LF).unwrap().as_bytes()).unwrap();
        let garbage = dir.join("id_rsa");
        std::fs::write(&garbage, "not a key").unwrap();

        let check = agentless_check(&[dir.join("id_missing"), garbage.clone(), path.clone()]);
        assert_eq!(check.verdict, Verdict::Ok, "{}", check.detail);
        assert!(check.detail.contains("id_ed25519"), "{}", check.detail);

        let check = agentless_check(&[garbage, dir.join("id_missing")]);
        assert_eq!(check.verdict, Verdict::Warn, "{}", check.detail);
        assert!(
            !check.detail.contains("passphrase prompt"),
            "{}",
            check.detail
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
    use crate::capability::{Capabilities, HostCapabilities, JobSupport};

    fn probed(
        jobs: Option<JobSupport>,
        tools: &[(&str, bool)],
        warnings: &[&str],
    ) -> HostCapabilities {
        let mut capabilities = Capabilities {
            uname: "Linux aarch64".to_owned(),
            ..Capabilities::default()
        };
        for (tool, present) in tools {
            capabilities.tools.insert((*tool).to_owned(), *present);
        }
        HostCapabilities {
            host: "queue1".to_owned(),
            capabilities: Some(capabilities),
            jobs,
            warnings: warnings.iter().map(|w| (*w).to_owned()).collect(),
            error: None,
        }
    }

    /// A host that answered, can carry jobs and warned about nothing is the
    /// only shape that reads as `ok`.
    #[test]
    fn a_healthy_host_is_the_only_one_that_passes() {
        let check = host_check(&probed(Some(JobSupport::Supported), &[], &[]));
        assert_eq!(check.verdict, Verdict::Ok);
        assert!(check.detail.contains("Linux aarch64"), "{}", check.detail);
        assert!(check.detail.contains("jobs: ok"), "{}", check.detail);
    }

    /// Degraded job support is a warning rather than a pass: it means the
    /// supervisor cannot be told when the payload started, which is a trade an
    /// operator has to accept knowingly (`--allow-degraded`).
    #[test]
    fn degraded_job_support_is_a_warning_and_says_so() {
        let check = host_check(&probed(Some(JobSupport::Degraded), &[], &[]));
        assert_eq!(check.verdict, Verdict::Warn);
        assert!(check.detail.contains("jobs: degraded"), "{}", check.detail);
    }

    #[test]
    fn missing_machine_id_is_reported_as_unsupported_by_doctor() {
        let capabilities = Capabilities::parse(
            "uname=Linux x86_64\nsetsid=yes\nsetsid_wait=yes\nbase64=-d\nproc=yes\nmachine_id=\n",
        );
        let warnings = capabilities.warnings();
        let check = host_check(&HostCapabilities {
            host: "nameless".to_owned(),
            jobs: Some(capabilities.job_support()),
            warnings,
            capabilities: Some(capabilities),
            error: None,
        });
        assert_eq!(check.verdict, Verdict::Warn, "{}", check.detail);
        assert!(
            check.detail.contains("jobs: unsupported"),
            "{}",
            check.detail
        );
    }

    /// What is missing is named, because that is the part an operator can act
    /// on — and `python3` gets its own clause naming what breaks, because
    /// without it the job liveness probe answers `unknown` on every poll and
    /// this host cannot send a wake-on-LAN packet for any other.
    ///
    /// The verdict stays `ok`: a host that can carry jobs and warned about
    /// nothing is healthy for what `doctor` is asked about, and a missing
    /// `chezmoi` is a fact about that host rather than a fault in this one.
    /// The detail is where an operator reads it.
    #[test]
    fn missing_tools_are_named_and_python3_is_named_twice() {
        let check = host_check(&probed(
            Some(JobSupport::Supported),
            &[("rsync", false), ("python3", false), ("git", true)],
            &[],
        ));
        assert_eq!(check.verdict, Verdict::Ok);
        assert!(
            check.detail.contains("lacks rsync, python3"),
            "{}",
            check.detail
        );
        assert!(
            check
                .detail
                .contains("no python3: job liveness cannot resolve, no wake sender"),
            "{}",
            check.detail
        );
        assert!(
            !check.detail.contains("git"),
            "a tool that is there is not news"
        );

        // A probe warning is what turns the same host into a `warn`.
        let warned = host_check(&probed(
            Some(JobSupport::Supported),
            &[("rsync", false)],
            &["$HOME is on NFS"],
        ));
        assert_eq!(warned.verdict, Verdict::Warn);
    }

    /// A host that did not answer carries the reason it did not, rather than a
    /// blank line that reads like a healthy machine with nothing to say.
    #[test]
    fn an_unreachable_host_carries_the_reason() {
        let unreachable = HostCapabilities {
            host: "nova".to_owned(),
            capabilities: None,
            jobs: None,
            warnings: Vec::new(),
            error: Some("connection refused".to_owned()),
        };
        let check = host_check(&unreachable);
        assert_eq!(check.verdict, Verdict::Warn);
        assert_eq!(check.detail, "connection refused");
        assert_eq!(check.name, "host nova");
    }

    /// An existing directory the process cannot write into is not a usable
    /// state directory, even though "creating" it succeeds.
    #[cfg(unix)]
    #[test]
    fn an_existing_read_only_state_directory_is_not_writable() {
        use std::os::unix::fs::PermissionsExt as _;

        if rustix::process::geteuid().is_root() {
            eprintln!(
                "skipped: running as root, which writes through mode 0500, so a read-only \
                 directory cannot be observed"
            );
            return;
        }
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-doctor-readonly-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o500)).unwrap();
        let stores = LocalStores {
            plans: Some(crate::plan::PlanStore::at(&dir)),
            ..LocalStores::default()
        };
        let check = super::state_check_for(&stores);
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(check.verdict, Verdict::Fail, "{check:?}");
        assert!(
            check.detail.contains("cannot be created or written"),
            "{check:?}"
        );
        // The probe leaves nothing behind in a directory it could write.
        let check = super::state_check_for(&stores);
        assert_eq!(check.verdict, Verdict::Ok, "{check:?}");
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn injected_state_is_the_state_doctor_inspects() {
        let dir = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-doctor-stores-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::Config::default();
        let stores = LocalStores {
            audit: Some(crate::audit::AuditLog::at(dir.join("audit.jsonl"))),
            usage: None,
            ring: Some(crate::ring::Ring::at(dir.join("telemetry"), 4)),
            ledger: Some(crate::ledger::Ledger::at(dir.join("ledger.jsonl"))),
            plans: Some(crate::plan::PlanStore::at(dir.join("plans"))),
        };
        let checks = local_checks_with_stores(Some(&config), &stores);
        let state = checks
            .iter()
            .find(|check| check.name == "state")
            .expect("state check");
        assert!(
            state.detail.starts_with(&dir.display().to_string()),
            "{state:?}"
        );
        let audit = checks
            .iter()
            .find(|check| check.name == "audit")
            .expect("audit check");
        assert!(
            audit.detail.starts_with(&dir.display().to_string()),
            "{audit:?}"
        );
        let ledger = checks
            .iter()
            .find(|check| check.name == "ledger")
            .expect("ledger check");
        assert!(
            ledger.detail.starts_with(&dir.display().to_string()),
            "{ledger:?}"
        );
        let plans = checks
            .iter()
            .find(|check| check.name == "plans")
            .expect("plans check");
        assert!(
            plans.detail.starts_with(&dir.display().to_string()),
            "{plans:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn defaults(connect: u64, handshake: u64, telemetry: u64) -> crate::inventory::Defaults {
        crate::inventory::Defaults {
            connect_timeout: std::time::Duration::from_secs(connect),
            handshake_timeout: std::time::Duration::from_secs(handshake),
            telemetry_timeout: std::time::Duration::from_secs(telemetry),
            ..crate::inventory::Defaults::default()
        }
    }

    #[test]
    fn the_default_telemetry_deadline_fits_a_direct_connection() {
        let defaults = crate::inventory::Defaults::default();
        assert!(super::telemetry_deadline_check(&defaults, &[]).is_none());
        // Nor a jumped one: the default is documented as never warning, with
        // the floor at twice the dial and key exchange.
        let jumped = ["gpu1".to_owned()];
        assert!(super::telemetry_deadline_check(&defaults, &jumped).is_none());
    }

    #[test]
    fn a_telemetry_deadline_below_one_connection_is_a_warning() {
        let check = super::telemetry_deadline_check(&defaults(15, 10, 20), &[])
            .expect("20s cannot hold a 25s connection");
        assert_eq!(check.verdict, Verdict::Warn);
        assert_eq!(check.name, "telemetry_timeout");
        assert!(check.detail.contains("20s"), "{check:?}");
        assert!(check.detail.contains("25s"), "{check:?}");
    }

    #[test]
    fn a_zero_telemetry_deadline_is_unbounded_and_never_too_short() {
        let jumped = ["gpu1".to_owned()];
        assert!(super::telemetry_deadline_check(&defaults(15, 10, 0), &jumped).is_none());
    }

    #[test]
    fn a_jump_host_doubles_the_connection_the_deadline_must_hold() {
        let jumped = ["gpu1".to_owned(), "gpu2".to_owned()];
        let check = super::telemetry_deadline_check(&defaults(15, 10, 30), &jumped)
            .expect("30s cannot hold two 25s connections");
        assert_eq!(check.verdict, Verdict::Warn);
        assert!(check.detail.contains("50s"), "{check:?}");
        assert!(check.detail.contains("gpu1, gpu2"), "{check:?}");
        assert!(super::telemetry_deadline_check(&defaults(15, 10, 50), &jumped).is_none());
    }

    #[test]
    fn the_serve_line_says_a_different_token_flag_is_refused() {
        let set = super::faces_check_for(true);
        assert!(set.detail.contains("`serve` will take it"), "{set:?}");
        assert!(set.detail.contains("different `--token`"), "{set:?}");
        assert!(set.detail.contains("refused"), "{set:?}");
        let unset = super::faces_check_for(false);
        assert!(unset.detail.contains("is not set"), "{unset:?}");
    }
}
