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
    let mut checks = vec![state_check(), ssh_agent()];
    checks.extend(store_checks(config));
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
    let Some(dir) = crate::audit::AuditLog::default_path()
        .and_then(|p| p.parent().map(std::path::Path::to_path_buf))
    else {
        return Check::fail(
            "state",
            "no state directory: $HOME and $XDG_STATE_HOME are both unset",
        );
    };
    let writable = crate::statedir::create_private_dir(&dir).is_ok();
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

/// The trail, the counter, the ring, the ledger, the plans.
#[must_use]
pub fn store_checks(config: Option<&crate::Config>) -> Vec<Check> {
    let mut checks = Vec::new();
    if let Some(log) = crate::audit::AuditLog::discover() {
        let path = log.path().display().to_string();
        checks.push(match log.read(usize::MAX, &|_| true) {
            Ok(records) if records.is_empty() => {
                Check::ok("audit", format!("{path}: no record yet"))
            }
            Ok(records) => Check::ok("audit", format!("{path}: {} record(s)", records.len())),
            Err(e) => Check::warn("audit", format!("{path}: {e}")),
        });
    }
    if let Some(config) = config {
        checks.push(usage_check(config));
        checks.push(ring_check(config));
    }
    if let Some(ledger) = crate::ledger::Ledger::discover() {
        let lines = ledger
            .read(crate::ring::now_unix_ms(), crate::ledger::DEFAULT_DAYS)
            .map_or(0, |l| l.len());
        checks.push(Check::ok(
            "ledger",
            format!(
                "{}: {lines} job(s) seen ending in the last {} days",
                ledger.path().display(),
                crate::ledger::DEFAULT_DAYS
            ),
        ));
    }
    if let Some(store) = crate::plan::PlanStore::discover() {
        let pending = store
            .pending(crate::plan::now_secs())
            .map_or(0, |p| p.len());
        checks.push(Check::ok(
            "plans",
            format!(
                "{}: {pending} token(s) waiting to be confirmed",
                store.path().display()
            ),
        ));
    }
    checks
}

fn usage_check(config: &crate::Config) -> Check {
    match crate::usage::UsageCounter::if_enabled(&config.usage) {
        Some(counter) => {
            let path = counter.path().display().to_string();
            let detail = match counter.tally(30) {
                Ok(tally) => format!(
                    "{path}: counting; {} line(s) in the last 30 days",
                    tally.total
                ),
                Err(e) => format!("{path}: {e}"),
            };
            Check::ok("usage", detail)
        }
        None => Check::ok(
            "usage",
            "off; `[usage] enabled = true` counts which verbs are used",
        ),
    }
}

fn ring_check(config: &crate::Config) -> Check {
    let Some(ring) = crate::ring::Ring::discover(config.defaults.ring_samples) else {
        return Check::ok(
            "telemetry",
            "ring off (`defaults.ring_samples = 0`); `gpus --idle` and the trend column have \
             nothing to read",
        );
    };
    let files = std::fs::read_dir(ring.dir()).map_or(0, |dir| {
        dir.filter_map(Result::ok)
            .filter(|e| e.path().extension().is_some_and(|x| x == "jsonl"))
            .count()
    });
    let last = ring.read_summary().map_or_else(
        || "no sweep recorded".to_owned(),
        |s| {
            let age = crate::ring::now_unix_ms().saturating_sub(s.at) / 1000;
            format!("last sweep {age}s ago: {}", s.glyphs())
        },
    );
    Check::ok(
        "telemetry",
        format!(
            "{}: {files} host file(s), {} sample(s) kept each; {last}",
            ring.dir().display(),
            config.defaults.ring_samples
        ),
    )
}

/// The faces: what `serve` will find.
#[must_use]
pub fn faces_check() -> Check {
    if std::env::var("SPACEDECK_SERVE_TOKEN").is_ok_and(|t| !t.is_empty()) {
        Check::ok(
            "serve",
            "SPACEDECK_SERVE_TOKEN is set; `serve` will take it",
        )
    } else {
        Check::ok(
            "serve",
            "SPACEDECK_SERVE_TOKEN is not set; `serve` needs it or `--token`, `mcp --stdio` \
             needs neither",
        )
    }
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
        parts.push("no wake sender".to_owned());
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

/// The SSH agent: reachable, and how many identities it holds.
#[must_use]
pub fn ssh_agent() -> Check {
    let Some(sock) = std::env::var_os("SSH_AUTH_SOCK").filter(|s| !s.is_empty()) else {
        return Check::warn(
            "ssh-agent",
            "SSH_AUTH_SOCK is not set; every host will need a key file or a passphrase prompt, \
             and the MCP face cannot answer one",
        );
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
    use super::{host_check, Verdict};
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

    /// What is missing is named, because that is the part an operator can act
    /// on — and `python3` gets its own line, because without it this host
    /// cannot send a wake-on-LAN packet for any other.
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
        assert!(check.detail.contains("no wake sender"), "{}", check.detail);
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
}
