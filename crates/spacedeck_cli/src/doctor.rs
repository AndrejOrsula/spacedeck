//! `spacedeck doctor`: the machine explains itself, on one screen.
//!
//! chezmoi's `doctor` is the first thing its documentation says to run when a
//! machine misbehaves. This is spacedeck's: the configuration and whether it
//! parses, the state directory and whether `$HOME` is shared, the SSH
//! agent and the keys it holds, the audit trail, the usage counter, the
//! telemetry ring, the ledger, the plan store, the faces' token, and — unless
//! `--no-probe` — every host's capabilities, as the first-contact probe
//! measures them. `config check` covers the first two; this is the rest.
//!
//! Every line is a fact with a verdict: `ok`, `warn` or `fail`. The exit code
//! is the worst verdict, on the table `docs/automation.md` gives: 0, 1 or 3.
//! A `fail` is something spacedeck cannot work without on this machine; a
//! `warn` is something that will bite a particular verb.

use std::fmt::Write as _;

use clap::Args;
use serde::Serialize;
use spacedeck::capability::{HostCapabilities, JobSupport};
use spacedeck::contract::ExitCode;

/// Arguments for `doctor`.
#[derive(Debug, Args)]
pub struct DoctorArgs {
    /// Skip the per-host capability probe and report this machine only.
    ///
    /// Probing needs the hosts; this is what to use offline.
    #[arg(long)]
    no_probe: bool,
}

/// The verdict on one check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
enum Verdict {
    Ok,
    Warn,
    Fail,
}

/// One line of the report.
#[derive(Debug, Clone, Serialize)]
struct Check {
    /// What was checked.
    name: String,
    /// The verdict.
    verdict: Verdict,
    /// What was found.
    detail: String,
}

impl Check {
    fn new(verdict: Verdict, name: &str, detail: impl Into<String>) -> Self {
        Self {
            name: name.to_owned(),
            verdict,
            detail: detail.into(),
        }
    }

    fn ok(name: &str, detail: impl Into<String>) -> Self {
        Self::new(Verdict::Ok, name, detail)
    }

    fn warn(name: &str, detail: impl Into<String>) -> Self {
        Self::new(Verdict::Warn, name, detail)
    }

    fn fail(name: &str, detail: impl Into<String>) -> Self {
        Self::new(Verdict::Fail, name, detail)
    }
}

type Loaded = Result<(spacedeck::Config, spacedeck::Inventory), String>;

/// Runs every check and prints the report.
///
/// # Errors
///
/// Never for a finding — a finding is a line — and only when the report
/// itself cannot be rendered.
pub(crate) async fn run(cli: &crate::Cli, args: &DoctorArgs) -> Result<ExitCode, String> {
    let loaded = crate::load(cli);
    let mut checks = vec![config_check(cli, &loaded), state_check(), ssh_agent()];
    checks.extend(store_checks(&loaded));
    checks.push(faces_check());
    if args.no_probe {
        checks.push(Check::ok(
            "hosts",
            "not probed (`--no-probe`); `config check` or `doctor` without it measures them",
        ));
    } else if let Ok((config, inventory)) = &loaded {
        checks.extend(host_checks(config, inventory).await);
    }

    let worst = checks
        .iter()
        .map(|c| c.verdict)
        .max()
        .unwrap_or(Verdict::Ok);
    let code = match worst {
        Verdict::Ok => ExitCode::Success,
        Verdict::Warn => ExitCode::PartialFailure,
        Verdict::Fail => ExitCode::TotalFailure,
    };

    if cli.json {
        let body = serde_json::json!({
            "schema": spacedeck::contract::SCHEMA,
            "ok": worst == Verdict::Ok,
            "command": "doctor",
            "checks": checks,
            "summary": {
                "ok": checks.iter().filter(|c| c.verdict == Verdict::Ok).count(),
                "warn": checks.iter().filter(|c| c.verdict == Verdict::Warn).count(),
                "fail": checks.iter().filter(|c| c.verdict == Verdict::Fail).count(),
            },
        });
        println!("{body}");
    } else {
        for check in &checks {
            let verdict = match check.verdict {
                Verdict::Ok => "ok  ",
                Verdict::Warn => "warn",
                Verdict::Fail => "FAIL",
            };
            println!("{verdict}  {:<12} {}", check.name, check.detail);
        }
    }
    Ok(code)
}

/// The configuration: where, whether it parses, what it describes.
fn config_check(cli: &crate::Cli, loaded: &Loaded) -> Check {
    let path = crate::config_file::path(cli.config.as_deref()).map_or_else(
        |_| "(no home directory)".to_owned(),
        |p| p.display().to_string(),
    );
    match loaded {
        Ok((config, inventory)) => Check::ok(
            "config",
            format!(
                "{path}: {} host(s), {} group(s), {} sync profile(s)",
                inventory.hosts().len(),
                config.groups.len(),
                config.sync.len()
            ),
        ),
        Err(message) => {
            let first = message.lines().next().unwrap_or_default();
            Check::fail("config", format!("{path}: {first}"))
        }
    }
}

/// The state directory, and whether `$HOME` is shared.
fn state_check() -> Check {
    let Some(dir) = spacedeck::audit::AuditLog::default_path()
        .and_then(|p| p.parent().map(std::path::Path::to_path_buf))
    else {
        return Check::fail(
            "state",
            "no state directory: $HOME and $XDG_STATE_HOME are both unset",
        );
    };
    let writable = spacedeck::statedir::create_private_dir(&dir).is_ok();
    let mut detail = dir.display().to_string();
    if !writable {
        detail.push_str(": cannot be created or written");
    }
    if let Some((fstype, device)) = home_filesystem() {
        let _ = write!(detail, "; $HOME is {fstype} on {device}");
        if spacedeck::capability::looks_shared(Some(&fstype), Some(&device)) {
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
fn store_checks(loaded: &Loaded) -> Vec<Check> {
    let mut checks = Vec::new();
    if let Some(log) = spacedeck::audit::AuditLog::discover() {
        let path = log.path().display().to_string();
        checks.push(match log.read(usize::MAX, &|_| true) {
            Ok(records) if records.is_empty() => {
                Check::ok("audit", format!("{path}: no record yet"))
            }
            Ok(records) => Check::ok("audit", format!("{path}: {} record(s)", records.len())),
            Err(e) => Check::warn("audit", format!("{path}: {e}")),
        });
    }
    if let Ok((config, _)) = loaded {
        checks.push(usage_check(config));
        checks.push(ring_check(config));
    }
    if let Some(ledger) = spacedeck::ledger::Ledger::discover() {
        let lines = ledger
            .read(spacedeck::ring::now_unix_ms(), 30)
            .map_or(0, |l| l.len());
        checks.push(Check::ok(
            "ledger",
            format!(
                "{}: {lines} job(s) seen ending in the last 30 days",
                ledger.path().display()
            ),
        ));
    }
    if let Some(store) = spacedeck::plan::PlanStore::discover() {
        let pending = store
            .pending(spacedeck::plan::now_secs())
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

fn usage_check(config: &spacedeck::Config) -> Check {
    match spacedeck::usage::UsageCounter::if_enabled(&config.usage) {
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

fn ring_check(config: &spacedeck::Config) -> Check {
    let Some(ring) = spacedeck::ring::Ring::discover(config.defaults.ring_samples) else {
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
            let age = spacedeck::ring::now_unix_ms().saturating_sub(s.at) / 1000;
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
fn faces_check() -> Check {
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

/// The hosts, as measured by the first-contact probe.
async fn host_checks(config: &spacedeck::Config, inventory: &spacedeck::Inventory) -> Vec<Check> {
    let hosts: Vec<spacedeck::Host> = inventory
        .hosts()
        .iter()
        .filter(|h| !h.is_no_exec())
        .cloned()
        .collect();
    let transport = crate::transport(config, false);
    spacedeck::capability::probe_all(&transport, &hosts, config.defaults.max_concurrent)
        .await
        .iter()
        .map(host_check)
        .collect()
}

/// One host's line: what it lacks, or `ok`.
fn host_check(host: &HostCapabilities) -> Check {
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
fn ssh_agent() -> Check {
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
    use spacedeck::capability::{Capabilities, HostCapabilities, JobSupport};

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
