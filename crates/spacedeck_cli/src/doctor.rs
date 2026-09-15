//! `spacedeck doctor`: the machine explains itself, on one screen.
//!
//! The checks are the core's (`spacedeck::doctor`), because an agent asking
//! why a fleet cannot run jobs wants the same answers an operator does and the
//! two must not be two reports of one machine. What is here is this
//! face's own: where its configuration came from, and how a report is printed.
//!
//! Every line is a fact with a verdict: `ok`, `warn` or `fail`. The exit code
//! is the worst verdict, on the table `docs/automation.md` gives: 0, 1 or 3.

use clap::Args;
use spacedeck::contract::ExitCode;
use spacedeck::doctor::{Check, Verdict};

use crate::error::CliError;

/// Arguments for `doctor`.
#[derive(Debug, Args)]
pub struct DoctorArgs {
    /// Skip the per-host capability probe and report this machine only.
    ///
    /// Probing needs the hosts; this is what to use offline.
    #[arg(long)]
    no_probe: bool,
}

type Loaded = Result<(spacedeck::Config, spacedeck::Inventory), CliError>;

/// Runs every check and prints the report.
///
/// # Errors
///
/// Never for a finding — a finding is a line — and only when the report
/// itself cannot be rendered.
pub(crate) async fn run(cli: &crate::Cli, args: &DoctorArgs) -> Result<ExitCode, CliError> {
    let loaded = crate::load(cli);
    let config = loaded.as_ref().ok().map(|(config, _)| config);
    let mut checks = vec![config_check(cli, &loaded)];
    checks.extend(spacedeck::doctor::local_checks(config));
    if args.no_probe {
        checks.push(Check::ok(
            "hosts",
            "not probed (`--no-probe`); `config check` or `doctor` without it measures them",
        ));
    } else if let Ok((config, inventory)) = &loaded {
        let hosts: Vec<spacedeck::Host> = inventory
            .hosts()
            .iter()
            .filter(|h| !h.is_no_exec())
            .cloned()
            .collect();
        let transport = crate::transport(config, false);
        checks.extend(
            spacedeck::doctor::host_checks(&transport, &hosts, config.defaults.max_concurrent)
                .await,
        );
    }

    let worst = spacedeck::doctor::worst(&checks);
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
    Ok(worst.exit_code())
}

/// The configuration: where, whether it parses, what it describes.
///
/// This face's own, because "where the configuration came from" is a
/// different sentence for a command line with `--config` than for a server
/// that was handed one.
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
        // No inventory yet is the first-run state, not a broken machine: a
        // warning, with the command that makes one. `doctor` is the verb a
        // newcomer runs to find out what is missing, and scoring the absence
        // as `fail` gave it exit 3 — the code 04 reserves for work that
        // started and failed everywhere — while every other check on the
        // screen still answered. A file that exists and does not parse stays
        // `fail`: nothing that needs the inventory can work with it.
        Err(error) if error.code == Some(spacedeck::contract::ErrorCode::NotFound) => {
            let config_flag = cli
                .config
                .as_ref()
                .map(|p| format!(" --config {}", p.display()))
                .unwrap_or_default();
            Check::warn(
                "config",
                format!(
                    "{path}: no inventory yet; `spacedeck{config_flag} config init` proposes \
                     one from ~/.ssh/config"
                ),
            )
        }
        Err(error) => {
            let first = error.message.lines().next().unwrap_or_default();
            Check::fail("config", format!("{path}: {first}"))
        }
    }
}
