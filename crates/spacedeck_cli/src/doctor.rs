//! CLI adapter for the shared doctor checks and report.
//!
//! This layer adds the CLI configuration path and text or JSON output. Each
//! check is `ok`, `warn` or `fail`; the exit code reflects the worst verdict
//! (0, 1 or 3; see `docs/automation.md`).

use clap::Args;
use spacedeck::contract::ExitCode;
use spacedeck::doctor::{Check, Verdict};

use crate::config_file;
use crate::error::CliError;
use spacedeck::contract::ErrorCode;
use spacedeck::hostset::Usage;
use spacedeck::{contract, doctor, hostset};

/// Arguments for `doctor`.
#[derive(Debug, Args)]
pub struct DoctorArgs {
    /// Skip host probes and check this machine only.
    #[arg(long, conflicts_with_all = ["on", "set"])]
    no_probe: bool,
    /// Host-set expression to probe (defaults to every eligible host).
    #[arg(long, value_name = "SET")]
    on: Option<String>,
    /// Host set as the first word instead of `--on`.
    #[arg(value_name = "SET", conflicts_with = "on")]
    set: Option<String>,
}

type Loaded = Result<(spacedeck::Config, spacedeck::Inventory), CliError>;

/// Runs every check and prints the report.
///
/// # Errors
///
/// Only if the report cannot be rendered; findings appear in the report.
pub(crate) async fn run(cli: &crate::Cli, args: &DoctorArgs) -> Result<ExitCode, CliError> {
    let loaded = crate::load(cli);
    let selected_hosts = if args.no_probe {
        None
    } else if let Ok((config, inventory)) = &loaded {
        let hosts = match args.set.as_deref().or(args.on.as_deref()) {
            Some(expression) => {
                crate::resolved_hosts(cli, expression, inventory, config, Usage::Exec)?
            }
            None => hostset::default_exec_hosts(inventory, &config.limits)?,
        };
        Some(hosts)
    } else {
        None
    };
    let config = loaded.as_ref().ok().map(|(config, _)| config);
    let mut checks = vec![config_check(cli, &loaded)];
    let stores = doctor::LocalStores::discover(config);
    checks.extend(doctor::local_checks_for_hosts(
        config,
        &stores,
        selected_hosts.as_deref(),
    ));
    if args.no_probe {
        checks.push(Check::ok(
            "hosts",
            "not probed (`--no-probe`); `config check` or `doctor` without it measures them",
        ));
    } else if let (Ok((config, _)), Some(hosts)) = (&loaded, &selected_hosts) {
        let transport = crate::transport(config, false);
        checks.extend(doctor::host_checks(&transport, hosts, config.defaults.max_concurrent).await);
    }

    let worst = doctor::worst(&checks);
    if cli.json {
        let body = serde_json::json!({
            "schema": contract::SCHEMA,
            "ok": worst == Verdict::Ok,
            "command": "doctor",
            "checks": checks,
            "summary": {
                "ok": checks.iter().filter(|c| c.verdict == Verdict::Ok).count(),
                "warn": checks.iter().filter(|c| c.verdict == Verdict::Warn).count(),
                "fail": checks.iter().filter(|c| c.verdict == Verdict::Fail).count(),
            },
        });
        outln!("{body}");
    } else {
        for check in &checks {
            let verdict = match check.verdict {
                Verdict::Ok => "ok  ",
                Verdict::Warn => "warn",
                Verdict::Fail => "FAIL",
            };
            outln!("{verdict}  {:<12} {}", check.name, check.detail);
        }
    }
    Ok(worst.exit_code())
}

/// Describe the CLI configuration path, parse result and inventory size.
fn config_check(cli: &crate::Cli, loaded: &Loaded) -> Check {
    let path = config_file::path(cli.config.as_deref()).map_or_else(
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
        Err(error) if error.code == Some(ErrorCode::NotFound) => {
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
