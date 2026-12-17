#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::{Duration, HostKeyPolicy};
use crate::job_cmds::CancelArgs;
use std::{fs, process};

/// First-run guidance precedes the native command listing, which remains
/// generated from the parser tree.
#[test]
fn root_help_puts_a_single_host_path_before_the_command_list() {
    use clap::CommandFactory as _;

    let help = crate::Cli::command().render_help().to_string();
    let first_run = help.find("First host").expect("first-run guidance");
    let usage = help.find("Usage:").expect("native usage");
    let commands = help.find("Commands:").expect("native command list");
    assert!(first_run < usage && usage < commands, "{help}");
    assert!(help.contains("config init --write"), "{help}");
    assert!(help.contains("ping lab --accept-new"), "{help}");
    assert!(help.contains("run lab -- uptime"), "{help}");
    assert!(help.contains("--json"), "{help}");
    assert!(help.contains("completions"), "{help}");
}

/// The `--json` failure envelope carries `retryable` exactly as the error
/// recorded it, and omits the key when the failure did not say.
#[test]
fn the_json_failure_envelope_carries_retryability_as_recorded() {
    use super::error::CliError;
    use spacedeck::contract::ErrorCode;
    let base = || {
        CliError::total_failure("edge is down".to_owned())
            .with_code(ErrorCode::Unreachable)
            .with_host("edge".to_owned())
    };

    for retryable in [true, false] {
        let body = super::json_failure("status", &base().with_retryable(retryable));
        assert_eq!(body["ok"], false);
        assert_eq!(body["command"], "status");
        assert_eq!(body["error"], "edge is down");
        assert_eq!(body["code"], "unreachable");
        assert_eq!(body["host"], "edge");
        assert_eq!(body["retryable"], retryable);
    }

    let body = super::json_failure("status", &base());
    assert!(body.get("retryable").is_none(), "{body}");
}

/// A secret given two ways is resolved only when both agree, and a
/// refusal never repeats either value.
#[test]
fn a_secret_given_by_environment_and_flag_resolves_only_when_they_agree() {
    use spacedeck::contract::ExitCode;
    let resolve = |env: Option<&str>, flag: Option<&str>| {
        super::resolve_secret(
            "SPACEDECK_SERVE_TOKEN",
            env.map(str::to_owned),
            "--token",
            flag,
        )
    };

    assert_eq!(resolve(None, None).unwrap(), None);
    assert_eq!(resolve(Some(""), None).unwrap(), None);
    assert_eq!(resolve(Some("env"), None).unwrap().as_deref(), Some("env"));
    assert_eq!(
        resolve(None, Some("flag")).unwrap().as_deref(),
        Some("flag")
    );
    // An empty variable is unset, so it neither wins nor conflicts.
    assert_eq!(
        resolve(Some(""), Some("flag")).unwrap().as_deref(),
        Some("flag")
    );
    assert_eq!(
        resolve(Some("same"), Some("same")).unwrap().as_deref(),
        Some("same")
    );

    let error = resolve(Some("ENV-SECRET"), Some("FLAG-SECRET")).unwrap_err();
    assert_eq!(error.exit, ExitCode::Usage, "{error:?}");
    assert!(error.message.contains("SPACEDECK_SERVE_TOKEN"), "{error:?}");
    assert!(error.message.contains("--token"), "{error:?}");
    assert!(error.message.contains("differ"), "{error:?}");
    assert!(!error.message.contains("ENV-SECRET"), "{error:?}");
    assert!(!error.message.contains("FLAG-SECRET"), "{error:?}");
}

/// A `ping` row is sorted on whether the probe ran, as a `run` row
/// is, and `retryable` stays data on the row.
#[test]
fn a_ping_row_is_sorted_on_whether_the_probe_ran_not_on_retryable() {
    use spacedeck::contract::HostStatus;
    use spacedeck::ops::{FleetErrorKind, PingReport};
    let failed = |ran: bool, retryable: bool| PingReport {
        host: "h".to_owned(),
        ok: false,
        ran,
        elapsed_ms: 7,
        kind: Some(FleetErrorKind::Transport),
        retryable: Some(retryable),
        error: Some("why".to_owned()),
    };

    // Authentication refused: not retryable, never ran — `unreachable`,
    // as `run` says of the same host (exit 3, not exit 1).
    let row = super::ping_row(failed(false, false));
    assert_eq!(row.status, HostStatus::Unreachable, "{row:?}");
    assert_eq!(row.retryable, Some(false), "{row:?}");
    assert_eq!(row.error.as_deref(), Some("why"), "{row:?}");
    assert_eq!(row.duration_ms, 7, "{row:?}");

    // Never reached, or no answer within the bound: retryable, never ran.
    let row = super::ping_row(failed(false, true));
    assert_eq!(row.status, HostStatus::Unreachable, "{row:?}");
    assert_eq!(row.retryable, Some(true), "{row:?}");

    // The probe ran and returned a failure: `failed`, whatever the
    // transport would say about a retry.
    for retryable in [false, true] {
        let row = super::ping_row(failed(true, retryable));
        assert_eq!(row.status, HostStatus::Failed, "{row:?}");
        assert_eq!(row.retryable, Some(retryable), "{row:?}");
    }

    let row = super::ping_row(PingReport {
        host: "h".to_owned(),
        ok: true,
        ran: true,
        elapsed_ms: u128::MAX,
        kind: None,
        retryable: None,
        error: None,
    });
    assert_eq!(row.status, HostStatus::Ok, "{row:?}");
    assert_eq!(row.exit, Some(0), "{row:?}");
    assert_eq!(row.retryable, None, "{row:?}");
    assert_eq!(row.duration_ms, u64::MAX, "{row:?}");
}

#[test]
fn inventory_creation_is_private_complete_and_never_overwrites() {
    use clap::Parser as _;
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-config-publication-{}", process::id()));
    fs::create_dir(&dir).unwrap();
    let path = dir.join("config.toml");
    let cli = super::Cli::parse_from([
        "spacedeck",
        "--config",
        path.to_str().unwrap(),
        "config",
        "check",
    ]);
    let original = "[hosts.original]\naddr = \"10.254.0.2\"\n";
    super::write_proposal(&cli, original).unwrap();
    assert_eq!(fs::read_to_string(&path).unwrap(), original);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    assert!(
        super::write_proposal(&cli, "replacement")
            .unwrap_err()
            .message
            .contains("already exists")
    );
    assert_eq!(fs::read_to_string(&path).unwrap(), original);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn inventory_creation_reports_persistence_failure_without_a_partial_file() {
    use clap::Parser as _;
    let dir = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-config-publication-failure-{}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let parent = dir.join("parent-file");
    fs::write(&parent, b"this is not a directory").unwrap();
    let path = parent.join("config.toml");
    let cli = super::Cli::parse_from([
        "spacedeck",
        "--config",
        path.to_str().unwrap(),
        "config",
        "check",
    ]);

    let error = super::write_proposal(&cli, "[hosts.h1]\naddr = \"h1\"\n").unwrap_err();
    assert!(error.message.contains("could not lock"), "{error}");
    assert!(
        !path.exists(),
        "a failed persistence attempt created a file"
    );
    fs::remove_dir_all(dir).unwrap();
}

fn cancel_args() -> CancelArgs {
    CancelArgs {
        id: None,
        manifest: None,
        gang: None,
        all_mine: false,
        on: "@all".to_owned(),
        grace: 3,
        plan: false,
    }
}

#[test]
fn a_duration_that_cannot_be_read_says_what_would_have_worked() {
    assert_eq!(
        super::parse_duration("30s").unwrap(),
        Duration::from_secs(30)
    );
    assert_eq!(
        super::parse_duration("500ms").unwrap(),
        Duration::from_millis(500)
    );
    let refusal = super::parse_duration("soon").unwrap_err();
    // Both halves matter: the input, so the person sees what was read, and
    // an example, so they do not have to find the syntax elsewhere.
    assert!(refusal.contains("\"soon\""), "{refusal}");
    assert!(refusal.contains("30s"), "{refusal}");
}

#[test]
fn a_prune_window_reads_days_and_falls_back_to_the_ordinary_syntax() {
    assert_eq!(
        super::parse_prune_window("7d").unwrap(),
        Duration::from_secs(7 * 86_400)
    );
    assert_eq!(
        super::parse_prune_window("90s").unwrap(),
        Duration::from_secs(90)
    );
    assert!(super::parse_prune_window("7 days").is_err());
}

#[test]
fn an_absurd_number_of_days_is_a_window_and_not_a_panic() {
    // `999999999999999d * 86_400` overflows a u64, which in a debug build
    // is a panic rather than a refusal — from a typo, on a verb whose
    // whole job is deleting old records.
    let window = super::parse_prune_window("999999999999999d").unwrap();
    assert_eq!(window, Duration::from_secs(u64::MAX));
}

#[test]
fn the_cancel_selector_names_the_narrowest_thing_that_was_asked_for() {
    // What the audit record and the refusal both quote. Clap guarantees
    // exactly one of these is set, so what is being pinned is the naming
    // and the order, which the sweep's warning text depends on.
    let mut args = cancel_args();
    args.all_mine = true;
    assert_eq!(super::cancel_selector(&args), "--all-mine");
    args.gang = Some("g-1".to_owned());
    assert_eq!(super::cancel_selector(&args), "--gang g-1");
    args.manifest = Some("m-1".to_owned());
    assert_eq!(super::cancel_selector(&args), "--manifest m-1");
    args.id = Some("sd-01M0".to_owned());
    assert_eq!(super::cancel_selector(&args), "sd-01M0");
}

#[test]
fn accept_new_is_the_only_thing_that_relaxes_the_host_key_policy() {
    // The flag's whole meaning is this mapping, and nothing tested it: the
    // six host-key tests in the core are about the wording of the refusal,
    // and the live one is `#[ignore]`d. A `--accept-new` that silently did
    // nothing would look exactly like a fleet whose keys are already on
    // file, which is the ordinary case on the machine that develops this.
    let (config, _) = spacedeck::Inventory::from_toml("[hosts.h1]\naddr = \"h1\"\n").unwrap();

    assert_eq!(
        super::transport(&config, false).ssh().host_key_policy(),
        HostKeyPolicy::Strict,
        "the default must refuse a host nobody has connected to"
    );
    assert_eq!(
        super::transport(&config, true).ssh().host_key_policy(),
        HostKeyPolicy::AcceptNew
    );
}

#[test]
fn only_the_configuration_grants_a_proxy_command() {
    // The default grants nothing, so a `ProxyCommand` host is refused until
    // the operator names its program. No flag widens this.
    let (config, _) = spacedeck::Inventory::from_toml("[hosts.h1]\naddr = \"h1\"\n").unwrap();
    for accept_new in [false, true] {
        assert!(
            super::transport(&config, accept_new)
                .ssh()
                .proxy_commands()
                .is_empty()
        );
    }

    let (config, _) = spacedeck::Inventory::from_toml(
        "[ssh]\nproxy_commands = [\"/usr/local/bin/tsh\"]\n[hosts.h1]\naddr = \"h1\"\n",
    )
    .unwrap();
    assert_eq!(
        super::transport(&config, false).ssh().proxy_commands(),
        ["/usr/local/bin/tsh"]
    );
}
