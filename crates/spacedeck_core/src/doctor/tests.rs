use super::{
    LocalStores, Verdict, agentless_check, host_check, local_checks_with_stores, ssh_include_checks,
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
    use russh::keys::ssh_key::private::Ed25519Keypair;
    use russh::keys::ssh_key::{LineEnding, PrivateKey};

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

fn probed(jobs: Option<JobSupport>, tools: &[(&str, bool)], warnings: &[&str]) -> HostCapabilities {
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
