use super::{LocalStores, Verdict};

/// An include that cannot be followed is a named `warn`; a good one and a
/// missing root file are silent.
#[test]
fn an_unreadable_ssh_include_is_a_warning_with_its_reason() {
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-doctor-inc-{}", process::id()));
    fs::create_dir_all(dir.join("good")).unwrap();
    fs::write(dir.join("good/a"), "Host a\n").unwrap();
    let root = dir.join("config");
    fs::write(&root, "Include good/*\nInclude nothere\n").unwrap();
    let checks = super::ssh_include_checks(&root);
    assert_eq!(checks.len(), 1, "{checks:?}");
    assert_eq!(checks[0].verdict, Verdict::Warn);
    assert!(checks[0].detail.contains("nothere"), "{}", checks[0].detail);

    fs::write(&root, "Include good/*\n").unwrap();
    assert!(super::ssh_include_checks(&root).is_empty());
    assert!(super::ssh_include_checks(&dir.join("absent")).is_empty());

    fs::write(&root, [0xff_u8, 0xfe]).unwrap();
    let invalid = super::ssh_include_checks(&root);
    assert_eq!(invalid.len(), 1, "{invalid:?}");
    assert_eq!(invalid[0].verdict, Verdict::Warn);
    assert!(
        invalid[0].detail.contains("will not connect"),
        "{}",
        invalid[0].detail
    );
    let _ = fs::remove_dir_all(&dir);
}

/// Without an agent, a default key that loads without a passphrase is a
/// working login, so the line is `ok` and names the key; no such key is
/// still `warn`.
#[test]
fn no_agent_with_an_unencrypted_key_is_ok_and_names_the_key() {
    use russh::keys::ssh_key::private::Ed25519Keypair;
    use russh::keys::ssh_key::{LineEnding, PrivateKey};

    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-doctor-key-{}", process::id()));
    fs::create_dir_all(&dir).unwrap();
    let key = PrivateKey::from(Ed25519Keypair::from_seed(&[7; 32]));
    let path = dir.join("id_ed25519");
    fs::write(&path, key.to_openssh(LineEnding::LF).unwrap().as_bytes()).unwrap();
    let garbage = dir.join("id_rsa");
    fs::write(&garbage, "not a key").unwrap();

    let check = super::agentless_check(&[dir.join("id_missing"), garbage.clone(), path]);
    assert_eq!(check.verdict, Verdict::Ok, "{}", check.detail);
    assert!(check.detail.contains("id_ed25519"), "{}", check.detail);

    let check = super::agentless_check(&[garbage, dir.join("id_missing")]);
    assert_eq!(check.verdict, Verdict::Warn, "{}", check.detail);
    assert!(
        !check.detail.contains("passphrase prompt"),
        "{}",
        check.detail
    );

    let empty_ok = super::empty_agent_check(&[
        dir.join("id_missing"),
        dir.join("id_rsa"),
        dir.join("id_ed25519"),
    ]);
    assert_eq!(empty_ok.verdict, Verdict::Ok, "{}", empty_ok.detail);
    assert!(
        empty_ok.detail.contains("reachable and holds no identity")
            && empty_ok.detail.contains("id_ed25519"),
        "{}",
        empty_ok.detail
    );

    let empty_warn = super::empty_agent_check(&[dir.join("id_rsa"), dir.join("id_missing")]);
    assert_eq!(empty_warn.verdict, Verdict::Warn, "{}", empty_warn.detail);
    assert!(
        empty_warn.detail.contains("ssh-add"),
        "{}",
        empty_warn.detail
    );

    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt as _;
        use std::process::{ExitStatus, Output};
        let candidates = [dir.join("id_ed25519")];
        let empty_out = Output {
            status: ExitStatus::from_raw(1 << 8),
            stdout: b"The agent has no identities.\n".to_vec(),
            stderr: Vec::new(),
        };
        let ok = super::ssh_agent_from_output(&empty_out, &candidates);
        assert_eq!(ok.verdict, Verdict::Ok, "{}", ok.detail);

        let broken_out = Output {
            status: ExitStatus::from_raw(1 << 8),
            stdout: Vec::new(),
            stderr: b"error fetching identities: agent refused operation\n".to_vec(),
        };
        let warn = super::ssh_agent_from_output(&broken_out, &candidates);
        assert_eq!(warn.verdict, Verdict::Warn, "{}", warn.detail);
        assert!(
            warn.detail.contains("agent refused operation"),
            "{}",
            warn.detail
        );
    }
    let _ = fs::remove_dir_all(&dir);
}
use crate::audit::AuditLog;
use crate::capability::{Capabilities, HostCapabilities, JobSupport};
use crate::inventory::Defaults;
use crate::ledger::Ledger;
use crate::plan::PlanStore;
use crate::ring::Ring;
#[cfg(unix)]
use rustix::process as rustix_process;
use std::ffi::OsStr;
#[cfg(unix)]
use std::fs::Permissions;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;
use std::{env, fs, process};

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
    let check = super::host_check(&probed(Some(JobSupport::Supported), &[], &[]));
    assert_eq!(check.verdict, Verdict::Ok);
    assert!(check.detail.contains("Linux aarch64"), "{}", check.detail);
    assert!(check.detail.contains("jobs: ok"), "{}", check.detail);
}

/// Degraded job support is a warning rather than a pass: it means the
/// supervisor cannot be told when the payload started, which is a trade an
/// operator has to accept knowingly (`--allow-degraded`).
#[test]
fn degraded_job_support_is_a_warning_and_says_so() {
    let check = super::host_check(&probed(Some(JobSupport::Degraded), &[], &[]));
    assert_eq!(check.verdict, Verdict::Warn);
    assert!(check.detail.contains("jobs: degraded"), "{}", check.detail);
}

#[test]
fn missing_machine_id_is_reported_as_unsupported_by_doctor() {
    let capabilities = Capabilities::parse(
        "uname=Linux x86_64\nsetsid=yes\nsetsid_wait=yes\nbase64=-d\nproc=yes\nmachine_id=\n",
    );
    let warnings = capabilities.warnings();
    let check = super::host_check(&HostCapabilities {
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
    let check = super::host_check(&probed(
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
    let warned = super::host_check(&probed(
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
    let check = super::host_check(&unreachable);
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

    if rustix_process::geteuid().is_root() {
        eprintln!(
            "skipped: running as root, which writes through mode 0500, so a read-only \
                 directory cannot be observed"
        );
        return;
    }
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-doctor-readonly-{}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    fs::set_permissions(&dir, Permissions::from_mode(0o500)).unwrap();
    let stores = LocalStores {
        plans: Some(PlanStore::at(&dir)),
        ..LocalStores::default()
    };
    let check = super::state_check_for(&stores);
    fs::set_permissions(&dir, Permissions::from_mode(0o700)).unwrap();
    assert_eq!(check.verdict, Verdict::Fail, "{check:?}");
    assert!(
        check.detail.contains("cannot be created or written"),
        "{check:?}"
    );
    // The probe leaves nothing behind in a directory it could write.
    let check = super::state_check_for(&stores);
    assert_eq!(check.verdict, Verdict::Ok, "{check:?}");
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn injected_state_is_the_state_doctor_inspects() {
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-doctor-stores-{}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    let config = crate::Config::default();
    let stores = LocalStores {
        audit: Some(AuditLog::at(dir.join("audit.jsonl"))),
        usage: None,
        ring: Some(Ring::at(dir.join("telemetry"), 4)),
        ledger: Some(Ledger::at(dir.join("ledger.jsonl"))),
        plans: Some(PlanStore::at(dir.join("plans"))),
    };
    let checks = super::local_checks_with_stores(Some(&config), &stores);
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
    let _ = fs::remove_dir_all(&dir);
}

fn defaults(connect: u64, handshake: u64, telemetry: u64) -> Defaults {
    Defaults {
        connect_timeout: Duration::from_secs(connect),
        handshake_timeout: Duration::from_secs(handshake),
        telemetry_timeout: Duration::from_secs(telemetry),
        ..Defaults::default()
    }
}

#[test]
fn the_default_telemetry_deadline_fits_a_direct_connection() {
    let defaults = Defaults::default();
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

/// A fresh scratch directory for one doctor test.
fn doctor_scratch(label: &str) -> PathBuf {
    let dir = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-doctor-{label}-{}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

/// The named check among `checks`.
fn named<'a>(checks: &'a [super::Check], name: &str) -> &'a super::Check {
    checks
        .iter()
        .find(|check| check.name == name)
        .unwrap_or_else(|| panic!("no {name} check in {checks:?}"))
}

#[test]
fn malformed_trail_and_ledger_lines_are_warnings_that_count_them() {
    let dir = doctor_scratch("malformed-stores");
    fs::write(dir.join("audit.jsonl"), "not a record\n").unwrap();
    fs::write(dir.join("ledger.jsonl"), "not an entry\n").unwrap();
    let stores = LocalStores {
        audit: Some(AuditLog::at(dir.join("audit.jsonl"))),
        ledger: Some(Ledger::at(dir.join("ledger.jsonl"))),
        ..LocalStores::default()
    };
    let checks = super::store_checks_from(None, &stores);
    let audit = named(&checks, "audit");
    assert_eq!(audit.verdict, Verdict::Warn, "{audit:?}");
    assert!(
        audit
            .detail
            .ends_with(": 0 record(s), 1 malformed or unsupported line(s)"),
        "{audit:?}"
    );
    let ledger = named(&checks, "ledger");
    assert_eq!(ledger.verdict, Verdict::Warn, "{ledger:?}");
    assert!(
        ledger
            .detail
            .ends_with("; 1 malformed or unsupported line(s)"),
        "{ledger:?}"
    );
    assert_eq!(checks.len(), 2, "no config means no usage or ring line");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn the_telemetry_line_reports_off_missing_damaged_and_unreadable_rings() {
    let dir = doctor_scratch("ring-check");
    let mut config = crate::Config::default();
    config.defaults.ring_samples = 0;
    let off = super::ring_check(&config, None);
    assert_eq!(off.verdict, Verdict::Ok, "{off:?}");
    assert!(off.detail.starts_with("ring off"), "{off:?}");

    config.defaults.ring_samples = 4;
    let unselected = super::ring_check(&config, None);
    assert_eq!(unselected.verdict, Verdict::Warn, "{unselected:?}");
    assert!(
        unselected.detail.contains("no selected state path"),
        "{unselected:?}"
    );

    let ring_dir = dir.join("telemetry");
    fs::create_dir_all(&ring_dir).unwrap();
    fs::write(ring_dir.join("old_name.jsonl"), "{}\n").unwrap();
    let ring = Ring::at(&ring_dir, 4);
    let damaged = super::ring_check(&config, Some(&ring));
    assert_eq!(damaged.verdict, Verdict::Warn, "{damaged:?}");
    assert!(
        damaged.detail.ends_with(
            "0 host file(s), 0 sample(s), 4 sample(s) kept each; no sweep recorded; \
             1 malformed or ambiguous legacy item(s)"
        ),
        "{damaged:?}"
    );

    fs::write(ring_dir.join("summary.json"), "not a summary").unwrap();
    let summary = super::ring_check(&config, Some(&ring));
    assert_eq!(summary.verdict, Verdict::Warn, "{summary:?}");
    assert!(
        summary.detail.contains(": invalid sweep summary: "),
        "{summary:?}"
    );

    let not_a_dir = dir.join("file");
    fs::write(&not_a_dir, "").unwrap();
    let unreadable = super::ring_check(&config, Some(&Ring::at(&not_a_dir, 4)));
    assert_eq!(unreadable.verdict, Verdict::Warn, "{unreadable:?}");
    assert!(
        unreadable.detail.contains(": cannot inspect ring: "),
        "{unreadable:?}"
    );
    let _ = fs::remove_dir_all(&dir);
}

/// Prints this process's `ssh-agent` line; run in a child process by
/// `the_ssh_agent_line_follows_ssh_auth_sock` under a chosen environment.
#[test]
#[ignore = "run in a child process by the_ssh_agent_line_follows_ssh_auth_sock"]
fn ssh_agent_line_of_this_process() {
    let check = super::ssh_agent();
    println!("AGENT-CHECK {:?} {}", check.verdict, check.detail);
}

/// The `ssh-agent` line of a child process with `HOME` and `SSH_AUTH_SOCK`.
fn agent_line_in(home: &Path, sock: Option<&OsStr>) -> String {
    let mut command = Command::new(env::current_exe().unwrap());
    command
        .args([
            "--exact",
            "doctor::tests::ssh_agent_line_of_this_process",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("HOME", home)
        .env_remove("SSH_AUTH_SOCK");
    if let Some(sock) = sock {
        command.env("SSH_AUTH_SOCK", sock);
    }
    let output = command.output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout
        .lines()
        .find_map(|line| line.split_once("AGENT-CHECK ").map(|(_, rest)| rest))
        .unwrap_or_else(|| panic!("child printed no agent line: {stdout}"))
        .to_owned()
}

#[test]
fn the_ssh_agent_line_follows_ssh_auth_sock() {
    let home = doctor_scratch("agent-home");
    let unset = agent_line_in(&home, None);
    assert!(
        unset.starts_with("Warn SSH_AUTH_SOCK is not set, and no ~/.ssh/id_ed25519"),
        "{unset}"
    );
    let empty = agent_line_in(&home, Some(OsStr::new("")));
    assert_eq!(empty, unset, "an empty SSH_AUTH_SOCK is an unset one");

    let missing = home.join("no-agent.sock");
    let absent = agent_line_in(&home, Some(missing.as_os_str()));
    assert_eq!(
        absent,
        format!(
            "Warn SSH_AUTH_SOCK names {} and nothing listens there",
            missing.display()
        )
    );

    // A path that exists but is no agent: `ssh-add -l` runs and fails, and
    // its own complaint is the line.
    let not_an_agent = home.join("plain-file");
    fs::write(&not_an_agent, "").unwrap();
    let refused = agent_line_in(&home, Some(not_an_agent.as_os_str()));
    assert!(refused.starts_with("Warn "), "{refused}");
    assert!(!refused.contains("nothing listens there"), "{refused}");
    let _ = fs::remove_dir_all(&home);
}

#[test]
fn an_audit_trail_reports_no_record_yet_or_its_record_count() {
    use crate::audit::{AuditEntry, Face};

    let dir = doctor_scratch("audit-counts");
    let log = AuditLog::at(dir.join("audit.jsonl"));
    let check = super::audit_check(&log);
    assert_eq!(check.verdict, Verdict::Ok, "{check:?}");
    assert!(check.detail.ends_with(": no record yet"), "{check:?}");

    for _ in 0..2 {
        log.append(&AuditEntry::new(Face::Cli, "run")).unwrap();
    }
    let check = super::audit_check(&log);
    assert_eq!(check.verdict, Verdict::Ok, "{check:?}");
    assert!(check.detail.ends_with(": 2 record(s)"), "{check:?}");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn proxy_command_checks_verify_existence_file_type_and_exec_permission() {
    let dir = doctor_scratch("proxy-commands");

    let empty = crate::Config::default();
    assert!(super::proxy_command_checks(&empty).is_none());

    let executable = env::current_exe().unwrap();
    let mut good = crate::Config::default();
    good.ssh.proxy_commands = vec![executable.to_string_lossy().into_owned()];
    let ok = super::proxy_command_checks(&good).expect("configured proxy_commands produce a check");
    assert_eq!(ok.name, "ssh proxy");
    assert_eq!(ok.verdict, Verdict::Ok, "{ok:?}");
    assert!(
        ok.detail.contains("1 granted program(s) executable"),
        "{ok:?}"
    );
    assert!(
        ok.detail.contains(&executable.display().to_string()),
        "{ok:?}"
    );

    let missing = dir.join("missing-proxy");
    let subdir = dir.join("subdir");
    fs::create_dir_all(&subdir).unwrap();
    let non_exec = dir.join("non-exec-proxy");
    fs::write(&non_exec, "#!/bin/sh\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&non_exec, fs::Permissions::from_mode(0o644)).unwrap();
    }
    let mut bad = crate::Config::default();
    bad.ssh.proxy_commands = vec![
        "relative/proxy".to_owned(),
        missing.to_string_lossy().into_owned(),
        subdir.to_string_lossy().into_owned(),
        non_exec.to_string_lossy().into_owned(),
    ];
    let warn = super::proxy_command_checks(&bad).expect("bad proxy_commands produce a warning");
    assert_eq!(warn.verdict, Verdict::Warn, "{warn:?}");
    assert!(
        warn.detail
            .contains("relative/proxy: is not an absolute path"),
        "{warn:?}"
    );
    assert!(warn.detail.contains("not found"), "{warn:?}");
    assert!(warn.detail.contains("is not a regular file"), "{warn:?}");
    #[cfg(unix)]
    assert!(warn.detail.contains("is not executable"), "{warn:?}");

    let _ = fs::remove_dir_all(&dir);
}

fn write_test_cert(path: &Path, user_cert: bool) {
    use russh::keys::ssh_key::certificate::{Builder, CertType};
    use russh::keys::{Algorithm, PrivateKey, key};

    let ca = PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap();
    let subject = PrivateKey::random(&mut key::safe_rng(), Algorithm::Ed25519).unwrap();
    let mut builder = Builder::new(
        [9_u8; 16],
        subject.public_key().key_data().clone(),
        1_000,
        2_000,
    )
    .unwrap();
    builder
        .cert_type(if user_cert {
            CertType::User
        } else {
            CertType::Host
        })
        .unwrap();
    builder.key_id("test-cert").unwrap();
    builder.valid_principal("alice").unwrap();
    let cert = builder.sign(&ca).unwrap();
    fs::write(path, cert.to_openssh().unwrap()).unwrap();
}

#[test]
fn ssh_certificate_checks_fold_expired_proxy_command_and_jump_hosts() {
    let dir = doctor_scratch("ssh-certs");
    let proxy = dir.join("fake-tsh");
    fs::write(&proxy, "#!/bin/sh\n").unwrap();

    let cert_path = dir.join("teleport-cert.pub");
    write_test_cert(&cert_path, true);
    let missing_cert = dir.join("missing-cert.pub");

    let ssh_config = dir.join("ssh_config");
    fs::write(
        &ssh_config,
        format!(
            "Host ws\n  HostName ws.internal\n  ProxyCommand {} proxy ssh %r@%h:%p\n  CertificateFile {}\n\
             Host lab1\n  HostName lab1.internal\n  ProxyJump ws\n\
             Host direct\n  HostName direct.internal\n  CertificateFile {}\n\
             Host ignored\n  HostName ignored.internal\n  ProxyCommand {} proxy ssh %r@%h:%p\n  CertificateFile {}\n",
            proxy.display(),
            cert_path.display(),
            missing_cert.display(),
            proxy.display(),
            missing_cert.display(),
        ),
    )
    .unwrap();

    let (config, inventory) = crate::Inventory::from_toml(&format!(
        "[ssh]\nproxy_commands = [{}]\n\
         [hosts.ws]\naddr = \"ws\"\n\
         [hosts.lab1]\naddr = \"lab1\"\n\
         [hosts.direct]\naddr = \"direct\"\n\
         [hosts.ignored]\naddr = \"ignored\"\ntags = [\"no-exec\"]\n",
        toml::Value::String(proxy.to_string_lossy().into_owned()),
    ))
    .unwrap();

    assert!(
        super::ssh_certificate_checks_at(&config, None, &ssh_config, 1_500).is_empty(),
        "valid cert produces no warnings, direct and no-exec hosts ignored"
    );

    let expired = super::ssh_certificate_checks_at(&config, None, &ssh_config, 2_500);
    assert_eq!(expired.len(), 1, "{expired:?}");
    assert_eq!(expired[0].name, "ssh cert");
    assert_eq!(expired[0].verdict, Verdict::Warn);
    assert!(expired[0].detail.contains("lab1,ws:"), "{expired:?}");
    assert!(
        expired[0].detail.contains(&cert_path.display().to_string()),
        "{expired:?}"
    );
    assert!(expired[0].detail.contains("expired"), "{expired:?}");

    let select = |name: &str| -> Vec<_> {
        inventory
            .hosts()
            .iter()
            .filter(|host| host.name == name)
            .cloned()
            .collect()
    };
    assert!(
        super::ssh_certificate_checks_at(&config, Some(&select("direct")), &ssh_config, 2_500)
            .is_empty(),
        "narrowing doctor to a non-ProxyCommand host must skip unrelated expired certs"
    );
    let lab_expired =
        super::ssh_certificate_checks_at(&config, Some(&select("lab1")), &ssh_config, 2_500);
    assert_eq!(lab_expired.len(), 1, "{lab_expired:?}");
    assert!(
        lab_expired[0].detail.starts_with("lab1:"),
        "{lab_expired:?}"
    );

    fs::write(
        &ssh_config,
        format!(
            "Host ws\n  HostName ws.internal\n  ProxyCommand {} proxy ssh %r@%h:%p\n  CertificateFile {}\n  CertificateFile {}/\n",
            proxy.display(),
            cert_path.display(),
            cert_path.display(),
        ),
    )
    .unwrap();
    let trailing_slash = super::ssh_certificate_checks_at(&config, None, &ssh_config, 1_500);
    assert_eq!(trailing_slash.len(), 1, "{trailing_slash:?}");
    assert_eq!(trailing_slash[0].verdict, Verdict::Warn);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn ssh_certificate_checks_reject_host_certificates() {
    let dir = doctor_scratch("ssh-host-cert");
    let proxy = dir.join("fake-tsh");
    fs::write(&proxy, "#!/bin/sh\n").unwrap();
    let host_cert_path = dir.join("host-cert.pub");
    write_test_cert(&host_cert_path, false);

    let ssh_config = dir.join("ssh_config");
    fs::write(
        &ssh_config,
        format!(
            "Host ws\n  HostName ws.internal\n  ProxyCommand {} proxy ssh %r@%h:%p\n  CertificateFile {}\n",
            proxy.display(),
            host_cert_path.display(),
        ),
    )
    .unwrap();
    let (config, _) = crate::Inventory::from_toml(&format!(
        "[ssh]\nproxy_commands = [{}]\n[hosts.ws]\naddr = \"ws\"\n",
        toml::Value::String(proxy.to_string_lossy().into_owned()),
    ))
    .unwrap();

    let wrong_type = super::ssh_certificate_checks_at(&config, None, &ssh_config, 1_500);
    assert_eq!(
        wrong_type.len(),
        1,
        "unexpired host cert must be refused as a user CertificateFile: {wrong_type:?}"
    );
    assert_eq!(wrong_type[0].verdict, Verdict::Warn);
    assert!(
        wrong_type[0].detail.contains("not a user certificate"),
        "{:?}",
        wrong_type[0]
    );

    let _ = fs::remove_dir_all(&dir);
}
