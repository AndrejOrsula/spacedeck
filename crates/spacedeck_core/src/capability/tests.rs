//! Capability parser and probe unit tests.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use super::{Capabilities, JobSupport, PYTHON3_LIVENESS_WARNING};
#[cfg(feature = "system")]
use crate::inventory::Host;
#[cfg(feature = "system")]
use crate::transport::LocalTransport;
use std::process::{Command, Stdio};
use std::{env, fs, process};

const LINUX: &str = "\
uname=Linux x86_64
host=edge
sh=yes
setsid=yes
setsid_wait=yes
base64=-d
sha256=sha256sum
proc=yes
machine_id=0ba87995b8474f18aa3247f3398085f8
boot_id=de87c45a-bc60-4ddd-88aa-2cd2a8a15365
home_fstype=ext2/ext3
home_dev=/dev/nvme0n1p2
linger=no
kill_user_processes=false
kill_user_conf=
gpu=nvidia
nproc=32
path=/usr/bin:/bin
home=/home/user
";

const MACOS: &str = "\
uname=Darwin arm64
host=laptop
sh=yes
setsid=no
setsid_wait=no
base64=-D
sha256=shasum -a 256
proc=no
machine_id=
boot_id=
home_fstype=
home_dev=/dev/disk1s1
linger=
kill_user_processes=
kill_user_conf=
gpu=none
nproc=10
path=/usr/bin:/bin
home=/Users/fixture
";

const UNIVERSITY: &str = "\
uname=Linux x86_64
host=lab03
setsid=yes
setsid_wait=yes
base64=-d
sha256=sha256sum
proc=yes
machine_id=aaaa
boot_id=bbbb
home_fstype=nfs4
home_dev=fileserver:/export/home
linger=no
kill_user_processes=true
gpu=nvidia
nproc=16
path=/usr/bin
home=/home/user
";

#[test]
fn a_linux_host_with_util_linux_supports_jobs() {
    let c = Capabilities::parse(LINUX);
    assert!(c.has_setsid);
    assert!(c.setsid_wait);
    assert_eq!(c.base64_decode_flag.as_deref(), Some("-d"));
    assert_eq!(c.job_support(), JobSupport::Supported);
    assert!(c.warnings().is_empty(), "{:?}", c.warnings());
}

/// The delivery prerequisites are reported, and an older probe is not
/// mistaken for a host that answered "no".
///
/// `config check` has to be able to name a host that cannot be synced to
/// *before* a transfer is attempted — an rsync error several minutes in is
/// not a probe result. And the probe grew this line after hosts were
/// already in the field, so a fixture with no `has_*` keys at all must
/// produce no delivery warnings rather than five.
#[test]
fn the_delivery_prerequisites_are_reported_and_an_older_probe_is_not() {
    let with = Capabilities::parse(&format!(
        "{LINUX}has_rsync=no\nhas_curl=yes\nhas_wget=no\nhas_git=no\nhas_sudo=no\nhas_chezmoi=no\n"
    ));
    assert!(with.lacks("rsync"));
    assert!(with.has("curl"));
    let warnings = with.warnings();
    assert!(
        warnings.iter().any(|w| w.contains("no rsync")),
        "{warnings:?}"
    );
    assert!(
        warnings.iter().any(|w| w.contains("no git")),
        "{warnings:?}"
    );
    // curl is present, so the fetcher warning must not fire on wget alone.
    assert!(
        !warnings.iter().any(|w| w.contains("neither curl nor wget")),
        "{warnings:?}"
    );

    let older = Capabilities::parse(LINUX);
    assert!(older.tools.is_empty());
    assert!(!older.lacks("rsync"), "an unanswered question is not a no");
    assert!(!older.has("rsync"), "and it is not a yes either");
    assert!(
        older.warnings().is_empty(),
        "a host probed by an older client must not look broken: {:?}",
        older.warnings()
    );
}

#[test]
fn a_host_without_setsid_is_unsupported_for_jobs_rather_than_degraded() {
    let c = Capabilities::parse(MACOS);
    assert!(!c.has_setsid);
    assert_eq!(c.job_support(), JobSupport::Unsupported);
    assert!(c.warnings().iter().any(|w| w.contains("no setsid")));
}

#[test]
fn a_host_without_machine_id_is_unsupported_and_names_the_refusal() {
    let c = Capabilities::parse(&format!("{LINUX}machine_id=\n"));
    assert!(c.machine_id.is_none());
    assert_eq!(c.job_support(), JobSupport::Unsupported);
    let reason = c
        .job_unsupported_reason()
        .expect("missing machine id must explain the job refusal");
    assert!(reason.contains("stable machine id"), "{reason}");
    assert!(
        c.warnings()
            .iter()
            .any(|warning| warning.contains("Jobs are refused here")),
        "{:?}",
        c.warnings()
    );

    for machine_id in ["", " \t"] {
        let mut explicit = Capabilities::parse(LINUX);
        explicit.machine_id = Some(machine_id.to_owned());
        assert_eq!(
            explicit.job_support(),
            JobSupport::Unsupported,
            "machine id {machine_id:?} must not select a state root"
        );
        assert!(
            explicit
                .warnings()
                .iter()
                .any(|warning| warning.contains("Jobs are refused here")),
            "machine id {machine_id:?}: {:?}",
            explicit.warnings()
        );
    }
}

#[test]
fn empty_primary_machine_id_uses_the_fallback() {
    let root = env::temp_dir().join(format!("sd-machine-id-{}", process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir(&root).unwrap();
    let primary = root.join("machine-id");
    let fallback = root.join("dbus-machine-id");
    fs::write(&primary, "").unwrap();
    fs::write(&fallback, "fallback-machine\n").unwrap();
    let script = super::PROBE_SCRIPT
        .replace("/etc/machine-id", primary.to_str().unwrap())
        .replace("/var/lib/dbus/machine-id", fallback.to_str().unwrap());
    let output = Command::new("sh").arg("-c").arg(script).output().unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        stdout
            .lines()
            .any(|line| line == "machine_id=fallback-machine"),
        "{stdout}"
    );
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn the_no_setsid_warning_does_not_promise_run() {
    // Every face supervises a run and the supervision wrapper
    // refuses with `reason=no_setsid` before the payload starts, so a
    // warning that told the operator `run` still works sent them straight
    // into that refusal.
    let c = Capabilities::parse(MACOS);
    let warning = c
        .warnings()
        .into_iter()
        .find(|w| w.contains("no setsid"))
        .expect("no setsid warning");
    assert!(!warning.contains("run, ping"), "{warning}");
    assert!(warning.contains("`run` is refused here"), "{warning}");
    assert!(
        warning.contains("ping, status and sync still work"),
        "{warning}"
    );
}

#[test]
fn the_coreutils_spelling_is_read_from_the_host_not_assumed() {
    let c = Capabilities::parse(MACOS);
    assert_eq!(c.base64_decode_flag.as_deref(), Some("-D"));
    assert_eq!(
        c.sha256.as_deref(),
        Some(["shasum".to_owned(), "-a".to_owned(), "256".to_owned()].as_slice())
    );
    assert_eq!(c.wire_command().decoder, ["base64", "-D"]);
    assert_eq!(
        c.wire_command_if_supported()
            .expect("the measured BSD decoder is usable")
            .decoder,
        ["base64", "-D"]
    );
    assert!(
        Capabilities::parse("base64=none")
            .wire_command_if_supported()
            .is_none()
    );
    assert!(
        Capabilities::parse("base64=untrusted")
            .wire_command_if_supported()
            .is_none()
    );
    assert!(
        Capabilities::parse("base64=untrusted")
            .warnings()
            .iter()
            .any(|warning| warning.contains("no recognised base64 decoder"))
    );
    assert_eq!(
        Capabilities::parse("base64=untrusted")
            .wire_command()
            .decoder,
        ["base64", "-d"]
    );
}

#[test]
fn capability_probe_bootstrap_selects_a_decoder_before_running_the_script() {
    let command = super::bootstrap_wire_command("printf '%s' \"stdin:$(cat)\"");
    assert!(command.contains("base64 -d"));
    assert!(command.contains("base64 -D"));
    assert!(command.contains("sh -c '"));
    // Run through a real shell with stdin. The bootstrap must leave stdin
    // for the decoded script; piping the payload to `sh` would consume it.
    let output = Command::new("sh")
        .args(["-c", &command])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .and_then(|mut child| {
            use std::io::Write;
            child
                .stdin
                .take()
                .expect("stdin pipe")
                .write_all(b"payload")?;
            child.wait_with_output()
        })
        .expect("portable bootstrap shell");
    assert!(output.status.success());
    assert_eq!(output.stdout, b"stdin:payload");
}

#[test]
fn an_nfs_home_is_detected_from_either_the_type_or_the_device() {
    let c = Capabilities::parse(UNIVERSITY);
    assert!(c.home_shared);
    assert!(
        c.warnings()
            .iter()
            .any(|w| w.contains("$HOME looks shared"))
    );

    // The device column alone is enough, which matters because `stat -f`
    // is not universal.
    assert!(super::looks_shared(None, Some("fileserver:/export/home")));
    assert!(super::looks_shared(Some("nfs4"), None));
    assert!(!super::looks_shared(
        Some("ext2/ext3"),
        Some("/dev/nvme0n1p2")
    ));
}

#[test]
fn logind_reaping_without_lingering_makes_jobs_unsupported() {
    let c = Capabilities::parse(UNIVERSITY);
    assert_eq!(c.kill_user_processes, Some(true));
    assert!(!c.lingering);
    assert_eq!(c.job_support(), JobSupport::Unsupported);
    assert!(
        c.warnings()
            .iter()
            .any(|w| w.contains("loginctl enable-linger"))
    );
}

#[test]
fn the_runtime_logind_value_wins_over_the_configuration_file() {
    let text = "kill_user_processes=false\nkill_user_conf=yes\n";
    assert_eq!(Capabilities::parse(text).kill_user_processes, Some(false));
    let text = "kill_user_processes=\nkill_user_conf=yes\n";
    assert_eq!(Capabilities::parse(text).kill_user_processes, Some(true));
}

#[test]
fn setsid_without_wait_is_degraded_rather_than_unsupported() {
    let text = "setsid=yes\nsetsid_wait=no\nproc=yes\nbase64=-d\nmachine_id=machine\n";
    let c = Capabilities::parse(text);
    assert_eq!(c.job_support(), JobSupport::Degraded);
}

/// The launch recipe does not need `python3`, but the liveness probe does:
/// without it every poll reports `unknown` and no job here ever reaches a
/// terminal status. That is a degradation of the answer, not of the
/// launch, so the host is `Degraded` with the reason named — and an older
/// probe that never asked about `python3` is not mistaken for a "no".
#[test]
fn a_host_without_python3_is_degraded_and_names_the_liveness_probe() {
    let c = Capabilities::parse(&format!("{LINUX}has_python3=no\n"));
    assert!(c.has_setsid && c.setsid_wait && c.has_proc);
    assert_eq!(c.job_support(), JobSupport::Degraded);
    let warnings = c.warnings();
    assert!(
        warnings.iter().any(|w| w == PYTHON3_LIVENESS_WARNING),
        "{warnings:?}"
    );
    assert!(
        warnings
            .iter()
            .any(|w| w.contains("liveness probe") && w.contains("python3")),
        "{warnings:?}"
    );

    let with = Capabilities::parse(&format!("{LINUX}has_python3=yes\n"));
    assert_eq!(with.job_support(), JobSupport::Supported);
    let older = Capabilities::parse(LINUX);
    assert_eq!(older.job_support(), JobSupport::Supported);
    assert!(!older.warnings().iter().any(|w| w.contains("python3")));
}

#[test]
fn a_partial_answer_still_parses() {
    let c = Capabilities::parse("uname=Linux x86_64\n");
    assert_eq!(c.uname, "Linux x86_64");
    assert!(!c.has_setsid);
}

#[test]
fn a_host_with_a_gpu_tool_we_cannot_read_is_warned_about_and_not_ignored() {
    // Before this, a machine with an AMD card looked exactly like a machine
    // with none — an empty GPU column, and a scheduler placing work on the
    // strength of it.
    let rocm = Capabilities::parse("gpu=rocm\nsh=yes\n");
    assert_eq!(rocm.gpu_tool.as_deref(), Some("rocm"));
    let warning = rocm
        .warnings()
        .into_iter()
        .find(|w| w.contains("rocm"))
        .expect("no warning about an unreadable GPU tool");
    assert!(warning.contains("will not appear"), "{warning}");

    // And an NVIDIA host, which spacedeck can read, is not warned about.
    let nvidia = Capabilities::parse("gpu=nvidia\nsh=yes\n");
    assert!(!nvidia.warnings().iter().any(|w| w.contains("cannot query")));
}

#[test]
fn an_unknown_key_from_a_newer_probe_is_ignored() {
    let c = Capabilities::parse("uname=X\nsomething_new=42\n");
    assert_eq!(c.uname, "X");
}

#[cfg(feature = "system")]
#[tokio::test]
async fn the_probe_script_runs_and_answers_on_this_machine() {
    // The probe has to survive a real shell, not just a fixture.
    let host = Host {
        name: "local".to_owned(),
        addr: "local".to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        slots_explicit: false,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: None,
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    };
    let caps = super::probe(&LocalTransport::new(), &host).await.unwrap();
    assert!(!caps.uname.is_empty(), "the probe returned no uname");
    assert!(caps.nproc >= 1);
    assert!(!caps.home.is_empty());
    // Whatever this machine is, the classification must be one of the three.
    assert!(matches!(
        caps.job_support(),
        JobSupport::Supported | JobSupport::Degraded | JobSupport::Unsupported
    ));
}

#[cfg(feature = "system")]
#[test]
fn parse_probe_outcome_rejects_empty_and_malformed_base64() {
    use crate::transport::ExecOutcome;

    let host = Host {
        name: "box".to_owned(),
        addr: "box".to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        slots_explicit: false,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: None,
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    };
    let ok = |stdout: &str| ExecOutcome {
        stdout: stdout.to_owned(),
        stderr: String::new(),
        exit: Some(0),
        truncated: false,
    };

    for accepted in [
        "uname=Linux x86_64\nbase64=-d\n",
        "uname=Darwin arm64\nbase64=-D\n",
        "uname=Linux x86_64\nbase64=none\n",
    ] {
        assert!(
            super::parse_probe_outcome(&host, &ok(accepted)).is_ok(),
            "expected valid probe output to parse: {accepted:?}"
        );
    }

    for rejected in [
        "uname=Linux x86_64\nbase64=\n",
        "uname=Linux x86_64\nbase64=garbage\n",
        "uname=Linux x86_64\nbase64=-d\nbase64=\n",
        "uname=Linux x86_64\n",
        "base64=-d\n",
    ] {
        assert!(
            super::parse_probe_outcome(&host, &ok(rejected)).is_err(),
            "expected malformed probe output to be rejected: {rejected:?}"
        );
    }
}
