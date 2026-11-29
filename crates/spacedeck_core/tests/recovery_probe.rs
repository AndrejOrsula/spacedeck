//! Isolated fake-tool proof for the bounded recovery probe.

#![cfg(feature = "system")]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose;
use spacedeck_core::inventory::Host;
use spacedeck_core::recovery;
use spacedeck_core::recovery::{CapacityPolicy, GpuRecovery, RecoveryCard, RecoveryState};
use spacedeck_core::transport::{
    BoxFuture, ExecOutcome, LocalTransport, Transport, TransportError,
};
use std::process::Command;
use std::time::Instant;
use std::{fs, iter, process};

static NEXT_FIXTURE: AtomicU64 = AtomicU64::new(0);

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    home: PathBuf,
    state: PathBuf,
    mode: String,
    calls: Arc<Mutex<Vec<String>>>,
}

impl Fixture {
    fn new(mode: &str) -> Self {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or(Duration::ZERO)
            .as_nanos();
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-recovery-probe-{}-{stamp}-{}",
            process::id(),
            NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed)
        ));
        let bin = root.join("bin");
        let home = root.join("home");
        let state = root.join("state");
        fs::create_dir_all(&bin).expect("fixture bin");
        fs::create_dir_all(&home).expect("fixture home");
        fs::create_dir_all(&state).expect("fixture state");
        // Composed reads capture frames in the target's private TMPDIR.
        fs::create_dir_all(state.join("tmp")).expect("fixture tmp");
        if mode == "no_nvidia" {
            // Keep readiness deterministic even on a machine that has a real
            // timeout, while leaving nvidia-smi absent from this private PATH.
            write_executable(&bin.join("timeout"), "#!/bin/sh\nexit 0\n");
        } else {
            write_executable(&bin.join("nvidia-smi"), FAKE_NVIDIA_SMI);
        }
        Self {
            root,
            bin,
            home,
            state,
            mode: mode.to_owned(),
            calls: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn transport(&self) -> FixtureTransport {
        FixtureTransport {
            inner: LocalTransport::new().with_tmpdir(self.state.join("tmp")),
            bin: self.bin.clone(),
            home: self.home.clone(),
            state: self.state.clone(),
            mode: self.mode.clone(),
            calls: Arc::clone(&self.calls),
        }
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().expect("fixture calls").clone()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

#[derive(Clone)]
struct FixtureTransport {
    inner: LocalTransport,
    bin: PathBuf,
    home: PathBuf,
    state: PathBuf,
    mode: String,
    calls: Arc<Mutex<Vec<String>>>,
}

impl FixtureTransport {
    fn wrap(&self, command: &str) -> String {
        let mut path = self.bin.display().to_string();
        path.push_str(":/usr/bin:/bin");
        let path = PathBuf::from(path);
        format!(
            "PATH={}; export PATH; HOME={}; export HOME; XDG_STATE_HOME={}; export XDG_STATE_HOME; TMPDIR={}; export TMPDIR; RECOVERY_FIXTURE_MODE={}; export RECOVERY_FIXTURE_MODE;\n{}",
            sh_quote(&path),
            sh_quote(&self.home),
            sh_quote(&self.state),
            sh_quote(self.state.join("tmp")),
            sh_quote(&self.mode),
            command
        )
    }
}

impl Transport for FixtureTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let command = self.wrap(command);
        Box::pin(async move { self.inner.exec(host, &command, stdin).await })
    }

    fn exec_with_limit<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls
            .lock()
            .expect("fixture calls")
            .push(command.to_owned());
        if self.mode == "no_nvidia" {
            return Box::pin(async {
                Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: "absent\n".to_owned(),
                    stderr: String::new(),
                    truncated: false,
                })
            });
        }
        let command = self.wrap(command);
        Box::pin(async move {
            self.inner
                .exec_with_limit(host, &command, stdin, max_bytes)
                .await
        })
    }
}

/// Installed by a child process so this process never holds a writable
/// descriptor on the executable: another thread's `fork` could inherit it,
/// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
/// the real tool instead.
fn write_executable(path: &Path, contents: &str) {
    let mut staging = path.as_os_str().to_owned();
    staging.push(".src");
    let staging = PathBuf::from(staging);
    fs::write(&staging, contents)
        .unwrap_or_else(|error| panic!("write {}: {error}", staging.display()));
    let installed = Command::new("/usr/bin/install")
        .args(["-m", "700"])
        .arg(&staging)
        .arg(path)
        .output()
        .unwrap_or_else(|error| panic!("install {}: {error}", path.display()));
    assert!(
        installed.status.success(),
        "install {}: {}",
        path.display(),
        String::from_utf8_lossy(&installed.stderr)
    );
    fs::remove_file(&staging)
        .unwrap_or_else(|error| panic!("remove {}: {error}", staging.display()));
}

fn sh_quote(value: impl AsRef<OsStr>) -> String {
    format!(
        "'{}'",
        value.as_ref().to_string_lossy().replace('\'', "'\\''")
    )
}

fn decoded_script(command: &str) -> Option<String> {
    let encoded = command
        .split_whitespace()
        .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))?;
    let bytes = general_purpose::STANDARD.decode(encoded).ok()?;
    String::from_utf8(bytes).ok()
}

fn host(name: &str, gpus: u32, slots_explicit: bool) -> Host {
    Host {
        name: name.to_owned(),
        addr: name.to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus,
        slots: if gpus == 0 { 2 } else { gpus },
        slots_explicit,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: None,
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    }
}

#[tokio::test(flavor = "current_thread")]
#[cfg_attr(not(target_os = "linux"), ignore = "needs GNU timeout")]
async fn probe_selects_supported_fields_and_preserves_multi_card_unhealthy_fact() {
    let fixture = Fixture::new("mixed");
    let recovery = recovery::probe(&fixture.transport(), &host("gpu", 2, false)).await;

    assert_eq!(recovery.state, RecoveryState::Unhealthy);
    assert_eq!(recovery.cards.len(), 2);
    assert_eq!(recovery.cards[0].id, "GPU-healthy");
    assert_eq!(recovery.cards[0].state, RecoveryState::Healthy);
    assert_eq!(recovery.cards[1].id, "GPU-unhealthy");
    assert_eq!(recovery.cards[1].state, RecoveryState::Unhealthy);

    let calls = fixture.calls();
    assert!(calls.iter().all(|call| decoded_script(call).is_some()));
    let scripts: Vec<String> = calls
        .iter()
        .filter_map(|call| decoded_script(call))
        .collect();
    assert!(
        scripts
            .iter()
            .any(|script| script.contains("--help-query-gpu"))
    );
    assert!(scripts.iter().any(|script| {
        script.contains(
            "--query-gpu=index,uuid,gpu_recovery_action,remapped_rows.pending,remapped_rows.failure,retired_pages.pending",
        )
    }));
    assert!(
        scripts
            .iter()
            .filter(|script| script.contains("timeout -k 1 3 nvidia-smi"))
            .all(|script| script.contains("timeout -k 1 3"))
    );
}

#[tokio::test(flavor = "current_thread")]
#[cfg_attr(not(target_os = "linux"), ignore = "needs GNU timeout")]
async fn na_recovery_fields_are_unsupported_and_do_not_block_capacity() {
    let fixture = Fixture::new("na");
    let recovery = recovery::probe(&fixture.transport(), &host("gpu", 1, false)).await;

    assert_eq!(recovery.state, RecoveryState::Unsupported);
    assert_eq!(recovery.cards[0].state, RecoveryState::Unsupported);
    let policy = CapacityPolicy::for_host(&host("gpu", 1, false), recovery);
    assert_eq!(policy.effective, 1);
}

#[tokio::test(flavor = "current_thread")]
async fn malformed_csv_is_unknown_but_never_healthy() {
    let fixture = Fixture::new("malformed");
    let recovery = recovery::probe(&fixture.transport(), &host("gpu", 1, false)).await;

    assert_eq!(recovery.state, RecoveryState::Unknown);
    assert!(recovery.error.is_some());
    assert_ne!(recovery.state, RecoveryState::Healthy);
}

#[tokio::test(flavor = "current_thread")]
#[cfg_attr(not(target_os = "linux"), ignore = "needs GNU timeout")]
async fn an_unrecognized_recovery_action_is_unknown() {
    let fixture = Fixture::new("garbled_action");
    let recovery = recovery::probe(&fixture.transport(), &host("gpu", 1, false)).await;

    assert_eq!(recovery.state, RecoveryState::Unknown);
    assert_eq!(recovery.cards[0].state, RecoveryState::Unknown);
}

#[tokio::test(flavor = "current_thread")]
#[cfg_attr(not(target_os = "linux"), ignore = "needs GNU timeout")]
async fn control_bytes_in_identity_are_unknown_and_sanitized() {
    let fixture = Fixture::new("control");
    let recovery = recovery::probe(&fixture.transport(), &host("gpu", 1, false)).await;

    assert_eq!(recovery.state, RecoveryState::Unknown);
    assert_eq!(recovery.cards[0].id, "gpu-0");
    assert!(recovery.error.is_some());
    assert!(
        recovery
            .cards
            .iter()
            .flat_map(|card| iter::once(&card.id).chain(card.reasons.iter()))
            .all(|value| value.chars().all(|character| !character.is_control()))
    );
}

#[tokio::test(flavor = "current_thread")]
#[cfg_attr(not(target_os = "linux"), ignore = "needs GNU timeout")]
async fn old_query_syntax_uses_bounded_q_fallback() {
    let fixture = Fixture::new("fallback");
    let recovery = recovery::probe(&fixture.transport(), &host("gpu", 1, false)).await;

    assert_eq!(recovery.state, RecoveryState::Unhealthy);
    assert_eq!(recovery.cards[0].id, "GPU-fallback");
    assert!(
        fixture
            .calls()
            .iter()
            .filter_map(|call| decoded_script(call))
            .any(|script| script.contains("timeout -k 1 3 nvidia-smi -q 2>/dev/null"))
    );
}

#[tokio::test(flavor = "current_thread")]
async fn duplicate_fallback_fields_without_an_unhealthy_fact_are_unknown() {
    let fixture = Fixture::new("duplicate_fallback_healthy");
    let recovery = recovery::probe(&fixture.transport(), &host("gpu", 1, false)).await;

    assert_eq!(recovery.state, RecoveryState::Unknown);
    assert!(recovery.error.is_some());
}

#[tokio::test(flavor = "current_thread")]
#[cfg_attr(not(target_os = "linux"), ignore = "needs GNU timeout")]
async fn duplicate_fallback_fields_preserve_a_positive_unhealthy_fact() {
    let fixture = Fixture::new("duplicate_fallback_unhealthy");
    let recovery = recovery::probe(&fixture.transport(), &host("gpu", 1, false)).await;

    assert_eq!(recovery.state, RecoveryState::Unhealthy);
    assert!(recovery.error.is_some());
}

#[tokio::test(flavor = "current_thread")]
async fn no_nvidia_is_unsupported_without_a_query() {
    let fixture = Fixture::new("no_nvidia");
    let recovery = recovery::probe(&fixture.transport(), &host("cpu", 0, false)).await;

    assert_eq!(recovery, GpuRecovery::unsupported());
    assert!(
        fixture
            .calls()
            .iter()
            .all(|call| !call.contains("--query-gpu") && !call.contains(" -q"))
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_timed_out_target_query_remains_unknown() {
    let fixture = Fixture::new("slow");
    let started = Instant::now();
    let recovery = recovery::probe(&fixture.transport(), &host("gpu", 1, false)).await;

    assert!(started.elapsed() < Duration::from_secs(9));
    assert_eq!(recovery.state, RecoveryState::Unknown);
    assert!(recovery.error.is_some());
}

#[tokio::test(flavor = "current_thread")]
#[cfg_attr(not(target_os = "linux"), ignore = "needs GNU timeout")]
async fn a_partial_csv_observation_is_unknown() {
    let fixture = Fixture::new("partial");
    let recovery = recovery::probe(&fixture.transport(), &host("gpu", 2, false)).await;

    assert_eq!(recovery.state, RecoveryState::Unknown);
    assert_eq!(recovery.cards.len(), 1);
    assert!(recovery.error.is_some());
}

#[tokio::test(flavor = "current_thread")]
async fn duplicate_csv_identity_is_unknown() {
    let fixture = Fixture::new("duplicate");
    let recovery = recovery::probe(&fixture.transport(), &host("gpu", 2, false)).await;

    assert_eq!(recovery.state, RecoveryState::Unknown);
    assert!(recovery.error.is_some());
}

#[tokio::test(flavor = "current_thread")]
async fn folded_recovery_matches_standalone_parsers_through_a_posix_shell() {
    use spacedeck_core::jobs::JobClient;
    use spacedeck_core::schedule;
    use spacedeck_core::telemetry::Sampler;

    // Both paths execute the same private vendor shim through /bin/sh.
    // This exercises mawk-compatible field selection and both fallback paths,
    // not only canned frames.
    for mode in [
        "mixed",
        "na",
        "malformed",
        "garbled_action",
        "partial",
        "duplicate",
        "fallback",
        "duplicate_fallback_healthy",
        "duplicate_fallback_unhealthy",
    ] {
        let fixture = Fixture::new(mode);
        // The runner may default to gawk. Exercise mawk explicitly where it
        // exists, because the folded target must not need GNU awk.
        if Path::new("/usr/bin/mawk").is_file() {
            write_executable(
                &fixture.bin.join("awk"),
                "#!/bin/sh\nexec /usr/bin/mawk \"$@\"\n",
            );
        }
        let transport = fixture.transport();
        let target = host("folded", if mode == "mixed" { 2 } else { 1 }, false);
        let expected = recovery::probe(&transport, &target).await;
        let client = JobClient::new(&transport);
        let sampler = Sampler::new(Duration::ZERO);
        let hosts = [target];
        let room = schedule::read_placement(&client, &hosts, Some(&sampler), &[]).await;
        assert_eq!(room.len(), 1, "mode={mode}");
        let policy = room[0]
            .sample
            .as_ref()
            .unwrap()
            .capacity_policy
            .as_ref()
            .unwrap();
        assert_eq!(policy.recovery, expected, "mode={mode}");
        assert_eq!(room[0].free, policy.effective, "mode={mode}");
    }
}

#[tokio::test(flavor = "current_thread")]
#[cfg_attr(not(target_os = "linux"), ignore = "needs GNU timeout")]
async fn folded_vendor_output_is_capped_and_numeric_timeout_readiness_is_preserved() {
    use spacedeck_core::jobs::JobClient;
    use spacedeck_core::schedule;
    use spacedeck_core::telemetry::Sampler;

    for numeric_timeout in [false, true] {
        let fixture = Fixture::new("bounded-folded");
        write_executable(
            &fixture.bin.join("nvidia-smi"),
            "#!/bin/sh\ncase \"$*\" in\n*--help-query-gpu*) head -c 70000 /dev/zero | tr '\\000' x;;\n*) exit 2;;\nesac\n",
        );
        if !numeric_timeout {
            write_executable(&fixture.bin.join("timeout"), "#!/bin/sh\nexit 1\n");
        }
        let transport = fixture.transport();
        let client = JobClient::new(&transport);
        let hosts = [host("bounded", 1, false)];
        let sampler = Sampler::new(Duration::ZERO);
        let room = schedule::read_placement(&client, &hosts, Some(&sampler), &[]).await;
        assert_eq!(room.len(), 1);
        let recovery = &room[0]
            .sample
            .as_ref()
            .unwrap()
            .capacity_policy
            .as_ref()
            .unwrap()
            .recovery;
        assert_eq!(recovery.state, RecoveryState::Unknown);
        assert_eq!(
            recovery.error.as_deref(),
            Some(if numeric_timeout {
                "GPU recovery help query was truncated"
            } else {
                "numeric target timeout is unavailable"
            })
        );
    }
}

#[tokio::test(flavor = "current_thread")]
#[cfg_attr(not(target_os = "linux"), ignore = "needs GNU timeout")]
async fn folded_reads_probe_recovery_only_for_configured_or_measured_cards() {
    use spacedeck_core::jobs::JobClient;
    use spacedeck_core::schedule;
    use spacedeck_core::telemetry::Sampler;

    for discovered in [false, true] {
        let fixture = Fixture::new("no-cards-in-capabilities");
        let log = fixture.root.join("vendor.argv");
        let card = if discovered {
            "0, NVIDIA Fixture, 1024, 0, 0, 40, GPU-fresh"
        } else {
            ""
        };
        write_executable(
            &fixture.bin.join("nvidia-smi"),
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> {}\ncase \"$*\" in\n*--query-gpu=index,name,*) printf '%s\\n' '{}' ;;\n*--help-query-gpu*) printf '%s\\n' gpu_recovery_action ;;\n*--query-gpu=index,uuid,*) printf '%s\\n' '0, GPU-fresh, Reset' ;;\nesac\nexit 0\n",
                sh_quote(&log),
                card,
            ),
        );
        let transport = fixture.transport();
        let client = JobClient::new(&transport);
        let hosts = [host("cpu", 0, true)];
        let sampler = Sampler::new(Duration::ZERO);
        let room = schedule::read_placement(&client, &hosts, Some(&sampler), &[]).await;
        assert_eq!(room.len(), 1);
        let sample = room[0].sample.as_ref().unwrap();
        let policy = sample.capacity_policy.as_ref().unwrap();
        assert_eq!(sample.gpus.len(), usize::from(discovered));
        assert_eq!(
            policy.recovery.state,
            if discovered {
                RecoveryState::Unhealthy
            } else {
                RecoveryState::Unsupported
            }
        );
        assert_eq!(policy.warning.is_some(), discovered);
        let calls = fs::read_to_string(log).unwrap();
        assert!(calls.contains("--query-gpu=index,name,"));
        assert_eq!(calls.contains("--help-query-gpu"), discovered);
        assert_eq!(calls.contains("--query-gpu=index,uuid,"), discovered);
        assert!(!calls.lines().any(|line| line == "-q"));
    }
}

#[test]
fn explicit_slots_remain_with_a_warning_on_unhealthy_recovery() {
    let recovery = GpuRecovery {
        state: RecoveryState::Unhealthy,
        cards: vec![RecoveryCard {
            id: "GPU-0".to_owned(),
            state: RecoveryState::Unhealthy,
            reasons: vec!["gpu_recovery_action=Reset".to_owned()],
        }],
        error: None,
    };
    let policy = CapacityPolicy::for_host(&host("gpu", 2, true), recovery.clone());
    assert_eq!(policy.configured, 2);
    assert_eq!(policy.effective, 2);
    assert!(policy.warning.is_some());

    let undeclared = CapacityPolicy::for_host(&host("gpu", 0, true), recovery);
    assert_eq!(undeclared.effective, undeclared.configured);
    assert!(undeclared.warning.is_some());
}

const FAKE_NVIDIA_SMI: &str = r#"#!/bin/sh
case "$*" in
  *--help-query-gpu*)
    case "${RECOVERY_FIXTURE_MODE:-}" in
      fallback|duplicate_fallback_healthy|duplicate_fallback_unhealthy)
        exit 2
        ;;
    esac
    printf '%s\n' \
      '"gpu_recovery_action" - action' \
      '"remapped_rows.pending" - pending' \
      '"remapped_rows.failure" - failure' \
      '"retired_pages.pending" - pending'
    ;;
  *--query-gpu=index,uuid,gpu_recovery_action,remapped_rows.pending,remapped_rows.failure,retired_pages.pending*)
    case "${RECOVERY_FIXTURE_MODE:-}" in
      na) printf '%s\n' '0, GPU-na, N/A, [N/A], N/A, [N/A]' ;;
      malformed) printf '%s\n' '0, GPU-malformed, None, garbled, No' ;;
      garbled_action) printf '%s\n' '0, GPU-garbled, Maybe, No, No, No' ;;
      control) printf '0, GPU-\033[31m, None, No, No, No\n' ;;
      partial) printf '%s\n' '0, GPU-partial, None, No, No, No' ;;
      duplicate) printf '%s\n' '0, GPU-duplicate, None, No, No, No' '0, GPU-duplicate, None, No, No, No' ;;
      slow) sleep 30 ;;
      *) printf '%s\n' '0, GPU-healthy, None, No, No, No' '1, GPU-unhealthy, Reset, No, No, No' ;;
    esac
    ;;
  *-q*)
    if [ "${RECOVERY_FIXTURE_MODE:-}" = slow ]; then
      sleep 30
      exit 124
    fi
    case "${RECOVERY_FIXTURE_MODE:-}" in
      duplicate_fallback_healthy)
        printf '%s\n' \
          'NVIDIA-SMI 550.1    Driver Version: 550.1' \
          'Attached GPUs : 1' \
          'GPU 00000000:01:00.0' \
          '    UUID : GPU-fallback' \
          '    GPU Recovery Action : None' \
          '    Remapped Rows' \
          '        Correctable : 0' \
          '        Uncorrectable : 0' \
          '        Pending : No' \
          '        Pending : No' \
          '        Remapping Failure Occurred : No' \
          '    Retired Pages' \
          '        Single Bit ECC : 0' \
          '        Double Bit ECC : 0' \
          '        Pending Page Blacklist : No' \
          '    ECC Mode' \
          '        Pending : No' ;;
      duplicate_fallback_unhealthy)
        printf '%s\n' \
          'NVIDIA-SMI 550.1    Driver Version: 550.1' \
          'Attached GPUs : 1' \
          'GPU 00000000:01:00.0' \
          '    UUID : GPU-fallback' \
          '    GPU Recovery Action : None' \
          '    Remapped Rows' \
          '        Correctable : 0' \
          '        Uncorrectable : 0' \
          '        Pending : No' \
          '        Pending : Yes' \
          '        Remapping Failure Occurred : No' \
          '    Retired Pages' \
          '        Single Bit ECC : 0' \
          '        Double Bit ECC : 0' \
          '        Pending Page Blacklist : No' \
          '    ECC Mode' \
          '        Pending : No' ;;
      *)
        printf '%s\n' \
          'NVIDIA-SMI 550.1    Driver Version: 550.1' \
          'Attached GPUs : 1' \
          'GPU 00000000:01:00.0' \
          '    UUID : GPU-fallback' \
          '    GPU Recovery Action : None' \
          '    Remapped Rows' \
          '        Correctable : 0' \
          '        Uncorrectable : 0' \
          '        Pending : No' \
          '        Remapping Failure Occurred : Yes' \
          '    Retired Pages' \
          '        Single Bit ECC : 0' \
          '        Double Bit ECC : 0' \
          '        Pending Page Blacklist : No' \
          '    ECC Mode' \
          '        Pending : No' ;;
    esac
    ;;
  *) exit 2 ;;
esac
"#;
