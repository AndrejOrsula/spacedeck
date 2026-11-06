//! Regression coverage for target-side durable submission CAS.

#![cfg(all(feature = "system", target_os = "linux"))]
#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    clippy::too_many_lines
)]

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use spacedeck_core::inventory::Host;
use spacedeck_core::jobs::{JobClient, JobClientError};
use spacedeck_core::local::HostTransport;
use spacedeck_core::manifest::ManifestKind;
use spacedeck_core::schedule::{
    SilentObserver, SubmitError, SubmitOptions, submit_prepared_with_run_authority_and_hook,
};
use spacedeck_core::ssh::{SshConfigFile, SshTransport};
use spacedeck_core::token::{
    AuthorityClaim, SubmissionMember, SubmissionOptions, SubmissionRecord, TokenAuthority,
};
use spacedeck_core::transport::{
    BoxFuture, ExecOutcome, LocalTransport, Transport, TransportError,
};

fn host(name: &str, root: &Path) -> Host {
    Host {
        name: name.to_owned(),
        addr: name.to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        slots_explicit: false,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: Some(root.to_string_lossy().into_owned()),
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    }
}

fn options() -> SubmissionOptions {
    SubmissionOptions {
        allow_degraded: false,
        drain_to_completion: false,
        max_parallel: 1,
        max_tenants: None,
        retention_days: 0,
        log_cap_bytes: 4096,
        env_passthrough: Vec::new(),
    }
}

#[derive(Clone)]
struct AdmissionBarrierTransport {
    inner: Arc<HostTransport>,
    member_cas_barrier: Arc<tokio::sync::Barrier>,
    member_cas_released: Arc<AtomicBool>,
    member_cas_calls: Arc<AtomicUsize>,
    member_cas_successes: Arc<AtomicUsize>,
    launch_calls: Arc<AtomicUsize>,
    early_launch_calls: Arc<AtomicUsize>,
}

impl AdmissionBarrierTransport {
    fn new(inner: Arc<HostTransport>) -> Self {
        Self {
            inner,
            member_cas_barrier: Arc::new(tokio::sync::Barrier::new(2)),
            member_cas_released: Arc::new(AtomicBool::new(false)),
            member_cas_calls: Arc::new(AtomicUsize::new(0)),
            member_cas_successes: Arc::new(AtomicUsize::new(0)),
            launch_calls: Arc::new(AtomicUsize::new(0)),
            early_launch_calls: Arc::new(AtomicUsize::new(0)),
        }
    }
}

fn strict_transport() -> Arc<HostTransport> {
    Arc::new(HostTransport::from_ssh(SshTransport::new(
        SshConfigFile::default(),
        "fixture-user".to_owned(),
    )))
}

fn strict_local_host(name: &str, root: &Path) -> Host {
    let mut host = host(name, root);
    host.local = true;
    host
}

fn private_fixture_root(label: &str) -> std::path::PathBuf {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock")
        .as_nanos();
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-{label}-{}-{nonce}", std::process::id()));
    std::fs::create_dir(&root).expect("create exclusive fixture root");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
            .expect("restrict fixture root");
    }
    root
}

async fn establish_unlaunched_run(
    client: &JobClient<'_>,
    prepared: &spacedeck_core::schedule::PreparedSubmission,
    options: &SubmitOptions,
    authority: &TokenAuthority,
    inventory: &[Host],
) -> spacedeck_core::run::RunRecord {
    let interrupted = submit_prepared_with_run_authority_and_hook(
        client,
        prepared,
        options,
        authority,
        inventory,
        &SilentObserver,
        || async { Err::<(), _>(SubmitError::RunCoordinationRequired) },
    )
    .await
    .expect_err("setup hook interruption must stop before permit reservation");
    assert!(matches!(interrupted, SubmitError::RunCoordinationRequired));

    let run_id = spacedeck_core::schedule::submission_run_id(prepared, options).unwrap();
    let selected = client
        .read_run_with_authority(
            Some(authority),
            inventory,
            &prepared.manifest().manifest.name,
            &run_id,
        )
        .await
        .expect("read seeded run");
    let owner = spacedeck_core::token::TokenOwner::new_at(
        run_id.as_str(),
        Some(&selected.record.fingerprint),
        Some(selected.record.created_at_ms),
    )
    .unwrap();
    let identity = authority
        .token(options.token.as_deref().expect("fixture token"))
        .unwrap();
    let expected = client
        .read_submission_record_with_identity(authority, inventory, &identity, &owner)
        .await
        .unwrap()
        .expect("seeded submission progress");
    let mut completed = expected.clone();
    completed.mark_hook_completed().unwrap();
    client
        .store_submission_record_cas_with_identity(
            authority, inventory, &identity, &owner, &expected, &completed,
        )
        .await
        .expect("complete fixture hook before placement retry");
    selected.record
}

fn decoded_wire_script(command: &str) -> Option<Vec<u8>> {
    let (_, encoded) = command.split_once("SPACEDECK_SCRIPT_B64=")?;
    let encoded = encoded.split_once(" sh -c '")?.0;
    base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded).ok()
}

fn is_submission_record_store(command: &str) -> bool {
    decoded_wire_script(command).is_some_and(|script| {
        String::from_utf8_lossy(&script).contains("SD_LOCK=\"$SD_T/.submission.lock\"")
    })
}

fn is_launch_script(command: &str) -> bool {
    decoded_wire_script(command)
        .is_some_and(|script| String::from_utf8_lossy(&script).contains("if ! mkdir \"$SD_DIR\""))
}

fn is_member_admission_cas(stdin: Option<&[u8]>) -> bool {
    let Some(stdin) = stdin else {
        return false;
    };
    let Some(header_end) = stdin.iter().position(|byte| *byte == b'\n') else {
        return false;
    };
    let (header, body) = stdin.split_at(header_end);
    let body = &body[1..];
    let Some(length) = header
        .strip_prefix(b"SPACDECK_RUN_RECORD_V1 ")
        .and_then(|length| std::str::from_utf8(length).ok())
        .and_then(|length| length.parse::<usize>().ok())
    else {
        return false;
    };
    let Some(body) = body.get(..length) else {
        return false;
    };
    let Ok(record) = serde_json::from_slice::<serde_json::Value>(body) else {
        return false;
    };
    record.get("schema").and_then(serde_json::Value::as_str) == Some("spacedeck/run-v1")
        && record
            .get("permits")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|permits| {
                permits.len() == 1
                    && permits[0].get("state").and_then(serde_json::Value::as_str)
                        == Some("reserved")
            })
}

fn run_cas_succeeded(outcome: &ExecOutcome) -> bool {
    !outcome.truncated
        && outcome.exit == Some(0)
        && serde_json::from_str::<serde_json::Value>(&outcome.stdout).is_ok_and(|response| {
            response.get("result").and_then(serde_json::Value::as_str) == Some("ok")
        })
}

async fn await_exact_owned_job_quiescence(
    client: &JobClient<'_>,
    hosts: &[Host],
    run_id: &spacedeck_core::run::RunId,
    manifest_id: &str,
    job_id: &spacedeck_core::job::JobId,
) -> Result<(), String> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut last = "no poll attempted".to_owned();
    while tokio::time::Instant::now() < deadline {
        let mut rows = Vec::new();
        let mut poll_error = None;
        for host in hosts {
            match client
                .poll_scoped(host, &[], spacedeck_core::launch::PollScope::All)
                .await
            {
                Ok(report) => {
                    let boot_id = report.boot_id;
                    rows.extend(
                        report
                            .jobs
                            .into_iter()
                            .filter(|observation| &observation.id == job_id)
                            .map(|observation| (host.name.as_str(), boot_id.clone(), observation)),
                    );
                }
                Err(error) => poll_error = Some(format!("{}: {error}", host.name)),
            }
        }
        if let Some(error) = poll_error {
            last = format!("poll incomplete: {error}");
        } else if rows.len() != 1 {
            last = format!("expected one exact job observation, found {}", rows.len());
        } else {
            let (host, boot_id, observation) = &rows[0];
            let quiescent = observation.run_id.as_ref() == Some(run_id)
                && observation.run_id_error.is_none()
                && observation.manifest.as_deref() == Some(manifest_id)
                && observation.liveness_error.is_none()
                && !observation.group_alive
                && !observation.supervisor_alive
                && observation.reconcile(boot_id).is_terminal();
            if quiescent {
                return Ok(());
            }
            last = format!("job {job_id} on {host} is not proven quiescent: {observation:?}");
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    Err(last)
}

impl Transport for AdmissionBarrierTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let member_admission = is_member_admission_cas(stdin);
        let launch = is_launch_script(command);
        let inner = Arc::clone(&self.inner);
        let member_cas_barrier = Arc::clone(&self.member_cas_barrier);
        let member_cas_released = Arc::clone(&self.member_cas_released);
        let member_cas_calls = Arc::clone(&self.member_cas_calls);
        let member_cas_successes = Arc::clone(&self.member_cas_successes);
        let launch_calls = Arc::clone(&self.launch_calls);
        let early_launch_calls = Arc::clone(&self.early_launch_calls);
        Box::pin(async move {
            if member_admission {
                member_cas_calls.fetch_add(1, Ordering::SeqCst);
                member_cas_barrier.wait().await;
            }
            if launch {
                launch_calls.fetch_add(1, Ordering::SeqCst);
                if !member_cas_released.load(Ordering::SeqCst) {
                    early_launch_calls.fetch_add(1, Ordering::SeqCst);
                }
            }
            let outcome = inner.exec(host, command, stdin).await;
            if member_admission && outcome.as_ref().is_ok_and(run_cas_succeeded) {
                member_cas_successes.fetch_add(1, Ordering::SeqCst);
                member_cas_released.store(true, Ordering::SeqCst);
            }
            outcome
        })
    }

    fn approval_identity(&self, host: &Host) -> Result<serde_json::Value, TransportError> {
        self.inner.approval_identity(host)
    }
}

struct SignalSubmissionTransport {
    inner: LocalTransport,
    private_bin: std::path::PathBuf,
    outcomes: Arc<std::sync::Mutex<Vec<ExecOutcome>>>,
}

impl Transport for SignalSubmissionTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let submission_store = is_submission_record_store(command);
        let outcomes = Arc::clone(&self.outcomes);
        let command = if submission_store {
            format!("PATH='{}':$PATH {command}", self.private_bin.display())
        } else {
            command.to_owned()
        };
        Box::pin(async move {
            let outcome = self.inner.exec(host, &command, stdin).await;
            if submission_store && let Ok(outcome) = &outcome {
                outcomes
                    .lock()
                    .expect("submission signal result log")
                    .push(outcome.clone());
            }
            outcome
        })
    }
}

#[tokio::test]
async fn concurrent_progress_writers_have_one_cas_winner() {
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-submission-cas-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let target = host("authority", &root);
    let inventory = vec![target];
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .expect("machine id")
        .trim()
        .to_owned();
    let authority = TokenAuthority::new("authority", machine_id, "cas-test").unwrap();
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    let submission_id = "a".repeat(64);
    let fingerprint = "b".repeat(64);
    let claim = client
        .claim_token_with_authority(
            &authority,
            &inventory,
            "cas-token",
            &submission_id,
            &fingerprint,
        )
        .await
        .expect("claim");
    let owner = match claim {
        AuthorityClaim::Won(owner) => owner,
        other => panic!("unexpected claim: {other:?}"),
    };
    let record = SubmissionRecord::new_with_candidates(
        &submission_id,
        "cas-manifest",
        ManifestKind::Matrix,
        &fingerprint,
        owner.created_at_ms.expect("claim timestamp"),
        options(),
        vec!["authority".to_owned()],
        vec![SubmissionMember::new("matrix:0", 0)],
    )
    .unwrap();
    client
        .store_submission_record(&authority, &inventory, "cas-token", &owner, &record)
        .await
        .expect("initial record");
    let duplicate = client
        .store_submission_record(&authority, &inventory, "cas-token", &owner, &record)
        .await
        .expect_err("initial publication must require an absent record");
    assert!(matches!(
        duplicate,
        JobClientError::SubmissionRecordConflict { expected, .. } if expected == "absent"
    ));
    let expected = client
        .read_submission_record(&authority, &inventory, "cas-token", &owner)
        .await
        .expect("read record")
        .expect("record exists");
    let mut running = expected.clone();
    running.mark_hook_running().unwrap();

    let (first, second) = tokio::join!(
        client.store_submission_record_cas(
            &authority,
            &inventory,
            "cas-token",
            &owner,
            &expected,
            &running,
        ),
        client.store_submission_record_cas(
            &authority,
            &inventory,
            "cas-token",
            &owner,
            &expected,
            &running,
        ),
    );
    let outcomes = [first, second];
    assert_eq!(outcomes.iter().filter(|result| result.is_ok()).count(), 1);
    assert_eq!(
        outcomes
            .iter()
            .filter(|result| matches!(result, Err(JobClientError::SubmissionRecordConflict { .. })))
            .count(),
        1
    );
    let stored = client
        .read_submission_record(&authority, &inventory, "cas-token", &owner)
        .await
        .expect("read winner")
        .expect("winner record");
    assert_eq!(stored.progress.hook, running.progress.hook);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn submission_record_timeout_preserves_lock_owned_by_another_writer() {
    let root = private_fixture_root("submission-lock-timeout");
    let target = host("authority", &root);
    let inventory = vec![target.clone()];
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .expect("machine id")
        .trim()
        .to_owned();
    let authority =
        TokenAuthority::new("authority", machine_id, "submission-lock-timeout").unwrap();
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    let submission_id = "e".repeat(64);
    let fingerprint = "f".repeat(64);
    let claim = client
        .claim_token_with_authority(
            &authority,
            &inventory,
            "submission-lock-timeout-token",
            &submission_id,
            &fingerprint,
        )
        .await
        .expect("claim token");
    let owner = match claim {
        AuthorityClaim::Won(owner) => owner,
        other => panic!("unexpected claim: {other:?}"),
    };
    let record = SubmissionRecord::new_with_candidates(
        &submission_id,
        "submission-lock-timeout-manifest",
        ManifestKind::Matrix,
        &fingerprint,
        owner.created_at_ms.expect("claim timestamp"),
        options(),
        vec!["authority".to_owned()],
        vec![SubmissionMember::new("matrix:0", 0)],
    )
    .unwrap();
    let context = client.context(&target).await.expect("target context");
    let identity = authority.token("submission-lock-timeout-token").unwrap();
    let token_dir = Path::new(context.state_root.path())
        .join("tokens")
        .join(&identity.digest);
    let lock = token_dir.join(".submission.lock");
    std::fs::create_dir(&lock).expect("create competing writer lock");
    let owner_marker = token_dir.join(".submission.lock.owner");
    std::fs::write(&owner_marker, b"held by competing writer\n")
        .expect("write adjacent lock owner marker");

    let started = std::time::Instant::now();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(12),
        client.store_submission_record(
            &authority,
            &inventory,
            "submission-lock-timeout-token",
            &owner,
            &record,
        ),
    )
    .await
    .expect("bounded target lock retries");
    assert!(
        matches!(
            result,
            Err(JobClientError::SubmissionRecordUnavailable { .. })
        ),
        "held submission lock must report unavailable: {result:?}"
    );
    assert!(
        started.elapsed() >= std::time::Duration::from_secs(4),
        "test did not reach the production lock timeout: {:?}",
        started.elapsed()
    );
    let lock_remains_empty =
        lock.is_dir() && std::fs::read_dir(&lock).is_ok_and(|mut entries| entries.next().is_none());
    let owner_marker_contents = std::fs::read(&owner_marker);
    std::fs::remove_dir_all(root).expect("remove private fixture root");
    assert!(
        lock_remains_empty,
        "timeout cleanup removed or altered another writer's empty lock"
    );
    assert_eq!(
        owner_marker_contents.expect("competing writer marker survives"),
        b"held by competing writer\n"
    );
}

#[tokio::test]
async fn submission_record_signal_exits_before_reporting_stored() {
    let root = private_fixture_root("submission-lock-signal");
    let private_bin = root.join("bin");
    std::fs::create_dir(&private_bin).expect("create private command directory");
    let real_python = std::env::split_paths(&std::env::var_os("PATH").expect("PATH"))
        .map(|path| path.join("python3"))
        .find(|path| path.is_file())
        .expect("find target Python helper");
    let fake_python = private_bin.join("python3");
    std::fs::write(
        &fake_python,
        format!(
            "#!/bin/sh\nif [ \"${{3-}}\" = publish ]; then kill -TERM \"$PPID\"; fi\nexec '{}' \"$@\"\n",
            real_python.display()
        ),
    )
    .expect("write scoped Python signaler");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_python, std::fs::Permissions::from_mode(0o700))
            .expect("make scoped Python executable");
    }

    let target = host("authority", &root);
    let inventory = vec![target.clone()];
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .expect("machine id")
        .trim()
        .to_owned();
    let authority = TokenAuthority::new("authority", machine_id, "submission-lock-signal").unwrap();
    let outcomes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let transport = SignalSubmissionTransport {
        inner: LocalTransport::new(),
        private_bin,
        outcomes: Arc::clone(&outcomes),
    };
    let client = JobClient::new(&transport);
    let submission_id = "a".repeat(64);
    let fingerprint = "b".repeat(64);
    let claim = client
        .claim_token_with_authority(
            &authority,
            &inventory,
            "submission-lock-signal-token",
            &submission_id,
            &fingerprint,
        )
        .await
        .expect("claim token");
    let owner = match claim {
        AuthorityClaim::Won(owner) => owner,
        other => panic!("unexpected claim: {other:?}"),
    };
    let record = SubmissionRecord::new_with_candidates(
        &submission_id,
        "submission-lock-signal-manifest",
        ManifestKind::Matrix,
        &fingerprint,
        owner.created_at_ms.expect("claim timestamp"),
        options(),
        vec!["authority".to_owned()],
        vec![SubmissionMember::new("matrix:0", 0)],
    )
    .unwrap();

    let result = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        client.store_submission_record(
            &authority,
            &inventory,
            "submission-lock-signal-token",
            &owner,
            &record,
        ),
    )
    .await
    .expect("signalled submission store returned promptly");
    let outcomes = outcomes
        .lock()
        .expect("submission signal result log")
        .clone();
    assert_eq!(outcomes.len(), 1, "submission store script was exercised");
    assert!(
        !outcomes[0].truncated,
        "submission store output was truncated: {:?}",
        outcomes[0]
    );
    let reported_stored = outcomes[0].exit == Some(0)
        && outcomes[0]
            .stdout
            .lines()
            .any(|line| line == "result=stored");
    assert!(
        !reported_stored,
        "SIGTERM handler returned to the protected submission store script: {:?}",
        outcomes[0]
    );
    assert!(
        matches!(
            result,
            Err(JobClientError::SubmissionRecordUnavailable { .. })
        ),
        "submission store reported success after SIGTERM: {result:?}"
    );
    std::fs::remove_dir_all(root).expect("remove private submission signal fixture");
}

#[tokio::test]
async fn concurrent_admissions_with_different_host_choices_have_one_cas_winner() {
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-submission-admission-cas-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let target = host("authority", &root);
    let inventory = vec![target];
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .expect("machine id")
        .trim()
        .to_owned();
    let authority = TokenAuthority::new("authority", machine_id, "admission-cas").unwrap();
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    let submission_id = "c".repeat(64);
    let fingerprint = "d".repeat(64);
    let claim = client
        .claim_token_with_authority(
            &authority,
            &inventory,
            "admission-cas-token",
            &submission_id,
            &fingerprint,
        )
        .await
        .expect("claim");
    let owner = match claim {
        AuthorityClaim::Won(owner) => owner,
        other => panic!("unexpected claim: {other:?}"),
    };
    let mut record = SubmissionRecord::new_with_candidates(
        &submission_id,
        "admission-cas-manifest",
        ManifestKind::Matrix,
        &fingerprint,
        owner.created_at_ms.expect("claim timestamp"),
        options(),
        vec!["worker-b".to_owned(), "worker-a".to_owned()],
        vec![SubmissionMember::new("matrix:0", 0)],
    )
    .unwrap();
    record.mark_hook_running().unwrap();
    record.mark_hook_completed().unwrap();
    client
        .store_submission_record(
            &authority,
            &inventory,
            "admission-cas-token",
            &owner,
            &record,
        )
        .await
        .expect("initial record");
    let expected = client
        .read_submission_record(&authority, &inventory, "admission-cas-token", &owner)
        .await
        .expect("read record")
        .expect("record exists");
    let mut first = expected.clone();
    first
        .mark_member_admitted(
            "matrix:0",
            "worker-b",
            &["worker-b".to_owned(), "worker-a".to_owned()],
        )
        .unwrap();
    let mut second = expected.clone();
    second
        .mark_member_admitted(
            "matrix:0",
            "worker-a",
            &["worker-b".to_owned(), "worker-a".to_owned()],
        )
        .unwrap();

    let (first_result, second_result) = tokio::join!(
        client.store_submission_record_cas(
            &authority,
            &inventory,
            "admission-cas-token",
            &owner,
            &expected,
            &first,
        ),
        client.store_submission_record_cas(
            &authority,
            &inventory,
            "admission-cas-token",
            &owner,
            &expected,
            &second,
        ),
    );
    let outcomes = [first_result, second_result];
    assert_eq!(outcomes.iter().filter(|result| result.is_ok()).count(), 1);
    assert_eq!(
        outcomes
            .iter()
            .filter(|result| matches!(result, Err(JobClientError::SubmissionRecordConflict { .. })))
            .count(),
        1
    );
    let stored = client
        .read_submission_record(&authority, &inventory, "admission-cas-token", &owner)
        .await
        .expect("read winner")
        .expect("winner record");
    let pinned = stored
        .admission
        .as_ref()
        .and_then(|admission| admission.members.first())
        .and_then(|member| member.host.as_deref());
    assert!(
        matches!(pinned, Some("worker-a" | "worker-b")),
        "{stored:?}"
    );
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn concurrent_narrowed_retries_admit_before_either_target_launches() {
    let root = private_fixture_root("submission-scheduler");
    let authority_root = root.join("authority");
    let worker_root = root.join("worker");
    let authority_host = strict_local_host("authority", &authority_root);
    let worker_host = strict_local_host("worker", &worker_root);
    let inventory = vec![authority_host.clone(), worker_host.clone()];
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .expect("machine id")
        .trim()
        .to_owned();
    let authority = TokenAuthority::new("authority", machine_id, "scheduler-race").unwrap();
    let transport = AdmissionBarrierTransport::new(strict_transport());
    let setup_client = JobClient::new(&transport);
    let manifest_text = r#"
[manifest]
name = "scheduler-race"
on = "@all"

[job]
command = ["true"]

[matrix]
seed = ["one"]
"#;
    let full = spacedeck_core::schedule::prepare_submission(
        manifest_text,
        None,
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(inventory.clone()),
    )
    .unwrap();
    let authority_only = spacedeck_core::schedule::prepare_submission(
        manifest_text,
        None,
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(vec![authority_host.clone()]),
    )
    .unwrap();
    let worker_only = spacedeck_core::schedule::prepare_submission(
        manifest_text,
        None,
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(vec![worker_host.clone()]),
    )
    .unwrap();
    let options = SubmitOptions {
        token: Some("scheduler-race-token".to_owned()),
        drain_to_completion: false,
        concurrency: 1,
        ..SubmitOptions::default()
    };
    let run =
        establish_unlaunched_run(&setup_client, &full, &options, &authority, &inventory).await;

    let first_client = JobClient::new(&transport);
    let second_client = JobClient::new(&transport);
    let first = submit_prepared_with_run_authority_and_hook(
        &first_client,
        &authority_only,
        &options,
        &authority,
        &inventory,
        &SilentObserver,
        || async { Ok::<(), SubmitError>(()) },
    );
    let second = submit_prepared_with_run_authority_and_hook(
        &second_client,
        &worker_only,
        &options,
        &authority,
        &inventory,
        &SilentObserver,
        || async { Ok::<(), SubmitError>(()) },
    );
    let (first, second) = Box::pin(tokio::time::timeout(
        std::time::Duration::from_secs(30),
        async { tokio::join!(first, second) },
    ))
    .await
    .expect("both clients reached the admission barrier");
    let first = first.expect("first retry returns its coordinated report");
    let second = second.expect("CAS loser returns a deferred coordinated report");
    assert_eq!(first.run_id, run.run_id, "first token retry reused its run");
    assert_eq!(
        second.run_id, run.run_id,
        "second token retry reused its run"
    );
    let (first_report, second_report) = match (&first.outcome, &second.outcome) {
        (
            spacedeck_core::schedule::SubmittedSubmission::Matrix(first),
            spacedeck_core::schedule::SubmittedSubmission::Matrix(second),
        ) => (first, second),
        other => panic!("both coordinated retries must return matrix reports: {other:?}"),
    };
    let launched_count = |report: &spacedeck_core::schedule::SubmitReport| {
        report.report.finished.len() + report.report.running.len()
    };
    assert_eq!(
        launched_count(first_report) + launched_count(second_report),
        1,
        "the two valid reports must account for exactly one placement"
    );
    assert_eq!(
        first_report.report.unplaced.len() + second_report.report.unplaced.len(),
        0,
        "the losing host choice is deferred, not recorded as permanent unplaced work"
    );
    assert_eq!(
        transport.member_cas_calls.load(Ordering::SeqCst),
        2,
        "both clients must reach the durable member admission before launch"
    );
    assert_eq!(
        transport.member_cas_successes.load(Ordering::SeqCst),
        1,
        "exactly one run-permit CAS must report durable success"
    );
    assert_eq!(
        transport.launch_calls.load(Ordering::SeqCst),
        1,
        "the CAS loser must never invoke the target launch path"
    );
    assert_eq!(
        transport.early_launch_calls.load(Ordering::SeqCst),
        0,
        "a target launch before member admission would violate the scheduler fence"
    );
    assert_eq!(
        first_client
            .list_runs_with_authority(Some(&authority), &inventory, "scheduler-race")
            .await
            .expect("inspect coordinated run catalog")
            .len(),
        1
    );
    let jobs = first_client
        .jobs_of_manifest_strict(&inventory, "scheduler-race", std::time::Duration::ZERO)
        .await
        .expect("inspect target records");
    assert_eq!(
        jobs.len(),
        1,
        "one member payload may exist across both roots"
    );
    assert!(
        ["authority", "worker"].contains(&jobs[0].0.as_str()),
        "{jobs:?}"
    );
    let durable = first_client
        .read_run_with_authority(
            Some(&authority),
            &inventory,
            "scheduler-race",
            &first.run_id,
        )
        .await
        .expect("read successful run permit")
        .record;
    let permit = durable
        .permits
        .iter()
        .find(|permit| permit.member_id == "matrix:0")
        .expect("durable member permit");
    assert_eq!(jobs[0].0, permit.host, "launch used the durable permit pin");
    let (winning_report, losing_report) = match permit.host.as_str() {
        "authority" => (first_report, second_report),
        "worker" => (second_report, first_report),
        other => panic!("permit selected an unknown host {other:?}"),
    };
    assert_eq!(
        launched_count(winning_report),
        1,
        "pinned client reports its launch"
    );
    let launched = winning_report
        .report
        .finished
        .iter()
        .chain(&winning_report.report.running)
        .next()
        .expect("pinned client launch outcome");
    assert_eq!(launched.host, permit.host);
    assert_eq!(launched.id.as_str(), permit.job_id);
    assert_eq!(
        launched_count(losing_report),
        0,
        "CAS loser reports no launched point"
    );
    let expected_job = spacedeck_core::token::stable_job_id(
        durable.run_id.as_str(),
        "matrix:0",
        durable.created_at_ms,
    );
    assert_eq!(permit.job_id, expected_job.to_string());
    await_exact_owned_job_quiescence(
        &first_client,
        &inventory,
        &durable.run_id,
        "scheduler-race",
        &expected_job,
    )
    .await
    .expect("poll exact owned job to terminal, group-free quiescence before cleanup");
    std::fs::remove_dir_all(root).expect("remove proven fixture root");
}

#[tokio::test]
async fn an_excluded_unlaunched_pin_is_unplaced_without_target_mutation() {
    let root = private_fixture_root("submission-excluded-pin");
    let authority_root = root.join("authority");
    let worker_root = root.join("worker");
    let authority_host = strict_local_host("authority", &authority_root);
    let worker_host = strict_local_host("worker", &worker_root);
    let inventory = vec![authority_host.clone(), worker_host.clone()];
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .expect("machine id")
        .trim()
        .to_owned();
    let authority = TokenAuthority::new("authority", machine_id, "excluded-pin").unwrap();
    let setup_transport = strict_transport();
    let manifest_text = r#"
[manifest]
name = "excluded-pin"
on = "@all"

[matrix]
seed = ["one"]

[job]
command = ["true"]
"#;
    let full = spacedeck_core::schedule::prepare_submission(
        manifest_text,
        None,
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(inventory.clone()),
    )
    .unwrap();
    let authority_only = spacedeck_core::schedule::prepare_submission(
        manifest_text,
        None,
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(vec![authority_host.clone()]),
    )
    .unwrap();
    let options = SubmitOptions {
        token: Some("excluded-pin-token".to_owned()),
        drain_to_completion: true,
        concurrency: 1,
        ..SubmitOptions::default()
    };

    let setup_client = JobClient::new(setup_transport.as_ref());
    let mut run =
        establish_unlaunched_run(&setup_client, &full, &options, &authority, &inventory).await;
    // Persist a run permit before the retry. Its worker pin lies outside the
    // narrowed candidate set and remains unlaunched.
    let next = run.clone();
    let job_id =
        spacedeck_core::token::stable_job_id(run.run_id.as_str(), "matrix:0", run.created_at_ms);
    assert!(matches!(
        run.reserve_member("matrix:0", job_id.as_str(), "worker", 1)
            .unwrap(),
        spacedeck_core::run::RunReserveResult::Acquired { .. }
    ));
    setup_client
        .compare_exchange_run_with_authority(
            Some(&authority),
            &inventory,
            &run.manifest_id,
            &run.run_id,
            &next,
            &run,
        )
        .await
        .expect("durable run permit");
    let pinned_record = run.clone();

    // The setup CAS above is not part of the retry under test.
    let transport = AdmissionBarrierTransport::new(strict_transport());
    transport.member_cas_calls.store(0, Ordering::SeqCst);
    transport.launch_calls.store(0, Ordering::SeqCst);

    let retry_client = JobClient::new(&transport);
    let hook_called = Arc::new(AtomicBool::new(false));
    let hook_called_by_retry = Arc::clone(&hook_called);
    let submitted = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        submit_prepared_with_run_authority_and_hook(
            &retry_client,
            &authority_only,
            &options,
            &authority,
            &inventory,
            &SilentObserver,
            move || async move {
                hook_called_by_retry.store(true, Ordering::SeqCst);
                Ok::<(), SubmitError>(())
            },
        ),
    )
    .await
    .expect("excluded pin retry did not return promptly")
    .expect("retry");
    let report = match submitted.outcome {
        spacedeck_core::schedule::SubmittedSubmission::Matrix(report) => report.report,
        other => panic!("unexpected coordinated result {other:?}"),
    };
    assert_eq!(report.finished.len(), 0, "{report:?}");
    assert_eq!(report.running.len(), 0, "{report:?}");
    assert_eq!(report.unplaced.len(), 1, "{report:?}");
    assert_eq!(report.unplaced[0].0, 0);
    assert!(
        report.unplaced[0]
            .1
            .contains("outside the current host selection"),
        "{report:?}"
    );
    assert_eq!(transport.member_cas_calls.load(Ordering::SeqCst), 0);
    assert_eq!(transport.launch_calls.load(Ordering::SeqCst), 0);
    assert!(
        !hook_called.load(Ordering::SeqCst),
        "excluded retry ran its hook"
    );

    let stored = retry_client
        .read_run_with_authority(
            Some(&authority),
            &inventory,
            "excluded-pin",
            &pinned_record.run_id,
        )
        .await
        .expect("read retry record")
        .record;
    assert_eq!(
        stored, pinned_record,
        "excluded retry changed durable record"
    );
    assert_eq!(stored.permits[0].host, "worker");
    assert_eq!(
        stored.permits[0].state,
        spacedeck_core::run::RunPermitState::Reserved
    );
    assert!(!worker_root.exists(), "excluded target state was created");

    std::fs::remove_dir_all(root).expect("remove proven fixture root");
}
