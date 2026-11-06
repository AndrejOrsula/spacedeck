//! Regression coverage for bounded job client protocols.

#![cfg(all(feature = "system", target_os = "linux"))]
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use spacedeck_core::gang::GangPlan;
use spacedeck_core::inventory::Host;
use spacedeck_core::job::{JobStatus, StateRoot};
use spacedeck_core::jobs::{JobClient, JobClientError, SubmitRequest};
use spacedeck_core::launch::MANIFEST_FRAME_CEILING;
use spacedeck_core::local::HostTransport;
use spacedeck_core::manifest::RenderedCommand;
use spacedeck_core::ssh::{SshConfigFile, SshTransport};
use spacedeck_core::token::{AuthorityClaim, TokenAuthority};
use spacedeck_core::transport::{
    BoxFuture, ExecOutcome, LocalTransport, Transport, TransportError,
};

type RecordedCalls = Arc<Mutex<Vec<(String, Option<Vec<u8>>)>>>;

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

fn explicit_local_transport() -> Arc<HostTransport> {
    Arc::new(HostTransport::from_ssh(SshTransport::new(
        SshConfigFile::default(),
        "fixture-user".to_owned(),
    )))
}

fn capability_answer(machine_id: &str) -> String {
    format!(
        "uname=Linux x86_64\n\
         host=authority\n\
         sh=yes\n\
         setsid=yes\n\
         setsid_wait=yes\n\
         base64=-d\n\
         sha256=sha256sum\n\
         proc=yes\n\
         machine_id={machine_id}\n\
         boot_id=boot-a\n\
         home_fstype=ext4\n\
         home_dev=/dev/test\n\
         linger=yes\n\
         kill_user_processes=false\n\
         kill_user_conf=no\n\
         gpu=none\n\
         nproc=2\n\
         path=/usr/bin:/bin\n\
         home=/tmp\n"
    )
}

#[derive(Debug, Clone)]
struct TenantClaimAttempt {
    elapsed: Duration,
    outcome: Result<ExecOutcome, TransportError>,
}

struct TenantRaceTransport {
    inner: LocalTransport,
    claims: Arc<Mutex<Vec<TenantClaimAttempt>>>,
}

struct SignalTenantTransport {
    inner: LocalTransport,
    private_bin: PathBuf,
    claims: Arc<Mutex<Vec<ExecOutcome>>>,
}

fn is_tenant_claim(command: &str) -> bool {
    decoded_wire_script(command).is_some_and(|script| script.contains("SD_LOCK="))
}

impl Transport for TenantRaceTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let tenant_claim = is_tenant_claim(command);
        let claims = Arc::clone(&self.claims);
        let started = Instant::now();
        Box::pin(async move {
            let outcome = self.inner.exec(host, command, stdin).await;
            if tenant_claim {
                claims
                    .lock()
                    .expect("tenant claim log")
                    .push(TenantClaimAttempt {
                        elapsed: started.elapsed(),
                        outcome: outcome.clone(),
                    });
            }
            outcome
        })
    }
}

impl Transport for SignalTenantTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let tenant_claim = is_tenant_claim(command);
        let claims = Arc::clone(&self.claims);
        let command = if tenant_claim {
            format!("PATH='{}':$PATH {command}", self.private_bin.display())
        } else {
            command.to_owned()
        };
        Box::pin(async move {
            let outcome = self.inner.exec(host, &command, stdin).await;
            if tenant_claim && let Ok(outcome) = &outcome {
                claims
                    .lock()
                    .expect("tenant signal claim log")
                    .push(outcome.clone());
            }
            outcome
        })
    }
}

struct TenantRaceCleanup {
    root: PathBuf,
    gate: PathBuf,
    armed: bool,
}

impl TenantRaceCleanup {
    fn new(root: PathBuf, gate: PathBuf) -> Self {
        Self {
            root,
            gate,
            armed: true,
        }
    }

    fn release(&self) {
        let _ = std::fs::write(&self.gate, b"release\n");
    }

    fn try_remove(&mut self) -> bool {
        let quiesced = wait_for_no_active_jobs(&self.root, Duration::from_secs(5));
        if quiesced {
            let _ = std::fs::remove_dir_all(&self.root);
        } else {
            eprintln!(
                "tenant race cleanup retained uncertain target state at {}",
                self.root.display()
            );
        }
        self.armed = false;
        quiesced
    }

    fn finish(mut self) {
        self.release();
        assert!(
            self.try_remove(),
            "tenant race target did not reach terminal cleanup"
        );
    }
}

impl Drop for TenantRaceCleanup {
    fn drop(&mut self) {
        if self.armed {
            self.release();
            self.try_remove();
        }
    }
}

fn target_has_no_active_jobs(root: &Path) -> Option<bool> {
    // The launch-owned active index is removed only after the supervisor has
    // reached terminal state and released the job's leases.
    let machines = match std::fs::read_dir(root) {
        Ok(machines) => machines,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Some(true),
        Err(_) => return None,
    };
    for machine in machines {
        let machine = machine.ok()?;
        if !machine.file_type().ok()?.is_dir() {
            continue;
        }
        let active = machine.path().join("active");
        match std::fs::read_dir(active) {
            Ok(mut entries) => match entries.next() {
                None => {}
                Some(Ok(_)) => return Some(false),
                Some(Err(_)) => return None,
            },
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return None,
        }
    }
    Some(true)
}

fn wait_for_no_active_jobs(root: &Path, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        match target_has_no_active_jobs(root) {
            Some(true) => return true,
            None => return false,
            Some(false) if Instant::now() >= deadline => return false,
            Some(false) => {}
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn child_names(path: &Path) -> Vec<String> {
    let mut names = std::fs::read_dir(path)
        .expect("target state directory")
        .map(|entry| {
            entry
                .expect("target state entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect::<Vec<_>>();
    names.sort();
    names
}

struct Recording {
    calls: RecordedCalls,
    result: ExecOutcome,
}

struct LaunchCountingLocal {
    inner: Arc<HostTransport>,
    launches: Arc<AtomicBool>,
}

impl Transport for LaunchCountingLocal {
    fn approval_identity(&self, host: &Host) -> Result<serde_json::Value, TransportError> {
        self.inner.approval_identity(host)
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        if decoded_wire_script(command)
            .is_some_and(|script| script.contains("if ! mkdir \"$SD_DIR\""))
        {
            self.launches.store(true, Ordering::SeqCst);
        }
        self.inner.exec(host, command, stdin)
    }
}

impl Transport for Recording {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let calls = Arc::clone(&self.calls);
        let result = self.result.clone();
        let command = command.to_owned();
        let stdin = stdin.map(<[u8]>::to_vec);
        let host_name = host.name.clone();
        Box::pin(async move {
            let is_probe = stdin.is_none() && calls.lock().expect("recording lock").is_empty();
            let answer = if is_probe {
                ExecOutcome {
                    exit: Some(0),
                    stdout: capability_answer("machine-a"),
                    stderr: String::new(),
                    truncated: false,
                }
            } else {
                result
            };
            calls.lock().expect("recording lock").push((command, stdin));
            if answer.exit.is_none() {
                return Err(TransportError::ExecFailed {
                    host: host_name,
                    message: "synthetic no status".to_owned(),
                });
            }
            Ok(answer)
        })
    }
}

struct GangRecording {
    calls: RecordedCalls,
    rank_ids: Vec<String>,
    launches: Arc<Mutex<usize>>,
}

impl Transport for GangRecording {
    fn exec<'a>(
        &'a self,
        _host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let calls = Arc::clone(&self.calls);
        let rank_ids = self.rank_ids.clone();
        let launches = Arc::clone(&self.launches);
        let command = command.to_owned();
        let stdin = stdin.map(<[u8]>::to_vec);
        Box::pin(async move {
            let call_number = calls.lock().expect("recording lock").len();
            let is_probe = stdin.is_none() && call_number == 0;
            let is_hostfile = stdin
                .as_deref()
                .and_then(|bytes| std::str::from_utf8(bytes).ok())
                .is_some_and(|text| {
                    !text.trim().is_empty()
                        && text.lines().all(|line| {
                            let mut fields = line.split_whitespace();
                            fields.next().is_some_and(|field| !field.is_empty())
                                && fields
                                    .next()
                                    .is_some_and(|field| field.starts_with("slots="))
                                && fields.next().is_none()
                        })
                });
            let stdout = if is_probe {
                capability_answer("machine-a")
            } else if is_hostfile {
                String::new()
            } else if stdin.is_none() {
                "result=absent\n".to_owned()
            } else {
                let mut index = launches.lock().expect("launch counter");
                let id = rank_ids
                    .get(*index)
                    .expect("one launch acknowledgement per rank");
                *index += 1;
                format!("job_id={id}\n")
            };
            calls.lock().expect("recording lock").push((command, stdin));
            Ok(ExecOutcome {
                exit: Some(0),
                stdout,
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

struct FailFirstRankLaunch {
    inner: LocalTransport,
    launches: Arc<Mutex<usize>>,
    failed: Arc<AtomicBool>,
    cancellation_after_failure: Arc<AtomicBool>,
}

struct UncertainGangCleanup {
    inner: GangRecording,
    launches: std::sync::atomic::AtomicUsize,
    failed: AtomicBool,
}

impl Transport for UncertainGangCleanup {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(async move {
            if stdin.is_some_and(|bytes| bytes.contains(&0))
                && self.launches.fetch_add(1, Ordering::SeqCst) == 1
            {
                self.failed.store(true, Ordering::SeqCst);
                return Ok(ExecOutcome {
                    exit: Some(1),
                    stderr: "injected second-rank launch failure".to_owned(),
                    ..ExecOutcome::default()
                });
            }
            if self.failed.load(Ordering::SeqCst) && stdin.is_none() {
                let id = spacedeck_core::job::JobId::parse(&self.inner.rank_ids[0])
                    .expect("rank job id");
                let state_root = StateRoot::under(
                    host.state_root.as_deref().expect("test state root"),
                    "machine-a",
                );
                // The metadata read: the one script that names this rank's
                // `meta.json` and can answer that it is absent.
                let metadata_path = format!("{}/meta.json", state_root.job_dir(&id));
                let is_metadata_read = decoded_wire_script(command).is_some_and(|script| {
                    script.contains(&metadata_path) && script.contains("spacedeck-meta=absent")
                });
                if is_metadata_read {
                    return Ok(ExecOutcome {
                        exit: Some(0),
                        stdout: serde_json::json!({
                            "schema": spacedeck_core::contract::SCHEMA,
                            "job_id": self.inner.rank_ids[0],
                            "host": host.name,
                            "owner": "test",
                            "submitted_at": "2023-11-14T22:13:20Z",
                            "log_cap_bytes": 4096
                        })
                        .to_string(),
                        ..ExecOutcome::default()
                    });
                }
                return Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: "result=indeterminate\n".to_owned(),
                    ..ExecOutcome::default()
                });
            }
            self.inner.exec(host, command, stdin).await
        })
    }
}

impl Transport for FailFirstRankLaunch {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let inner = &self.inner;
        let launches = Arc::clone(&self.launches);
        let failed = Arc::clone(&self.failed);
        let cancellation_after_failure = Arc::clone(&self.cancellation_after_failure);
        let rank_launch = stdin.is_some_and(|bytes| bytes.contains(&0));
        Box::pin(async move {
            if rank_launch {
                let mut count = launches.lock().expect("launch counter");
                if *count == 0 {
                    *count += 1;
                    failed.store(true, Ordering::SeqCst);
                    return Ok(ExecOutcome {
                        exit: Some(1),
                        stderr: "synthetic rank launch failure".to_owned(),
                        ..ExecOutcome::default()
                    });
                }
                *count += 1;
            } else if failed.load(Ordering::SeqCst) && stdin.is_none() {
                cancellation_after_failure.store(true, Ordering::SeqCst);
            }
            inner.exec(host, command, stdin).await
        })
    }
}

async fn wait_for_terminal_quiescence(
    client: &spacedeck_core::jobs::JobClient<'_>,
    target: &Host,
    id: &spacedeck_core::job::JobId,
) {
    let deadline = Instant::now() + Duration::from_secs(5);
    let tokio_deadline = tokio::time::Instant::from_std(deadline);
    loop {
        let report = tokio::time::timeout_at(
            tokio_deadline,
            client.poll_scoped(
                target,
                std::slice::from_ref(id),
                spacedeck_core::launch::PollScope::All,
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("poll reconciled worker rank {id} timed out before quiescence"))
        .expect("poll reconciled worker rank");
        assert!(
            Instant::now() < deadline,
            "poll reconciled worker rank {id} completed after quiescence deadline"
        );
        let observation = report
            .jobs
            .iter()
            .find(|observation| observation.id == *id)
            .expect("worker rank remains observable");
        assert_eq!(
            observation.liveness_error, None,
            "worker rank liveness must be established before record removal"
        );
        if matches!(
            observation.status,
            JobStatus::Exited(_) | JobStatus::Killed | JobStatus::Lost
        ) && !observation.group_alive
            && !observation.supervisor_alive
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "worker rank did not reach terminal quiescence: {observation:?}"
        );
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn manifest_bytes_use_complete_stdin_frame_and_never_command_text() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let transport = Recording {
        calls: Arc::clone(&calls),
        result: ExecOutcome {
            exit: Some(0),
            stdout: "result=stored\n".to_owned(),
            stderr: String::new(),
            truncated: false,
        },
    };
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-jobs-protocol-manifest-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let target = host("authority", &root);
    let client = JobClient::new(&transport);
    let toml = "[job]\ncommand = [\"printf\", \"secret\"]\n# synthetic secret ✓\n";

    client
        .store_manifest(&target, "manifest-a", toml)
        .await
        .expect("manifest storage");

    {
        let calls = calls.lock().expect("recording lock");
        let (_, stdin) = calls.last().expect("manifest call");
        let frame = String::from_utf8(stdin.clone().expect("manifest stdin")).expect("utf8 frame");
        assert_eq!(
            frame,
            format!(
                "SPACEDECK_MANIFEST_V1 {}\n{}SPACEDECK_MANIFEST_END {}\n",
                toml.len(),
                toml,
                toml.len()
            )
        );
        assert!(
            !calls
                .last()
                .expect("manifest call")
                .0
                .contains("SPACEDECK_MANIFEST_V1")
        );
    }
    assert!(
        client
            .store_manifest(
                &target,
                "manifest-a",
                &"x".repeat(MANIFEST_FRAME_CEILING + 1)
            )
            .await
            .is_err()
    );
    let _ = std::fs::remove_dir_all(root);
}

fn decoded_wire_script(command: &str) -> Option<String> {
    let (_, encoded) = command.split_once("SPACEDECK_SCRIPT_B64=")?;
    let encoded = encoded.split_once(" sh -c '")?.0;
    let bytes = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded).ok()?;
    Some(String::from_utf8_lossy(&bytes).into_owned())
}

#[tokio::test]
async fn manifest_secrets_never_reach_the_decoded_wire_script_or_command() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let transport = Recording {
        calls: Arc::clone(&calls),
        result: ExecOutcome {
            exit: Some(0),
            stdout: "result=stored\n".to_owned(),
            stderr: String::new(),
            truncated: false,
        },
    };
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-jobs-protocol-manifest-secret-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let target = host("authority", &root);
    let client = JobClient::new(&transport);
    let secret = "SECRET_FIXTURE_VALUE_7f3a";
    let toml =
        format!("[job]\ncommand = [\"printf\", \"x\"]\n\n[job.env]\nAPI_KEY = \"{secret}\"\n");

    client
        .store_manifest(&target, "manifest-secret", &toml)
        .await
        .expect("manifest storage");

    let calls = calls.lock().expect("recording lock");
    let (command, stdin) = calls.last().expect("manifest call");
    let script = decoded_wire_script(command).expect("the manifest store is a base64 wire script");
    // The decoded script is real shell, so this is not the vacuous check a
    // base64 wrapper would pass by construction.
    assert!(
        script.contains("SPACEDECK_MANIFEST_V1"),
        "decoded script must be the manifest store: {script}"
    );
    assert!(
        !script.contains(secret),
        "secret leaked into decoded script"
    );
    assert!(
        !script.contains(&toml),
        "manifest leaked into decoded script"
    );
    assert!(!command.contains(secret), "secret leaked into raw command");
    assert!(!command.contains(&toml), "manifest leaked into raw command");
    let frame = String::from_utf8(stdin.clone().expect("manifest stdin")).expect("utf8 frame");
    assert!(
        frame.contains(secret),
        "stdin frame must carry the manifest"
    );
    assert!(
        frame.contains(&toml),
        "encoded launch frame must retain the serialized manifest"
    );
    drop(calls);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn authority_claim_is_atomic_framed_and_fingerprint_bound() {
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-jobs-protocol-token-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let target = host("authority", &root);
    let inventory = vec![target.clone()];
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .expect("machine id")
        .trim()
        .to_owned();
    let authority = TokenAuthority::new("authority", machine_id, "fleet-test").unwrap();
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    let fingerprint = "a".repeat(64);

    let first = client
        .claim_token_with_authority(
            &authority,
            &inventory,
            "token/with/untrusted",
            "owner/with\nuntrusted",
            &fingerprint,
        )
        .await
        .expect("first claim");
    let first_created_at_ms = match &first {
        AuthorityClaim::Won(owner) => owner.created_at_ms.expect("authority timestamp"),
        _ => panic!("unexpected first claim: {first:?}"),
    };
    assert!(first_created_at_ms > 0);

    let replay = client
        .claim_token_with_authority(
            &authority,
            &inventory,
            "token/with/untrusted",
            "owner/with\nuntrusted",
            &fingerprint,
        )
        .await
        .expect("replay claim");
    match replay {
        AuthorityClaim::Existing(owner) => {
            assert_eq!(owner.created_at_ms, Some(first_created_at_ms));
        }
        other => panic!("unexpected replay claim: {other:?}"),
    }

    let changed = client
        .claim_token_with_authority(
            &authority,
            &inventory,
            "token/with/untrusted",
            "owner/with\nuntrusted",
            &"b".repeat(64),
        )
        .await
        .expect("changed replay");
    assert!(
        matches!(changed, AuthorityClaim::Conflict { .. }),
        "{changed:?}"
    );
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn authority_lookup_is_read_only_and_rejects_legacy_sync_marker() {
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-jobs-protocol-token-lookup-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let target = host("authority", &root);
    let inventory = vec![target.clone()];
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .expect("machine id")
        .trim()
        .to_owned();
    let authority = TokenAuthority::new("authority", machine_id.clone(), "fleet-lookup").unwrap();
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    let fingerprint = "c".repeat(64);

    let absent = client
        .lookup_token_with_authority(&authority, &inventory, "lookup-token", &fingerprint)
        .await
        .expect("lookup of an absent authority claim");
    assert!(matches!(absent, AuthorityClaim::Absent));
    assert!(!root.exists(), "lookup created target state");

    client
        .claim_token_with_authority(
            &authority,
            &inventory,
            "lookup-token",
            "lookup-owner",
            &fingerprint,
        )
        .await
        .expect("claim after read-only lookup");
    let state = StateRoot::under(&root.to_string_lossy(), &machine_id);
    let identity = authority.token("lookup-token").unwrap();
    let owner_path = format!("{}/owner", state.token_dir(&identity.digest));
    let owner = std::fs::read_to_string(&owner_path).expect("durable owner record");
    assert!(owner.contains("durability=python-fsync-v1\n"));

    let legacy = owner.replace("durability=python-fsync-v1", "durability=global-sync-v1");
    std::fs::write(&owner_path, legacy).expect("legacy marker fixture");
    let error = client
        .lookup_token_with_authority(&authority, &inventory, "lookup-token", &fingerprint)
        .await
        .expect_err("legacy global-sync record was accepted by a new reader");
    assert!(matches!(
        error,
        JobClientError::TokenAuthorityUnavailable { .. }
    ));
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn authority_claim_refuses_an_old_probe_without_python3_before_mutation() {
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-jobs-protocol-token-capability-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let target = host("authority", &root);
    let inventory = vec![target];
    let authority = TokenAuthority::new("authority", "machine-a", "fleet-capability").unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let transport = Recording {
        calls: Arc::clone(&calls),
        result: ExecOutcome::default(),
    };
    let client = JobClient::new(&transport);

    let error = client
        .claim_token_with_authority(
            &authority,
            &inventory,
            "capability-token",
            "capability-owner",
            &"d".repeat(64),
        )
        .await
        .expect_err("an old probe was treated as durable authority support");
    assert!(matches!(
        error,
        JobClientError::TokenAuthorityUnavailable { .. }
    ));
    assert_eq!(calls.lock().unwrap().len(), 1, "claim reached the target");
    assert!(!root.exists(), "capability refusal created target state");
}

/// Releases a target-side matrix barrier when an assertion unwinds. It does
/// not remove target state: failure evidence stays available for inspection.
struct MatrixRetryRelease {
    path: PathBuf,
}

impl MatrixRetryRelease {
    fn release(&self) {
        std::fs::write(&self.path, b"release\n").expect("release matrix retry barrier");
    }
}

impl Drop for MatrixRetryRelease {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.path, b"release\n");
    }
}

#[allow(
    clippy::too_many_lines,
    reason = "the authority retry fixture keeps admission, held retry, release, and settlement ordered"
)]
#[tokio::test]
async fn authority_matrix_retry_counts_a_held_member_before_placing_pending_work() {
    use spacedeck_core::schedule::{
        DrainObserver, JobOutcome, Prepared, PreparedSubmission, SubmitOptions,
        SubmittedCoordinated, SubmittedSubmission, prepare_submit,
        submit_prepared_with_run_authority,
    };

    #[derive(Default)]
    struct Observer {
        placed: Mutex<Vec<String>>,
        finished: Mutex<Vec<String>>,
    }

    impl DrainObserver for Observer {
        fn placed(&self, outcome: &JobOutcome) {
            self.placed
                .lock()
                .expect("placed observer lock")
                .push(outcome.id.to_string());
        }

        fn finished(&self, outcome: &JobOutcome) {
            self.finished
                .lock()
                .expect("finished observer lock")
                .push(outcome.id.to_string());
        }
    }

    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-jobs-protocol-authority-cap-{}-{nonce}",
        std::process::id()
    ));
    let mut root_builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut root_builder, 0o700);
    root_builder
        .create(&root)
        .expect("private authority retry root");

    let state = root.join("target");
    let release = MatrixRetryRelease {
        path: root.join("release"),
    };
    let held_started = root.join("held.started");
    let pending_started = root.join("pending.started");
    let mut target = host("authority", &state);
    target.local = true;
    target.slots = 4;
    target.slots_explicit = true;
    let inventory = vec![target.clone()];
    let manifest_text = format!(
        r#"
[manifest]
name = "authority-cap-retry"
on = "authority"
max_parallel = 1

[matrix]
seed = ["held", "pending"]

[job]
command = ["sh", "-c", "touch \"$1\"; i=0; while [ ! -e \"$2\" ] && [ \"$i\" -lt 3000 ]; do i=$((i + 1)); sleep 0.02; done; [ -e \"$2\" ]", "sh", "{}/{{seed}}.started", "{}"]
tag = "s{{seed}}"
"#,
        root.display(),
        release.path.display()
    );
    let prepared: Prepared = prepare_submit(
        &manifest_text,
        None,
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(inventory.clone()),
    )
    .expect("authority matrix preparation");
    let prepared = PreparedSubmission::Matrix(prepared);
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .expect("machine id")
        .trim()
        .to_owned();
    let authority =
        TokenAuthority::new("authority", machine_id, "matrix-retry-cap").expect("token authority");
    let transport = explicit_local_transport();
    let client = JobClient::new(transport.as_ref());
    let options = SubmitOptions {
        token: Some("matrix-retry-cap-token".to_owned()),
        concurrency: 1,
        ..SubmitOptions::default()
    };

    let first_observer = Observer::default();
    let first = submit_prepared_with_run_authority(
        &client,
        &prepared,
        &options,
        &authority,
        &inventory,
        &first_observer,
    )
    .await
    .expect("first partial authority submission");
    let SubmittedCoordinated {
        run_id: first_run_id,
        outcome: SubmittedSubmission::Matrix(first),
    } = first
    else {
        panic!("first submission unexpectedly returned AlreadyDone");
    };
    assert_eq!(
        first.report.running.len(),
        1,
        "first member not held: {first:?}"
    );
    assert_eq!(
        first.report.running.len() + first.report.finished.len(),
        1,
        "first invocation must report only one of two planned members"
    );
    let held_id = first.report.running[0].id.clone();
    assert_eq!(
        first_observer.placed.lock().unwrap().as_slice(),
        &[held_id.to_string()]
    );
    assert!(first_observer.finished.lock().unwrap().is_empty());

    let start_deadline = Instant::now() + Duration::from_secs(10);
    while !held_started.exists() && Instant::now() < start_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        held_started.exists(),
        "held generated command did not reach its barrier"
    );
    assert!(
        !client
            .status(&target, &held_id)
            .await
            .expect("held status")
            .is_terminal(),
        "held matrix member ended before retry"
    );
    assert_eq!(
        client
            .occupancy(&target)
            .await
            .expect("target occupancy")
            .free(),
        3,
        "fixture must leave spare target slots"
    );

    let retry_observer = Observer::default();
    let retry = submit_prepared_with_run_authority(
        &client,
        &prepared,
        &options,
        &authority,
        &inventory,
        &retry_observer,
    )
    .await
    .expect("authority retry while first member is held");
    let SubmittedCoordinated {
        run_id: retry_run_id,
        outcome: SubmittedSubmission::Matrix(retry),
    } = retry
    else {
        panic!("retry unexpectedly returned AlreadyDone");
    };
    assert_eq!(
        retry_run_id, first_run_id,
        "token retry changed run identity"
    );
    assert_eq!(
        retry.report.running.len(),
        1,
        "held member missing or duplicated: {retry:?}"
    );
    assert_eq!(retry.report.running[0].id, held_id);
    assert!(
        retry.report.finished.is_empty(),
        "held member reported finished: {retry:?}"
    );
    assert!(
        !pending_started.exists(),
        "retry launched pending member beside the held member"
    );
    assert!(
        retry_observer.placed.lock().unwrap().is_empty(),
        "retry replayed placed hook"
    );
    assert!(
        retry_observer.finished.lock().unwrap().is_empty(),
        "retry replayed finished hook"
    );

    release.release();
    wait_for_terminal_quiescence(&client, &target, &held_id).await;
    let progress_observer = Observer::default();
    let progress = submit_prepared_with_run_authority(
        &client,
        &prepared,
        &options,
        &authority,
        &inventory,
        &progress_observer,
    )
    .await
    .expect("authority retry after held member completes");
    let SubmittedCoordinated {
        run_id: progress_run_id,
        outcome: SubmittedSubmission::Matrix(progress),
    } = progress
    else {
        panic!("pending member retry unexpectedly returned AlreadyDone");
    };
    assert_eq!(
        progress_run_id, first_run_id,
        "later retry changed run identity"
    );
    let reported_ids = progress
        .report
        .finished
        .iter()
        .chain(&progress.report.running)
        .map(|outcome| outcome.id.to_string())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        progress.report.finished.len() + progress.report.running.len(),
        reported_ids.len(),
        "retry report contains duplicate member outcomes: {progress:?}"
    );
    assert_eq!(
        reported_ids.len(),
        2,
        "retry report duplicated or omitted a member: {progress:?}"
    );
    assert!(reported_ids.contains(&held_id.to_string()));
    assert!(
        pending_started.exists(),
        "pending member did not progress after release"
    );
    let pending_id = progress
        .report
        .finished
        .iter()
        .chain(&progress.report.running)
        .find(|outcome| outcome.id != held_id)
        .expect("pending member outcome")
        .id
        .clone();
    assert_eq!(
        progress_observer.placed.lock().unwrap().as_slice(),
        &[pending_id.to_string()]
    );
    assert!(
        !progress_observer
            .finished
            .lock()
            .unwrap()
            .contains(&held_id.to_string()),
        "recovered member replayed finished hook"
    );

    let runs = client
        .list_runs_with_authority(Some(&authority), &inventory, "authority-cap-retry")
        .await
        .expect("authority run catalog");
    assert_eq!(
        runs.len(),
        1,
        "token retries must share one run catalog entry"
    );
    assert_eq!(runs[0].run_id, first_run_id);
    let retained = client
        .jobs_of_manifest_strict(&inventory, "authority-cap-retry", std::time::Duration::ZERO)
        .await
        .expect("coordinated job metadata");
    assert_eq!(retained.len(), 2);
    assert!(retained.iter().all(|(_, meta, _)| {
        meta.schema == spacedeck_core::job::JOB_META_V2_SCHEMA
            && meta.run_id.as_ref() == Some(&first_run_id)
    }));

    wait_for_terminal_quiescence(&client, &target, &held_id).await;
    wait_for_terminal_quiescence(&client, &target, &pending_id).await;
    assert!(
        wait_for_no_active_jobs(&state, Duration::from_secs(5)),
        "authority retry target retained active jobs before fixture cleanup"
    );
    std::fs::remove_dir_all(root).expect("remove authority retry private state");
}

#[tokio::test]
async fn missing_authority_refuses_token_claims_and_run_pin_resolution() {
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    let result = client
        .claim_configured_token(&[], "token", "owner", &"a".repeat(64))
        .await;
    assert!(matches!(
        result,
        Err(JobClientError::TokenAuthorityRequired)
    ));
    let run_pin = client.measure_run_authority_pin(None, &[]).await;
    assert!(matches!(run_pin, Err(JobClientError::RunAuthorityRequired)));
}

#[tokio::test]
async fn coordinated_submit_refuses_missing_or_mismatched_authority_before_hooks_and_launches() {
    for mismatch in [false, true] {
        assert_authority_refusal_before_side_effects(mismatch).await;
    }
}

/// Changes the transport approval identity on demand, the way an operator's
/// `connect_timeout` edit changes an SSH transport's.
struct ApprovalPolicyFlip {
    inner: Arc<HostTransport>,
    changed: AtomicBool,
}

impl Transport for ApprovalPolicyFlip {
    fn approval_identity(&self, host: &Host) -> Result<serde_json::Value, TransportError> {
        let mut identity = self.inner.approval_identity(host)?;
        if self.changed.load(Ordering::SeqCst)
            && let Some(object) = identity.as_object_mut()
        {
            object.insert("fixture_policy".to_owned(), serde_json::json!("changed"));
        }
        Ok(identity)
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.inner.exec(host, command, stdin)
    }
}

/// A nightly batch's first submit after the operator raised
/// `connect_timeout` failed with "configured authority identity, endpoint,
/// state root, execution UID, or transport changed", because the run catalog
/// checked every stored run's pin, including runs that had finished under the
/// old transport. A new submission must not depend on old runs' pins, while
/// continuing the old run under the changed transport stays refused.
#[allow(
    clippy::too_many_lines,
    reason = "the fixture keeps the earlier run, the transport change, the new run and the fenced retry in order"
)]
#[tokio::test]
async fn a_run_pinned_to_an_earlier_transport_does_not_block_a_new_submission() {
    use spacedeck_core::schedule::{
        PreparedSubmission, SilentObserver, SubmitOptions, SubmittedCoordinated,
        SubmittedSubmission, prepare_submission, submit_prepared_with_run_authority,
    };

    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-run-transport-change-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos()
    ));
    let mut root_builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut root_builder, 0o700);
    root_builder
        .create(&root)
        .expect("exclusive private transport-change root");
    let state = root.join("target");
    let mut target = host("authority", &state);
    target.local = true;
    let inventory = vec![target.clone()];
    let manifest_text = r#"
[manifest]
name = "transport-change"
on = "authority"

[matrix]
seed = ["one"]

[job]
command = ["true"]
"#;
    let prepared = prepare_submission(
        manifest_text,
        None,
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(inventory.clone()),
    )
    .expect("prepared coordinated manifest");
    let PreparedSubmission::Matrix(_) = &prepared else {
        panic!("matrix fixture prepared with the wrong manifest kind");
    };
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .expect("machine id")
        .trim()
        .to_owned();
    let authority =
        TokenAuthority::new("authority", machine_id, "transport-change").expect("token authority");
    let transport = ApprovalPolicyFlip {
        inner: explicit_local_transport(),
        changed: AtomicBool::new(false),
    };
    let client = JobClient::new(&transport);
    let submit = |token: &str| SubmitOptions {
        token: Some(token.to_owned()),
        concurrency: 1,
        ..SubmitOptions::default()
    };
    let member_ids = |outcome: &SubmittedSubmission| match outcome {
        SubmittedSubmission::Matrix(matrix) => matrix
            .report
            .finished
            .iter()
            .chain(&matrix.report.running)
            .map(|job| job.id.clone())
            .collect::<Vec<_>>(),
        other => panic!("matrix submission returned {other:?}"),
    };

    let SubmittedCoordinated {
        run_id: earlier_run,
        outcome: earlier,
    } = submit_prepared_with_run_authority(
        &client,
        &prepared,
        &submit("earlier"),
        &authority,
        &inventory,
        &SilentObserver,
    )
    .await
    .expect("submission under the earlier transport");
    let earlier_jobs = member_ids(&earlier);
    assert_eq!(earlier_jobs.len(), 1, "earlier run placed {earlier:?}");
    wait_for_terminal_quiescence(&client, &target, &earlier_jobs[0]).await;

    transport.changed.store(true, Ordering::SeqCst);
    let later = submit_prepared_with_run_authority(
        &client,
        &prepared,
        &submit("later"),
        &authority,
        &inventory,
        &SilentObserver,
    )
    .await
    .expect("a run pinned to the earlier transport blocked a new submission");
    assert_ne!(
        later.run_id, earlier_run,
        "the new submission reused the earlier run"
    );
    let later_jobs = member_ids(&later.outcome);
    assert_eq!(later_jobs.len(), 1, "later run placed {:?}", later.outcome);
    wait_for_terminal_quiescence(&client, &target, &later_jobs[0]).await;

    let catalog = client
        .list_runs_with_authority(Some(&authority), &inventory, "transport-change")
        .await
        .expect("the run catalog lists runs whatever pin they carry");
    let mut listed = catalog
        .iter()
        .map(|record| record.run_id.clone())
        .collect::<Vec<_>>();
    listed.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    let mut expected = vec![earlier_run.clone(), later.run_id.clone()];
    expected.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    assert_eq!(listed, expected);
    assert_ne!(
        catalog[0].authority, catalog[1].authority,
        "the two runs must carry different authority pins"
    );

    let fenced = client
        .read_run_with_authority(
            Some(&authority),
            &inventory,
            "transport-change",
            &earlier_run,
        )
        .await;
    assert!(
        matches!(
            &fenced,
            Err(JobClientError::RunSidecarUnavailable { message, .. })
                if message.contains("transport changed")
        ),
        "reading the earlier run under the changed transport was not refused: {fenced:?}"
    );
    let retry = submit_prepared_with_run_authority(
        &client,
        &prepared,
        &submit("earlier"),
        &authority,
        &inventory,
        &SilentObserver,
    )
    .await;
    assert!(
        matches!(
            &retry,
            Err(spacedeck_core::schedule::SubmitError::Client(
                JobClientError::RunSidecarUnavailable { message, .. }
            )) if message.contains("transport changed")
        ),
        "a same-token retry was not refused for the earlier run's changed pin: {retry:?}"
    );

    assert!(
        wait_for_no_active_jobs(&state, Duration::from_secs(5)),
        "transport-change target retained active jobs before fixture cleanup"
    );
    std::fs::remove_dir_all(root).expect("remove transport-change private root");
}

fn poll_identity_jobs(root: &Path, run_a: &str, run_b: &str) -> (StateRoot, PathBuf, PathBuf) {
    let state_base = root.to_string_lossy();
    let state_root = StateRoot::under(&state_base, "machine-a");
    let jobs = Path::new(state_root.path()).join("jobs");
    std::fs::create_dir_all(&jobs).expect("jobs directory");
    restrict_tree(root, &jobs);

    let linked_job = jobs.join("sd-01ARZ3NDEKTSV4RRFFQ69G5FAV");
    std::fs::create_dir(&linked_job).expect("linked job directory");
    restrict_tree(root, &linked_job);
    std::fs::write(
        linked_job.join("meta.json"),
        serde_json::json!({
            "schema": spacedeck_core::job::JOB_META_V2_SCHEMA,
            "run_id": run_a,
        })
        .to_string(),
    )
    .expect("linked job metadata");
    std::fs::write(linked_job.join("status"), "exited:0\n").expect("linked job status");
    let other_identity = root.join("other-run-identity");
    std::fs::write(&other_identity, format!("v2:{run_b}\n")).expect("other run identity");
    std::os::unix::fs::symlink(&other_identity, linked_job.join("run_identity"))
        .expect("run identity symlink");

    let valid_job = jobs.join("sd-01ARZ3NDEKTSV4RRFFQ69G5FAW");
    std::fs::create_dir(&valid_job).expect("valid job directory");
    restrict_tree(root, &valid_job);
    std::fs::write(
        valid_job.join("meta.json"),
        serde_json::json!({
            "schema": spacedeck_core::job::JOB_META_V2_SCHEMA,
            "run_id": run_b,
        })
        .to_string(),
    )
    .expect("valid job metadata");
    std::fs::write(valid_job.join("status"), "exited:0\n").expect("valid job status");
    std::fs::write(valid_job.join("run_identity"), format!("v2:{run_b}\n"))
        .expect("valid run identity");

    (state_root, linked_job, valid_job)
}

#[test]
fn poll_rejects_run_identity_symlink_without_corrupting_other_run_row() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-jobs-protocol-poll-identity-{}-{nonce}",
        std::process::id()
    ));
    let mut root_builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut root_builder, 0o700);
    root_builder
        .create(&root)
        .expect("private poll fixture root");

    let run_a = "a".repeat(64);
    let run_b = "b".repeat(64);
    let (state_root, linked_job, valid_job) = poll_identity_jobs(&root, &run_a, &run_b);

    let script = spacedeck_core::launch::poll_script(
        &state_root,
        &[],
        spacedeck_core::launch::PollScope::All,
    );
    let output = std::process::Command::new("sh")
        .arg("-c")
        .arg(script)
        .output()
        .expect("run generated poll script");
    assert!(
        output.status.success(),
        "poll script failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("poll protocol is UTF-8");
    let linked_name = linked_job
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let valid_name = valid_job
        .file_name()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let rows = stdout
        .lines()
        .filter_map(|line| {
            let fields = line.split('\t').collect::<Vec<_>>();
            (fields.first() == Some(&"job")).then_some(fields)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        rows.len(),
        2,
        "both retained jobs must remain visible: {stdout}"
    );
    let linked_row = rows
        .iter()
        .find(|fields| fields.get(1).copied() == Some(linked_name.as_str()))
        .expect("symlinked identity job row");
    let valid_row = rows
        .iter()
        .find(|fields| fields.get(1).copied() == Some(valid_name.as_str()))
        .expect("valid identity job row");
    assert_eq!(
        linked_row.get(11).copied(),
        Some("invalid"),
        "a symlinked marker must not associate this job with another coordinated run: {linked_row:?}"
    );
    let expected_valid_identity = format!("v2:{run_b}");
    assert_eq!(
        valid_row.get(11).copied(),
        Some(expected_valid_identity.as_str()),
        "a valid regular marker on another job must remain usable: {valid_row:?}"
    );

    std::fs::remove_dir_all(root).expect("remove private poll fixture");
}

fn authority_refusal_fixture(
    mismatch: bool,
) -> (
    PathBuf,
    PathBuf,
    Vec<Host>,
    spacedeck_core::schedule::PreparedSubmission,
    TokenAuthority,
) {
    use spacedeck_core::schedule::{PreparedSubmission, prepare_submission};

    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-run-authority-refusal-{}-{mismatch}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos()
    ));
    let mut root_builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut root_builder, 0o700);
    root_builder
        .create(&root)
        .expect("exclusive private authority refusal root");
    let state_root = root.join("target");
    let mut target = host("authority", &state_root);
    target.local = true;
    if !mismatch {
        target.state_root = None;
    }
    let inventory = vec![target];
    let manifest_text = r#"
[manifest]
name = "authority-refusal"
on = "authority"

[matrix]
seed = ["one"]

[job]
command = ["true"]
"#;
    let prepared = prepare_submission(
        manifest_text,
        None,
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(inventory.clone()),
    )
    .expect("prepared coordinated manifest");
    let PreparedSubmission::Matrix(_) = &prepared else {
        panic!("matrix fixture prepared with the wrong manifest kind");
    };
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .expect("machine id")
        .trim()
        .to_owned();
    let authority = TokenAuthority::new(
        "authority",
        if mismatch {
            "wrong-machine"
        } else {
            machine_id.as_str()
        },
        "authority-refusal",
    )
    .expect("token authority");
    (root, state_root, inventory, prepared, authority)
}

async fn assert_authority_refusal_before_side_effects(mismatch: bool) {
    use spacedeck_core::schedule::{
        SilentObserver, SubmitError, SubmitOptions, submit_prepared_with_run_authority_and_hook,
    };

    let (root, state_root, inventory, prepared, authority) = authority_refusal_fixture(mismatch);
    let launches = Arc::new(AtomicBool::new(false));
    let transport = LaunchCountingLocal {
        inner: explicit_local_transport(),
        launches: Arc::clone(&launches),
    };
    let client = JobClient::new(&transport);
    let hook_called = Arc::new(AtomicBool::new(false));
    let hook_flag = Arc::clone(&hook_called);
    let result = submit_prepared_with_run_authority_and_hook(
        &client,
        &prepared,
        &SubmitOptions {
            token: Some(format!("authority-refusal-{mismatch}")),
            ..SubmitOptions::default()
        },
        &authority,
        &inventory,
        &SilentObserver,
        || async move {
            hook_flag.store(true, Ordering::SeqCst);
            Ok::<(), SubmitError>(())
        },
    )
    .await;

    let message = match result {
        Err(SubmitError::Client(JobClientError::RunSidecarUnavailable { message, .. })) => message,
        other => panic!("invalid authority did not produce a typed refusal: {other:?}"),
    };
    assert!(
        message.contains(if mismatch { "machine id" } else { "state_root" }),
        "refusal did not identify the authority defect: {message}"
    );
    assert!(
        !hook_called.load(Ordering::SeqCst),
        "authority refusal ran the pre-launch hook"
    );
    assert!(
        !launches.load(Ordering::SeqCst),
        "authority refusal reached the target launch script"
    );
    assert!(
        !state_root.exists(),
        "authority refusal mutated the target state root"
    );
    std::fs::remove_dir_all(root).expect("remove authority refusal private root");
}

#[tokio::test]
async fn gang_rank_ids_are_stable_and_hostfile_precedes_rank_launches() {
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-jobs-protocol-gang-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let mut target = host("authority", &root);
    target.peer_addr = Some("127.0.0.1".to_owned());
    target.slots = 0;
    let manifest = spacedeck_core::manifest::Manifest::from_toml(
        r#"
[manifest]
name = "protocol-gang"
kind = "gang"
on = "@all"
workers = 2
placement = "pack"

[job]
command = ["true"]
slots_per_job = 0
"#,
    )
    .expect("gang manifest");
    let plan = GangPlan::from_manifest(&manifest).expect("gang plan");
    let admission = plan
        .admit(&[(target.clone(), 0)], &|_, _| true)
        .expect("gang admission");
    let expected_ids: Vec<String> = (0..2)
        .map(|rank| {
            spacedeck_core::token::stable_job_id(
                "submission-protocol",
                &format!("gang-rank:{rank}"),
                1_700_000_000_000,
            )
            .to_string()
        })
        .collect();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let transport = GangRecording {
        calls: Arc::clone(&calls),
        rank_ids: expected_ids.clone(),
        launches: Arc::new(Mutex::new(0)),
    };
    let client = JobClient::new(&transport);

    let launched = client
        .launch_gang_with_submission_id_at(
            std::slice::from_ref(&target),
            &plan,
            &admission,
            "gang-protocol",
            "submission-protocol",
            1_700_000_000_000,
            &spacedeck_core::jobs::GangLaunchOptions::default(),
        )
        .await
        .expect("gang launch");
    assert_eq!(
        launched
            .iter()
            .map(|(_, _, id)| id.to_string())
            .collect::<Vec<_>>(),
        expected_ids
    );

    let calls = calls.lock().expect("recording lock");
    assert_eq!(
        calls.len(),
        6,
        "probe, hostfile, and two probe/launch pairs"
    );
    let hostfile_index = calls
        .iter()
        .position(|(_, stdin)| {
            stdin
                .as_deref()
                .and_then(|bytes| std::str::from_utf8(bytes).ok())
                .is_some_and(|text| text.contains("slots=2"))
        })
        .expect("hostfile publication");
    let launch_indices: Vec<usize> = calls
        .iter()
        .enumerate()
        .filter_map(|(index, (_, stdin))| {
            let bytes = stdin.as_deref()?;
            let text = std::str::from_utf8(bytes).ok()?;
            (!text.contains("slots=2") && bytes.contains(&0)).then_some(index)
        })
        .collect();
    assert_eq!(launch_indices, vec![3, 5], "rank launches follow probes");
    assert!(launch_indices.iter().all(|index| hostfile_index < *index));
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn gang_retry_does_not_cancel_a_reconciled_rank() {
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-jobs-protocol-gang-retry-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let mut target = host("authority", &root);
    target.peer_addr = Some("127.0.0.1".to_owned());
    target.slots = 0;
    let manifest = spacedeck_core::manifest::Manifest::from_toml(
        r#"
[manifest]
name = "retry-gang"
kind = "gang"
on = "@all"
workers = 2
placement = "pack"

[job]
command = ["true"]
slots_per_job = 0
"#,
    )
    .expect("gang manifest");
    let plan = GangPlan::from_manifest(&manifest).expect("gang plan");
    let admission = plan
        .admit(&[(target.clone(), 0)], &|_, _| true)
        .expect("gang admission");
    let first_transport = LocalTransport::new();
    let first_client = spacedeck_core::jobs::JobClient::new(&first_transport);
    let mut first = None;
    let mut last_error = None;
    for _ in 0..4 {
        match first_client
            .launch_gang_with_submission_id_at(
                std::slice::from_ref(&target),
                &plan,
                &admission,
                "gang-retry",
                "submission-retry",
                1_700_000_000_000,
                &spacedeck_core::jobs::GangLaunchOptions::default(),
            )
            .await
        {
            Ok(value) => {
                first = Some(value);
                break;
            }
            Err(error) => {
                last_error = Some(error);
                tokio::task::yield_now().await;
            }
        }
    }
    let first = first.unwrap_or_else(|| panic!("initial gang launch: {last_error:?}"));
    let rank_one = first.get(1).expect("worker rank").2.clone();
    for (_, _, rank_id) in &first {
        wait_for_terminal_quiescence(&first_client, &target, rank_id).await;
    }
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .expect("machine id")
        .trim()
        .to_owned();
    let state_root = StateRoot::under(root.to_string_lossy().as_ref(), &machine_id);
    std::fs::remove_dir_all(state_root.job_dir(&rank_one)).expect("remove worker record");

    let failed = Arc::new(AtomicBool::new(false));
    let cancellation_after_failure = Arc::new(AtomicBool::new(false));
    let transport = FailFirstRankLaunch {
        inner: LocalTransport::new(),
        launches: Arc::new(Mutex::new(0)),
        failed: Arc::clone(&failed),
        cancellation_after_failure: Arc::clone(&cancellation_after_failure),
    };
    let client = spacedeck_core::jobs::JobClient::new(&transport);
    let error = client
        .launch_gang_with_submission_id_at(
            std::slice::from_ref(&target),
            &plan,
            &admission,
            "gang-retry",
            "submission-retry",
            1_700_000_000_000,
            &spacedeck_core::jobs::GangLaunchOptions::default(),
        )
        .await
        .expect_err("synthetic worker failure");
    assert_reconciled_gang_failure(&error, &first[0].2);
    assert!(failed.load(Ordering::SeqCst));
    assert!(!cancellation_after_failure.load(Ordering::SeqCst));
    assert!(
        wait_for_no_active_jobs(&root, Duration::from_secs(5)),
        "gang target retained active jobs before fixture cleanup"
    );
    std::fs::remove_dir_all(root).expect("remove gang retry target state");
}

fn assert_reconciled_gang_failure(error: &JobClientError, job_id: &spacedeck_core::job::JobId) {
    let JobClientError::PartialGangLaunch {
        submission_id,
        acknowledged,
        source,
    } = error
    else {
        panic!("reconciled gang failure lost its acknowledged rank: {error}");
    };
    assert_eq!(submission_id, "submission-retry");
    assert_eq!(acknowledged.len(), 1);
    assert_eq!(acknowledged[0].rank, 0);
    assert_eq!(acknowledged[0].host, "authority");
    assert_eq!(&acknowledged[0].job_id, job_id);
    assert_eq!(
        acknowledged[0].origin,
        spacedeck_core::jobs::SubmitOrigin::Existing
    );
    assert!(matches!(
        source.as_ref(),
        JobClientError::LaunchIndeterminate { .. }
    ));
}

#[tokio::test]
async fn invalid_gang_admission_fails_before_target_probe_or_publication() {
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-jobs-protocol-gang-invalid-{}",
        std::process::id()
    ));
    let mut target = host("authority", &root);
    target.peer_addr = Some("127.0.0.1".to_owned());
    target.slots = 0;
    let manifest = spacedeck_core::manifest::Manifest::from_toml(
        r#"
[manifest]
name = "invalid-gang"
kind = "gang"
on = "@all"
workers = 1

[job]
command = ["true"]
slots_per_job = 0
"#,
    )
    .expect("gang manifest");
    let plan = GangPlan::from_manifest(&manifest).expect("gang plan");
    let mut admission = plan
        .admit(&[(target.clone(), 0)], &|_, _| true)
        .expect("gang admission");
    admission.world_size = admission.world_size.saturating_add(1);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let transport = Recording {
        calls: Arc::clone(&calls),
        result: ExecOutcome::default(),
    };
    let client = JobClient::new(&transport);
    let error = client
        .launch_gang_with_submission_id(
            std::slice::from_ref(&target),
            &plan,
            &admission,
            "gang-invalid",
            "submission-invalid",
            &spacedeck_core::jobs::GangLaunchOptions::default(),
        )
        .await
        .expect_err("invalid admission");
    assert!(matches!(error, JobClientError::GangLaunchInvalid { .. }));
    assert!(calls.lock().expect("recording lock").is_empty());
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn gang_launch_reports_uncertain_survivor_cleanup() {
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-gang-unwind-{}", std::process::id()));
    let mut target = host("authority", &root);
    target.peer_addr = Some("127.0.0.1".to_owned());
    let manifest = spacedeck_core::manifest::Manifest::from_toml(
        r#"
[manifest]
name = "uncertain-cleanup"
kind = "gang"
on = "@all"
workers = 2
on_worker_exit = "kill"

[job]
command = ["true"]
slots_per_job = 0
"#,
    )
    .expect("gang manifest");
    let plan = GangPlan::from_manifest(&manifest).expect("gang plan");
    let admission = plan
        .admit(&[(target.clone(), 1)], &|_, _| true)
        .expect("admission");
    let first_id =
        spacedeck_core::token::stable_job_id("unwind-submission", "gang-rank:0", 1_700_000_000_000)
            .to_string();
    let transport = UncertainGangCleanup {
        inner: GangRecording {
            calls: Arc::new(Mutex::new(Vec::new())),
            rank_ids: vec![first_id.clone()],
            launches: Arc::new(Mutex::new(0)),
        },
        launches: std::sync::atomic::AtomicUsize::new(0),
        failed: AtomicBool::new(false),
    };
    let error = JobClient::new(&transport)
        .launch_gang_with_submission_id_at(
            &[target],
            &plan,
            &admission,
            "unwind-gang",
            "unwind-submission",
            1_700_000_000_000,
            &spacedeck_core::jobs::GangLaunchOptions::default(),
        )
        .await
        .expect_err("second rank fails");
    let message = error.to_string();
    assert!(message.contains("cleanup unresolved"), "{message}");
    assert!(
        message.contains(&first_id),
        "the surviving rank must be identifiable: {message}"
    );
    match error {
        JobClientError::PartialGangLaunch {
            submission_id,
            acknowledged,
            source,
        } => {
            assert_eq!(submission_id, "unwind-submission");
            assert_eq!(acknowledged.len(), 1);
            assert_eq!(acknowledged[0].rank, 0);
            assert_eq!(acknowledged[0].host, "authority");
            assert_eq!(acknowledged[0].job_id.to_string(), first_id);
            assert_eq!(
                acknowledged[0].origin,
                spacedeck_core::jobs::SubmitOrigin::Created
            );
            match *source {
                JobClientError::GangCleanupUnresolved {
                    submission_id,
                    source,
                    unresolved,
                    first_job_id,
                    reason,
                    ..
                } => {
                    assert_eq!(submission_id, "unwind-submission");
                    assert_eq!(unresolved, 1);
                    assert_eq!(first_job_id, first_id);
                    assert!(reason.contains("Indeterminate"), "{reason}");
                    assert!(matches!(
                        *source,
                        JobClientError::LaunchIndeterminate { .. }
                    ));
                }
                other => panic!("cleanup uncertainty lost its typed result: {other}"),
            }
        }
        other => panic!("partial gang failure lost its acknowledged rank: {other}"),
    }
}

#[tokio::test]
async fn sparse_global_gang_ranks_fail_before_any_target_work() {
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-gang-sparse-{}", std::process::id()));
    let mut target = host("authority", &root);
    target.peer_addr = Some("127.0.0.1".to_owned());
    let manifest = spacedeck_core::manifest::Manifest::from_toml(
        r#"
[manifest]
name = "sparse-gang"
kind = "gang"
on = "@all"
workers = 3
min_workers = 2

[job]
command = ["true"]
slots_per_job = 0
"#,
    )
    .expect("gang manifest");
    let plan = GangPlan::from_manifest(&manifest).expect("gang plan");
    let mut admission = plan
        .admit(&[(target.clone(), 1)], &|_, _| true)
        .expect("admission");
    admission.assignments.remove(1);
    admission.peers.remove(1);
    admission.world_size = 2;
    for (index, assignment) in admission.assignments.iter_mut().enumerate() {
        assignment.local_rank = u32::try_from(index).expect("small local rank");
    }
    let calls = Arc::new(Mutex::new(Vec::new()));
    let transport = Recording {
        calls: Arc::clone(&calls),
        result: ExecOutcome::default(),
    };
    let client = JobClient::new(&transport);
    let error = client
        .launch_gang_with_submission_id(
            &[target],
            &plan,
            &admission,
            "sparse-gang",
            "sparse-submission",
            &spacedeck_core::jobs::GangLaunchOptions::default(),
        )
        .await
        .expect_err("rank 2 cannot belong to a world of size 2");
    assert!(
        matches!(error, JobClientError::GangLaunchInvalid { .. }),
        "{error}"
    );
    assert!(
        calls.lock().expect("recording lock").is_empty(),
        "invalid ranks reached a target"
    );
}

/// Grants one slot, then fails the launch itself with `error`, recording
/// everything the client asks afterwards.
struct FailingLaunch {
    calls: RecordedCalls,
    error: TransportError,
}

impl Transport for FailingLaunch {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let calls = Arc::clone(&self.calls);
        let error = self.error.clone();
        let command = command.to_owned();
        let stdin = stdin.map(<[u8]>::to_vec);
        let state_root = host.state_root.clone().expect("test host has a state root");
        Box::pin(async move {
            let mut calls = calls.lock().expect("recording lock");
            let is_probe = stdin.is_none() && calls.is_empty();
            let is_launch = stdin.is_some();
            calls.push((command, stdin));
            if is_probe {
                return Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: capability_answer("machine-a"),
                    stderr: String::new(),
                    truncated: false,
                });
            }
            if is_launch {
                return Err(error);
            }
            let root = StateRoot::under(&state_root, "machine-a");
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: format!("result=claimed\nslot={}/slots/0\n", root.path()),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

async fn submit_one_slot_with_failing_launch(
    error: TransportError,
) -> (JobClientError, Vec<(String, Option<Vec<u8>>)>) {
    let calls: RecordedCalls = Arc::new(Mutex::new(Vec::new()));
    let transport = FailingLaunch {
        calls: Arc::clone(&calls),
        error,
    };
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-jobs-protocol-post-spawn-{}",
        std::process::id()
    ));
    let target = host("authority", &root);
    let client = JobClient::new(&transport);
    let error = client
        .submit(
            &target,
            &SubmitRequest {
                command: RenderedCommand::Argv(vec!["true".to_owned()]),
                slots: 1,
                log_cap_bytes: 0,
                ..SubmitRequest::default()
            },
        )
        .await
        .expect_err("a failed launch must not be accepted");
    let calls = calls.lock().expect("recording lock").clone();
    (error, calls)
}

/// A transport failure after the launch command was started is not a
/// non-launch. The job may be running, so the client reports the launch as
/// indeterminate and retains the slot lease until reconciled instead
/// of releasing it and letting a retry start a second copy.
#[tokio::test]
async fn post_spawn_launch_failure_retains_leases_as_indeterminate() {
    let (error, calls) = submit_one_slot_with_failing_launch(TransportError::PostSpawnFailed {
        host: "authority".to_owned(),
        message: "wait failed".to_owned(),
    })
    .await;
    assert!(
        matches!(error, JobClientError::LaunchIndeterminate { .. }),
        "{error}"
    );
    let launch = calls
        .iter()
        .position(|(_, stdin)| stdin.is_some())
        .expect("the launch reached the transport");
    assert_eq!(
        calls.len(),
        launch + 1,
        "no lease release may follow a post-spawn launch failure: {calls:?}"
    );
}

/// The contrast: a failure that proves the command never started still
/// returns capacity and surfaces the transport error itself.
#[tokio::test]
async fn pre_spawn_launch_failure_releases_leases() {
    let (error, calls) = submit_one_slot_with_failing_launch(TransportError::ExecFailed {
        host: "authority".to_owned(),
        message: "exec request refused".to_owned(),
    })
    .await;
    assert!(
        matches!(
            error,
            JobClientError::Transport(TransportError::ExecFailed { .. })
        ),
        "{error}"
    );
    let launch = calls
        .iter()
        .position(|(_, stdin)| stdin.is_some())
        .expect("the launch reached the transport");
    let release = calls
        .get(launch + 1)
        .and_then(|(command, _)| decoded_wire_script(command))
        .expect("a lease release follows a pre-spawn launch failure");
    assert!(release.contains("rmdir"), "{release}");
}

#[tokio::test]
async fn launch_readiness_loss_preserves_a_zero_slot_submission() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let transport = Recording {
        calls: Arc::clone(&calls),
        result: ExecOutcome {
            exit: Some(0),
            stdout: "launch=indeterminate\njob_id=sd-01ARZ3NDEKTSV4RRFFQ69G5FAV\n".to_owned(),
            stderr: String::new(),
            truncated: false,
        },
    };
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-jobs-protocol-launch-{}",
        std::process::id()
    ));
    let target = host("authority", &root);
    let client = JobClient::new(&transport);
    let error = client
        .submit(
            &target,
            &SubmitRequest {
                command: RenderedCommand::Argv(vec!["true".to_owned()]),
                slots: 0,
                log_cap_bytes: 0,
                ..SubmitRequest::default()
            },
        )
        .await
        .expect_err("an unready launch must not be accepted");
    assert!(matches!(error, JobClientError::LaunchIndeterminate { .. }));
}

#[tokio::test]
async fn target_tenant_reservation_enforces_the_cap_before_launch() {
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-jobs-protocol-tenant-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let target = host("tenant", &root);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    let request = SubmitRequest {
        command: RenderedCommand::Argv(vec!["sleep".to_owned(), "3".to_owned()]),
        slots: 0,
        max_tenants: Some(1),
        log_cap_bytes: 0,
        ..SubmitRequest::default()
    };

    let first = client
        .submit(&target, &request)
        .await
        .expect("first tenant");
    let second = client
        .submit(&target, &request)
        .await
        .expect_err("the target cap must reject a second tenant");
    assert!(
        matches!(second, JobClientError::TooManyTenants { .. }),
        "{second}"
    );

    let _ = client.cancel(&target, &first, 2).await;
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn concurrent_clients_racing_a_zero_slot_tenant_cap_admit_exactly_one() {
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-jobs-protocol-tenant-race-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let mut root_builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut root_builder, 0o700);
    root_builder.create(&root).expect("tenant race root");
    let gate = root.join("release");
    let cleanup = TenantRaceCleanup::new(root.clone(), gate.clone());
    let target = host("tenant-race", &root);
    let claims = Arc::new(Mutex::new(Vec::new()));
    let transport = TenantRaceTransport {
        inner: LocalTransport::new(),
        claims: Arc::clone(&claims),
    };
    let client_a = JobClient::new(&transport);
    let client_b = JobClient::new(&transport);
    let request = SubmitRequest {
        command: RenderedCommand::Argv(vec![
            "sh".to_owned(),
            "-c".to_owned(),
            "i=0; while [ ! -e \"$1\" ] && [ \"$i\" -lt 12000 ]; do i=$((i + 1)); sleep 0.01; done; [ -e \"$1\" ]".to_owned(),
            "tenant-race-payload".to_owned(),
            gate.to_string_lossy().into_owned(),
        ]),
        slots: 0,
        max_tenants: Some(1),
        log_cap_bytes: 0,
        ..SubmitRequest::default()
    };

    let (a, b) = tokio::join!(
        client_a.submit(&target, &request),
        client_b.submit(&target, &request)
    );

    let (winner, loser) = match (a, b) {
        (Ok(id), Err(error)) | (Err(error), Ok(id)) => (id, error),
        (Ok(_), Ok(_)) => panic!("both racing clients were admitted past max_tenants=1"),
        (Err(a), Err(b)) => panic!("neither racing client was admitted: {a} / {b}"),
    };
    let loser_was_bounded_lock_timeout =
        matches!(&loser, JobClientError::TenantLeaseIndeterminate { .. });
    assert!(
        matches!(&loser, JobClientError::TooManyTenants { .. }) || loser_was_bounded_lock_timeout,
        "{loser}"
    );

    let attempts = claims.lock().expect("tenant claim log").clone();
    assert_eq!(attempts.len(), 2, "{attempts:?}");
    if loser_was_bounded_lock_timeout {
        let indeterminate = attempts
            .iter()
            .find(|attempt| {
                attempt.outcome.as_ref().is_ok_and(|outcome| {
                    outcome.exit == Some(0)
                        && !outcome.truncated
                        && outcome.stderr.is_empty()
                        && outcome.stdout == "result=indeterminate\n"
                })
            })
            .expect("bounded lock timeout response");
        assert!(
            indeterminate.elapsed >= Duration::from_secs(4),
            "indeterminate tenant claim was not the six-attempt lock bound: {indeterminate:?}"
        );
    }

    // Under target load, the winning claim's durable sync can keep `.lock`
    // busy through all six one-second attempts. The client then fails closed
    // with TenantLeaseIndeterminate. Accept that variant only with target
    // evidence proving one admission and one launch; a parser or transport
    // failure cannot satisfy the observed five-second indeterminate response.
    let state_root = client_a
        .context(&target)
        .await
        .expect("tenant race context")
        .state_root
        .clone();
    let tenants = Path::new(state_root.path()).join("tenants");
    let leases = child_names(&tenants)
        .into_iter()
        .filter(|name| name != ".lock")
        .collect::<Vec<_>>();
    assert_eq!(leases, vec![winner.as_str().to_owned()], "{leases:?}");
    assert!(!tenants.join(".lock").exists(), "tenant lock leaked");

    let jobs = child_names(&Path::new(state_root.path()).join("jobs"));
    assert_eq!(jobs, vec![winner.as_str().to_owned()], "{jobs:?}");
    let active = child_names(Path::new(&state_root.active_dir()));
    assert_eq!(active, vec![winner.as_str().to_owned()], "{active:?}");

    let _ = client_a.cancel(&target, &winner, 2).await;
    cleanup.finish();
}

#[tokio::test]
async fn tenant_claim_signal_exits_before_reporting_claimed() {
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-tenant-signal-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock")
            .as_nanos()
    ));
    let mut root_builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut root_builder, 0o700);
    root_builder.create(&root).expect("tenant signal root");
    let private_bin = root.join("bin");
    std::fs::create_dir(&private_bin).expect("private command directory");
    let fake_sync = private_bin.join("sync");
    std::fs::write(&fake_sync, "#!/bin/sh\nkill -TERM \"$PPID\"\nexit 0\n")
        .expect("write scoped sync signaler");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_sync, std::fs::Permissions::from_mode(0o700))
            .expect("make scoped sync executable");
    }

    let target = host("tenant-signal", &root);
    let claims = Arc::new(Mutex::new(Vec::new()));
    let transport = SignalTenantTransport {
        inner: LocalTransport::new(),
        private_bin,
        claims: Arc::clone(&claims),
    };
    let client = JobClient::new(&transport);
    let request = SubmitRequest {
        command: RenderedCommand::Argv(vec!["true".to_owned()]),
        slots: 0,
        max_tenants: Some(1),
        log_cap_bytes: 0,
        ..SubmitRequest::default()
    };
    let result = tokio::time::timeout(Duration::from_secs(10), client.submit(&target, &request))
        .await
        .expect("signalled tenant claim returned promptly");
    let outcomes = claims.lock().expect("tenant signal claim log").clone();
    let quiesced = wait_for_no_active_jobs(&root, Duration::from_secs(5));
    if quiesced {
        std::fs::remove_dir_all(&root).expect("remove quiescent tenant signal fixture");
    } else {
        eprintln!(
            "tenant signal fixture retained because active job state remains at {}",
            root.display()
        );
    }
    assert_eq!(outcomes.len(), 1, "tenant claim script was exercised");
    assert!(
        quiesced,
        "tenant signal fixture did not prove active jobs quiescent"
    );
    assert!(
        !outcomes[0].truncated,
        "tenant claim output was truncated: {:?}",
        outcomes[0]
    );
    let reported_claimed = outcomes[0].exit == Some(0)
        && outcomes[0]
            .stdout
            .lines()
            .any(|line| line == "result=claimed");
    assert!(
        !reported_claimed,
        "SIGTERM handler returned to the protected tenant claim script: {:?}",
        outcomes[0]
    );
    assert!(
        result.is_err(),
        "submit continued after the tenant claim process received SIGTERM: {result:?}"
    );
}

/// Restricts every directory from `leaf` up to `root` to 0700, so the fixture
/// does not depend on the process umask: target state refuses group-writable
/// path components.
fn restrict_tree(root: &std::path::Path, leaf: &std::path::Path) {
    use std::os::unix::fs::PermissionsExt as _;
    for dir in leaf.ancestors().take_while(|dir| dir.starts_with(root)) {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
}
