//! Regression coverage for bounded job client protocols.

#![cfg(all(feature = "system", target_os = "linux"))]
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

use spacedeck_core::gang::GangPlan;
use spacedeck_core::inventory::Host;
use spacedeck_core::job::{JobStatus, StateRoot};
use spacedeck_core::jobs::{JobClient, JobClientError, SubmitRequest};
use spacedeck_core::launch::MANIFEST_FRAME_CEILING;
use spacedeck_core::manifest::RenderedCommand;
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
        path: None,
        state_root: Some(root.to_string_lossy().into_owned()),
        mac: None,
    }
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
                let metadata_command = spacedeck_core::render::WireCommand::default()
                    .render_script(&spacedeck_core::render::Script::new([
                        "cat",
                        "--",
                        &format!("{}/meta.json", state_root.job_dir(&id)),
                    ]))
                    .expect("metadata command");
                if command == metadata_command {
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
    let root = std::env::temp_dir().join(format!(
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
    let root = std::env::temp_dir().join(format!(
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
    assert!(frame.contains(&toml));
    drop(calls);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn authority_claim_is_atomic_framed_and_fingerprint_bound() {
    let root = std::env::temp_dir().join(format!(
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
    let root = std::env::temp_dir().join(format!(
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
    let root = std::env::temp_dir().join(format!(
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

#[tokio::test]
async fn missing_authority_refuses_only_the_new_claim_protocol() {
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    let result = client
        .claim_configured_token(&[], "token", "owner", &"a".repeat(64))
        .await;
    assert!(matches!(
        result,
        Err(JobClientError::TokenAuthorityRequired)
    ));
}

#[tokio::test]
async fn gang_rank_ids_are_stable_and_hostfile_precedes_rank_launches() {
    let root = std::env::temp_dir().join(format!(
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
    let root = std::env::temp_dir().join(format!(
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
    for _ in 0..8 {
        match first_client.status(&target, &rank_one).await {
            Ok(JobStatus::Exited(_) | JobStatus::Killed | JobStatus::Lost) => break,
            Ok(_) | Err(_) => tokio::task::yield_now().await,
        }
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
    assert!(matches!(error, JobClientError::LaunchIndeterminate { .. }));
    assert!(failed.load(Ordering::SeqCst));
    assert!(!cancellation_after_failure.load(Ordering::SeqCst));
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn invalid_gang_admission_fails_before_target_probe_or_publication() {
    let root = std::env::temp_dir().join(format!(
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
    let root = std::env::temp_dir().join(format!("spacedeck-gang-unwind-{}", std::process::id()));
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
        JobClientError::GangCleanupUnresolved {
            source,
            unresolved,
            first_job_id,
            reason,
            ..
        } => {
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

#[tokio::test]
async fn sparse_global_gang_ranks_fail_before_any_target_work() {
    let root = std::env::temp_dir().join(format!("spacedeck-gang-sparse-{}", std::process::id()));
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
    let root = std::env::temp_dir().join(format!(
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
    let root = std::env::temp_dir().join(format!(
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
    let root = std::env::temp_dir().join(format!(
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
    let root = std::env::temp_dir().join(format!(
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
