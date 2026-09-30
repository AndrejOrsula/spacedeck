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
use spacedeck_core::manifest::ManifestKind;
use spacedeck_core::schedule::{
    SilentObserver, SubmitError, SubmitOptions, Submitted, prepare_submit,
    submit_manifest_with_authority_and_hook,
};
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
        path: None,
        state_root: Some(root.to_string_lossy().into_owned()),
        mac: None,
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
    inner: LocalTransport,
    member_cas_barrier: Arc<tokio::sync::Barrier>,
    member_cas_released: Arc<AtomicBool>,
    member_cas_calls: Arc<AtomicUsize>,
    launch_calls: Arc<AtomicUsize>,
    early_launch_calls: Arc<AtomicUsize>,
}

impl AdmissionBarrierTransport {
    fn new() -> Self {
        Self {
            inner: LocalTransport::new(),
            member_cas_barrier: Arc::new(tokio::sync::Barrier::new(2)),
            member_cas_released: Arc::new(AtomicBool::new(false)),
            member_cas_calls: Arc::new(AtomicUsize::new(0)),
            launch_calls: Arc::new(AtomicUsize::new(0)),
            early_launch_calls: Arc::new(AtomicUsize::new(0)),
        }
    }
}

fn decoded_wire_script(command: &str) -> Option<Vec<u8>> {
    let (_, encoded) = command.split_once("SPACEDECK_SCRIPT_B64=")?;
    let encoded = encoded.split_once(" sh -c '")?.0;
    base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded).ok()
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
        .strip_prefix(b"SPACDECK_SUBMISSION_V1 ")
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
    record
        .get("progress")
        .and_then(|progress| progress.get("launch"))
        .and_then(serde_json::Value::as_str)
        == Some("ready")
        && record
            .get("admission")
            .is_some_and(|admission| !admission.is_null())
        && record
            .get("progress")
            .and_then(|progress| progress.get("launched_members"))
            .is_some_and(|members| members.as_array().is_some_and(Vec::is_empty))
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
        let inner = self.inner.clone();
        let member_cas_barrier = Arc::clone(&self.member_cas_barrier);
        let member_cas_released = Arc::clone(&self.member_cas_released);
        let member_cas_calls = Arc::clone(&self.member_cas_calls);
        let launch_calls = Arc::clone(&self.launch_calls);
        let early_launch_calls = Arc::clone(&self.early_launch_calls);
        Box::pin(async move {
            if member_admission {
                member_cas_calls.fetch_add(1, Ordering::SeqCst);
                member_cas_barrier.wait().await;
                member_cas_released.store(true, Ordering::SeqCst);
            }
            if launch {
                launch_calls.fetch_add(1, Ordering::SeqCst);
                if !member_cas_released.load(Ordering::SeqCst) {
                    early_launch_calls.fetch_add(1, Ordering::SeqCst);
                }
            }
            inner.exec(host, command, stdin).await
        })
    }
}

#[tokio::test]
async fn concurrent_progress_writers_have_one_cas_winner() {
    let root =
        std::env::temp_dir().join(format!("spacedeck-submission-cas-{}", std::process::id()));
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
async fn concurrent_admissions_with_different_host_choices_have_one_cas_winner() {
    let root = std::env::temp_dir().join(format!(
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
    let authority_root = std::env::temp_dir().join(format!(
        "spacedeck-submission-scheduler-authority-{}",
        std::process::id()
    ));
    let worker_root = std::env::temp_dir().join(format!(
        "spacedeck-submission-scheduler-worker-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&authority_root);
    let _ = std::fs::remove_dir_all(&worker_root);
    let authority_host = host("authority", &authority_root);
    let worker_host = host("worker", &worker_root);
    let inventory = vec![authority_host.clone(), worker_host.clone()];
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .expect("machine id")
        .trim()
        .to_owned();
    let authority = TokenAuthority::new("authority", machine_id, "scheduler-race").unwrap();
    let transport = AdmissionBarrierTransport::new();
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
    let full = prepare_submit(
        manifest_text,
        None,
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(inventory.clone()),
    )
    .unwrap();
    let authority_only = prepare_submit(
        manifest_text,
        None,
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(vec![authority_host.clone()]),
    )
    .unwrap();
    let worker_only = prepare_submit(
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
    let claimed = spacedeck_core::schedule::claim_store_and_prune_with_authority(
        &setup_client,
        &full,
        &options,
        &authority,
        &inventory,
    )
    .await
    .expect("initial claim");
    let owner = claimed.submission_owner.expect("owner");
    let expected = claimed.submission_record.expect("record");
    let mut hook_running = expected.clone();
    hook_running.mark_hook_running().unwrap();
    setup_client
        .store_submission_record_cas(
            &authority,
            &inventory,
            "scheduler-race-token",
            &owner,
            &expected,
            &hook_running,
        )
        .await
        .expect("hook running");
    let expected = hook_running;
    let mut hook_completed = expected.clone();
    hook_completed.mark_hook_completed().unwrap();
    setup_client
        .store_submission_record_cas(
            &authority,
            &inventory,
            "scheduler-race-token",
            &owner,
            &expected,
            &hook_completed,
        )
        .await
        .expect("hook completed");

    let first_client = JobClient::new(&transport);
    let second_client = JobClient::new(&transport);
    let first = submit_manifest_with_authority_and_hook(
        &first_client,
        &authority_only,
        &options,
        &authority,
        &inventory,
        &SilentObserver,
        || async { Ok::<(), SubmitError>(()) },
    );
    let second = submit_manifest_with_authority_and_hook(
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
    assert_eq!(
        [first.is_ok(), second.is_ok()]
            .into_iter()
            .filter(|ok| *ok)
            .count(),
        1,
        "exactly one scheduler client may pass the member admission CAS: {first:?} / {second:?}"
    );
    assert_eq!(
        transport.member_cas_calls.load(Ordering::SeqCst),
        2,
        "both clients must reach the durable member admission before launch"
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
    let jobs = first_client
        .jobs_of_manifest_strict(&inventory, "scheduler-race")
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
    let _ = std::fs::remove_dir_all(authority_root);
    let _ = std::fs::remove_dir_all(worker_root);
}

#[tokio::test]
async fn an_excluded_unlaunched_pin_is_unplaced_without_target_mutation() {
    let authority_root = std::env::temp_dir().join(format!(
        "spacedeck-submission-excluded-authority-{}",
        std::process::id()
    ));
    let worker_root = std::env::temp_dir().join(format!(
        "spacedeck-submission-excluded-worker-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&authority_root);
    let _ = std::fs::remove_dir_all(&worker_root);
    let authority_host = host("authority", &authority_root);
    let worker_host = host("worker", &worker_root);
    let inventory = vec![authority_host.clone(), worker_host.clone()];
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .expect("machine id")
        .trim()
        .to_owned();
    let authority = TokenAuthority::new("authority", machine_id, "excluded-pin").unwrap();
    let setup_transport = LocalTransport::new();
    let manifest_text = r#"
[manifest]
name = "excluded-pin"
on = "@all"

[matrix]
seed = ["one"]

[job]
command = ["true"]
"#;
    let full = prepare_submit(
        manifest_text,
        None,
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(inventory.clone()),
    )
    .unwrap();
    let authority_only = prepare_submit(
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

    let setup_client = JobClient::new(&setup_transport);
    let claimed = spacedeck_core::schedule::claim_store_and_prune_with_authority(
        &setup_client,
        &full,
        &options,
        &authority,
        &inventory,
    )
    .await
    .expect("initial claim");
    let owner = claimed.submission_owner.expect("owner");
    let expected = claimed.submission_record.expect("record");

    // Keep the hook pending while its durable member is already pinned. The
    // retry below has no work it can legally launch, so it must not run this
    // caller-owned side effect merely to produce an unplaced answer.
    let mut next = expected.clone();
    next.mark_member_admitted(
        "matrix:0",
        "worker",
        &["authority".to_owned(), "worker".to_owned()],
    )
    .unwrap();
    setup_client
        .store_submission_record_cas(
            &authority,
            &inventory,
            "excluded-pin-token",
            &owner,
            &expected,
            &next,
        )
        .await
        .expect("durable pin");
    let pinned_record = next;

    // The setup CAS above is not part of the retry under test.
    let transport = AdmissionBarrierTransport::new();
    transport.member_cas_calls.store(0, Ordering::SeqCst);
    transport.launch_calls.store(0, Ordering::SeqCst);

    let retry_client = JobClient::new(&transport);
    let hook_called = Arc::new(AtomicBool::new(false));
    let hook_called_by_retry = Arc::clone(&hook_called);
    let submitted = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        submit_manifest_with_authority_and_hook(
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
    let report = match submitted {
        Submitted::Placed(report) => report.report,
        Submitted::AlreadyDone { owner } => panic!("unexpected completed owner {owner}"),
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
        .read_submission_record(&authority, &inventory, "excluded-pin-token", &owner)
        .await
        .expect("read retry record")
        .expect("retry record");
    assert_eq!(
        stored, pinned_record,
        "excluded retry changed durable record"
    );
    let member = stored
        .admission
        .as_ref()
        .and_then(|admission| admission.members.first())
        .expect("durable member");
    assert_eq!(member.host.as_deref(), Some("worker"));
    assert!(stored.progress.launched_members.is_empty(), "{stored:?}");

    let _ = std::fs::remove_dir_all(authority_root);
    let _ = std::fs::remove_dir_all(worker_root);
}
