use super::{
    MAX_RUN_CATALOG_BYTES, MAX_RUN_PRUNE_READ_BYTES, MAX_RUN_SNAPSHOT_BYTES, MAX_RUNS_PER_MANIFEST,
    PRUNE_POLL_CHUNK, PruneObservations, PrunePoll, RUN_MANIFEST_DIRECTORY_DOMAIN,
    RUN_RECORD_DIGEST_DOMAIN, RUN_TARGET_HELPER, RunPinPolicy, RunPruneReadBudget,
    StagedPruneMember, run_cas_outcome,
};
use crate::inventory::Host;
use crate::job::{JobId, JobObservation, JobStatus, PollReport};
use crate::jobs::{JobClient, JobClientError};
use crate::launch::{PruneCandidate, PruneIdentity};
use crate::manifest::ManifestKind;
use crate::run::{RunAuthorityPin, RunBackend, RunId, RunPermitState, RunRecord};
use crate::token;
use crate::token::{SubmissionCandidateHost, SubmissionMember, SubmissionOptions};
use crate::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
use base64::Engine as _;
use base64::engine::general_purpose;
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs::Permissions;
use std::io::Write as _;
use std::os::unix;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Barrier};
use std::{fs, future, iter, process, thread};

fn private_root(root_id: u64) -> PathBuf {
    let base = spacedeck_test_support::scratch_root()
        .canonicalize()
        .expect("temporary directory must resolve without symlinks");
    let root = base.join(format!(
        "spacedeck-run-storage-test-{}-{root_id}",
        process::id()
    ));
    assert!(
        !root.exists(),
        "test root must be unique: {}",
        root.display()
    );
    fs::create_dir(&root).expect("private test root must be created");
    fs::set_permissions(&root, Permissions::from_mode(0o700)).expect("test root must be private");
    root
}

fn registration_record(manifest: &str, run_id: &str, snapshot: &[u8]) -> Vec<u8> {
    serde_json::json!({
        "schema": "spacedeck/run-v1",
        "run_id": run_id,
        "revision": 0,
        "manifest_id": manifest,
        "snapshot_digest": super::run_snapshot_digest(snapshot),
    })
    .to_string()
    .into_bytes()
}

fn invoke_registration(
    root: &Path,
    manifest: &str,
    run_id: &str,
    record: &[u8],
    snapshot: &[u8],
) -> Value {
    invoke_registration_with_helper(root, manifest, run_id, record, snapshot, RUN_TARGET_HELPER)
}

fn invoke_registration_with_helper(
    root: &Path,
    manifest: &str,
    run_id: &str,
    record: &[u8],
    snapshot: &[u8],
    helper: &str,
) -> Value {
    let mdigest = super::run_manifest_directory_digest(manifest);
    let payload = super::run_register_payload(record, snapshot);
    let mut child = Command::new("python3")
        .arg("-c")
        .arg(helper)
        .arg("register")
        .arg(root)
        .arg(&mdigest)
        .arg(run_id)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("python3 run-sidecar helper must start");
    child
        .stdin
        .take()
        .expect("helper stdin must be piped")
        .write_all(&payload)
        .expect("registration frame must reach helper");
    let output = child
        .wait_with_output()
        .expect("run-sidecar helper must finish");
    assert!(
        output.status.success(),
        "helper failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("helper response must be JSON")
}

fn invoke_helper_with_input(
    root: &Path,
    helper: &str,
    arguments: &[String],
    input: &[u8],
) -> Value {
    let mut command = Command::new("python3");
    command
        .arg("-c")
        .arg(helper)
        .arg(arguments.first().expect("helper mode must be present"))
        .arg(root);
    for argument in &arguments[1..] {
        command.arg(argument);
    }
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("python3 run-sidecar helper must start");
    child
        .stdin
        .take()
        .expect("helper stdin must be piped")
        .write_all(input)
        .expect("helper frame must reach helper");
    let output = child
        .wait_with_output()
        .expect("run-sidecar helper must finish");
    assert!(
        output.status.success(),
        "helper failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("helper response must be JSON")
}

fn inject_target_helper_before_main(injected_source: &str) -> String {
    let main = "try:\n    main()";
    assert!(RUN_TARGET_HELPER.contains(main));
    RUN_TARGET_HELPER.replace(main, &format!("{injected_source}\n{main}"))
}

fn seed_catalog_run(root: &Path, manifest: &str, run_id: &str, record: &[u8], snapshot: &[u8]) {
    let directory = root
        .join("runs")
        .join(super::run_manifest_directory_digest(manifest))
        .join(run_id);
    fs::create_dir_all(&directory).expect("seed run directory must exist");
    for parent in [
        directory.parent().unwrap(),
        directory.parent().unwrap().parent().unwrap(),
        directory.as_path(),
    ] {
        fs::set_permissions(parent, Permissions::from_mode(0o700))
            .expect("seed directories must be private");
    }
    let catalog_lock = directory.parent().unwrap().join(".catalog.lock");
    if !catalog_lock.exists() {
        fs::write(&catalog_lock, b"").expect("seed catalog lock must be written");
        fs::set_permissions(&catalog_lock, Permissions::from_mode(0o600))
            .expect("seed catalog lock must be private");
    }
    for (name, bytes) in [
        ("run.json", record),
        ("manifest.snapshot", snapshot),
        (".run.lock", b"".as_slice()),
    ] {
        let path = directory.join(name);
        fs::write(&path, bytes).expect("seed sidecar file must be written");
        fs::set_permissions(&path, Permissions::from_mode(0o600))
            .expect("seed sidecar file must be private");
    }
}

#[test]
fn run_digests_use_distinct_domains_and_canonical_hex() {
    let snapshot = b"kind = 'matrix'\n";
    let digest = super::run_snapshot_digest(snapshot);
    assert!(super::is_lower_hex_digest(&digest));
    assert_ne!(
        digest,
        super::digest_hex(RUN_RECORD_DIGEST_DOMAIN, snapshot)
    );
    assert_eq!(
        super::run_manifest_directory_digest("sweep"),
        super::digest_hex(RUN_MANIFEST_DIRECTORY_DOMAIN, b"sweep")
    );
}

#[test]
fn registration_frame_preserves_exact_record_and_snapshot_bytes() {
    let record = b"{\"schema\":\"spacedeck/run-v1\"}";
    let snapshot = b"kind = 'matrix'\n";
    let framed = super::run_register_payload(record, snapshot);
    let header_end = framed.iter().position(|byte| *byte == b'\n').unwrap();
    assert_eq!(
        &framed[..header_end],
        format!(
            "SPACDECK_RUN_REGISTER_V1 {} {}",
            record.len(),
            snapshot.len()
        )
        .as_bytes()
    );
    assert_eq!(
        &framed[header_end + 1..header_end + 1 + record.len()],
        record
    );
    assert_eq!(&framed[header_end + 1 + record.len()..], snapshot);
}

fn registration_race(ids: [&str; 2], root_id: u64) -> Vec<String> {
    let base = spacedeck_test_support::scratch_root()
        .canonicalize()
        .expect("temporary directory must resolve without symlinks");
    let root = base.join(format!(
        "spacedeck-run-registration-race-{}-{root_id}",
        process::id()
    ));
    assert!(
        !root.exists(),
        "test root must be unique: {}",
        root.display()
    );
    let root = root.to_string_lossy().into_owned();
    let manifest = "race-manifest";
    let mdigest = super::run_manifest_directory_digest(manifest);
    let snapshot = b"kind = 'matrix'\n";
    let barrier = Arc::new(Barrier::new(ids.len()));
    let handles: Vec<_> = ids
        .into_iter()
        .map(|run_id| {
            let run_id = run_id.to_owned();
            let root = root.clone();
            let mdigest = mdigest.clone();
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                let record = serde_json::json!({
                    "schema": "spacedeck/run-v1",
                    "run_id": run_id,
                    "revision": 0,
                    "manifest_id": manifest,
                    "snapshot_digest": super::run_snapshot_digest(snapshot),
                })
                .to_string()
                .into_bytes();
                let payload = super::run_register_payload(&record, snapshot);
                let mut child = Command::new("python3")
                    .arg("-c")
                    .arg(RUN_TARGET_HELPER)
                    .arg("register")
                    .arg(&root)
                    .arg(&mdigest)
                    .arg(&run_id)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()
                    .expect("python3 run-sidecar helper must start");
                let mut stdin = child.stdin.take().expect("helper stdin must be piped");
                barrier.wait();
                stdin
                    .write_all(&payload)
                    .expect("registration frame must reach helper");
                drop(stdin);
                let output = child
                    .wait_with_output()
                    .expect("run-sidecar helper must finish");
                assert!(
                    output.status.success(),
                    "helper failed: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
                let response: Value =
                    serde_json::from_slice(&output.stdout).expect("helper response must be JSON");
                response
                    .get("result")
                    .and_then(Value::as_str)
                    .expect("helper response must carry a result")
                    .to_owned()
            })
        })
        .collect();
    let results: Vec<_> = handles
        .into_iter()
        .map(|handle| handle.join().expect("registration worker must finish"))
        .collect();
    fs::remove_dir_all(&root).expect("private test root must be removed");
    results
}

#[test]
fn concurrent_first_registration_converges_for_same_and_distinct_ids() {
    // The racing registrants are Python processes. Without the interpreter
    // this test used to return, and so pass, having raced nothing.
    Command::new("python3")
        .arg("--version")
        .output()
        .expect("python3 is a prerequisite of this test");
    let first_id = "a".repeat(64);
    let second_id = "b".repeat(64);
    let same = registration_race([&first_id, &first_id], 0);
    assert_eq!(same.iter().filter(|result| *result == "created").count(), 1);
    assert_eq!(
        same.iter().filter(|result| *result == "existing").count(),
        1
    );

    let distinct = registration_race([&first_id, &second_id], 1);
    assert_eq!(
        distinct
            .iter()
            .filter(|result| *result == "created")
            .count(),
        2
    );
}

#[test]
fn committed_registration_publishes_lock_and_exact_retry_is_idempotent() {
    let root = private_root(9001);
    let manifest = "atomic-lock-manifest";
    let run_id = "c".repeat(64);
    let snapshot = b"kind = 'matrix'\n";
    let record = registration_record(manifest, &run_id, snapshot);

    let first = invoke_registration(&root, manifest, &run_id, &record, snapshot);
    assert_eq!(first.get("result").and_then(Value::as_str), Some("created"));
    let committed = root
        .join("runs")
        .join(super::run_manifest_directory_digest(manifest))
        .join(&run_id);
    assert!(committed.join(".run.lock").is_file());

    let retry = invoke_registration(&root, manifest, &run_id, &record, snapshot);
    assert_eq!(
        retry.get("result").and_then(Value::as_str),
        Some("existing")
    );
    fs::remove_dir_all(root).expect("private test root must be removed");

    // A process killed after publishing a directory without its lock must
    // not be mistaken for a committed record on exact retry.
    let interrupted_root = private_root(9006);
    let interrupted_directory = interrupted_root
        .join("runs")
        .join(super::run_manifest_directory_digest(manifest))
        .join(&run_id);
    fs::create_dir_all(&interrupted_directory).expect("interrupted run directory must be created");
    for parent in [
        interrupted_directory.parent().unwrap(),
        interrupted_directory.parent().unwrap().parent().unwrap(),
        interrupted_directory.as_path(),
    ] {
        fs::set_permissions(parent, Permissions::from_mode(0o700))
            .expect("interrupted directories must be private");
    }
    for (name, bytes) in [
        ("run.json", record.as_slice()),
        ("manifest.snapshot", snapshot),
    ] {
        let path = interrupted_directory.join(name);
        fs::write(&path, bytes).expect("interrupted sidecar must be written");
        fs::set_permissions(&path, Permissions::from_mode(0o600))
            .expect("interrupted sidecar must be private");
    }
    let retry = invoke_registration(&interrupted_root, manifest, &run_id, &record, snapshot);
    assert_eq!(
        retry.get("result").and_then(Value::as_str),
        Some("unavailable")
    );
    assert!(!interrupted_directory.join(".run.lock").exists());
    fs::remove_dir_all(interrupted_root).expect("private interrupted test root must be removed");
}

fn assert_exact_staging_retry(manifest: &str, snapshot: &[u8]) {
    let exact_root = private_root(9010);
    let exact_id = "a".repeat(64);
    let exact_record = registration_record(manifest, &exact_id, snapshot);
    assert_eq!(
        invoke_registration(&exact_root, manifest, &exact_id, &exact_record, snapshot)
            .get("result")
            .and_then(Value::as_str),
        Some("created")
    );
    let exact_final = exact_root
        .join("runs")
        .join(super::run_manifest_directory_digest(manifest))
        .join(&exact_id);
    let exact_stage = exact_final
        .parent()
        .unwrap()
        .join(format!(".stage-{exact_id}"));
    fs::rename(&exact_final, &exact_stage)
        .expect("complete committed directory must move to retry staging name");
    assert_eq!(
        invoke_registration(&exact_root, manifest, &exact_id, &exact_record, snapshot)
            .get("result")
            .and_then(Value::as_str),
        Some("created")
    );
    assert!(exact_final.join(".run.lock").is_file());
    assert!(!exact_stage.exists());
    fs::remove_dir_all(exact_root).expect("private test root must be removed");
}

fn assert_incomplete_staging_refused(manifest: &str, snapshot: &[u8]) {
    let incomplete_root = private_root(9011);
    let incomplete_id = "b".repeat(64);
    let incomplete_record = registration_record(manifest, &incomplete_id, snapshot);
    assert_eq!(
        invoke_registration(
            &incomplete_root,
            manifest,
            &incomplete_id,
            &incomplete_record,
            snapshot,
        )
        .get("result")
        .and_then(Value::as_str),
        Some("created")
    );
    let incomplete_final = incomplete_root
        .join("runs")
        .join(super::run_manifest_directory_digest(manifest))
        .join(&incomplete_id);
    let incomplete_stage = incomplete_final
        .parent()
        .unwrap()
        .join(format!(".stage-{incomplete_id}"));
    fs::rename(&incomplete_final, &incomplete_stage)
        .expect("committed directory must move to interrupted staging name");
    fs::remove_file(incomplete_stage.join("run.json"))
        .expect("interrupted stage must be made incomplete");
    assert_eq!(
        invoke_registration(
            &incomplete_root,
            manifest,
            &incomplete_id,
            &incomplete_record,
            snapshot,
        )
        .get("result")
        .and_then(Value::as_str),
        Some("unavailable")
    );
    assert!(incomplete_stage.exists());
    assert!(!incomplete_final.exists());
    fs::remove_dir_all(incomplete_root).expect("private test root must be removed");
}

fn assert_unrelated_staging_refused(manifest: &str, snapshot: &[u8]) {
    let unrelated_root = private_root(9012);
    let source_id = "c".repeat(64);
    let source_record = registration_record(manifest, &source_id, snapshot);
    assert_eq!(
        invoke_registration(
            &unrelated_root,
            manifest,
            &source_id,
            &source_record,
            snapshot
        )
        .get("result")
        .and_then(Value::as_str),
        Some("created")
    );
    let source_final = unrelated_root
        .join("runs")
        .join(super::run_manifest_directory_digest(manifest))
        .join(&source_id);
    let unrelated_stage = source_final
        .parent()
        .unwrap()
        .join(format!(".stage-{source_id}"));
    fs::rename(&source_final, &unrelated_stage)
        .expect("unrelated run directory must become an orphan stage");
    let target_id = "d".repeat(64);
    let target_record = registration_record(manifest, &target_id, snapshot);
    assert_eq!(
        invoke_registration(
            &unrelated_root,
            manifest,
            &target_id,
            &target_record,
            snapshot
        )
        .get("result")
        .and_then(Value::as_str),
        Some("unavailable")
    );
    assert!(unrelated_stage.exists());
    fs::remove_dir_all(unrelated_root).expect("private test root must be removed");
}

fn assert_mismatched_staging_refused(manifest: &str, snapshot: &[u8]) {
    let mismatched_root = private_root(9013);
    let source_id = "e".repeat(64);
    let source_record = registration_record(manifest, &source_id, snapshot);
    assert_eq!(
        invoke_registration(
            &mismatched_root,
            manifest,
            &source_id,
            &source_record,
            snapshot
        )
        .get("result")
        .and_then(Value::as_str),
        Some("created")
    );
    let source_final = mismatched_root
        .join("runs")
        .join(super::run_manifest_directory_digest(manifest))
        .join(&source_id);
    let target_id = "f".repeat(64);
    let mismatched_stage = source_final
        .parent()
        .unwrap()
        .join(format!(".stage-{target_id}"));
    fs::rename(&source_final, &mismatched_stage)
        .expect("different run directory must use requested staging name");
    let target_record = registration_record(manifest, &target_id, snapshot);
    assert_eq!(
        invoke_registration(
            &mismatched_root,
            manifest,
            &target_id,
            &target_record,
            snapshot,
        )
        .get("result")
        .and_then(Value::as_str),
        Some("unavailable")
    );
    assert!(mismatched_stage.exists());
    fs::remove_dir_all(mismatched_root).expect("private test root must be removed");
}

#[test]
fn registration_recovers_only_its_complete_exact_staging_directory() {
    let manifest = "staged-retry-manifest";
    let snapshot = b"kind = 'matrix'\n";
    assert_exact_staging_retry(manifest, snapshot);
    assert_incomplete_staging_refused(manifest, snapshot);
    assert_unrelated_staging_refused(manifest, snapshot);
    assert_mismatched_staging_refused(manifest, snapshot);
}

#[test]
fn staged_registration_retry_resyncs_files_and_ancestry_after_file_fsync_failure() {
    let root = private_root(9015);
    let manifest = "registration-file-sync-retry-manifest";
    let run_id = "8".repeat(64);
    let snapshot = b"kind = 'matrix'\n";
    let record = registration_record(manifest, &run_id, snapshot);
    let helper = inject_target_helper_before_main(
        r#"_original_fsync=os.fsync
_regular_fsyncs=0
def _injected_fsync(fd):
    global _regular_fsyncs
    info=os.fstat(fd)
    root=sys.argv[2]
    failure=os.path.join(root,".staged-file-fsync-failure")
    log=os.path.join(root,".staged-retry-fsyncs")
    if sys.argv[1]=="register" and stat.S_ISREG(info.st_mode):
        _regular_fsyncs+=1
        if _regular_fsyncs==3 and not os.path.exists(failure):
            with open(failure,"x") as marker: marker.write("failed")
            raise OSError("injected staged regular-file fsync failure")
        if os.path.exists(failure):
            with open(log,"a") as marker: marker.write("file\n")
    if sys.argv[1]=="register" and stat.S_ISDIR(info.st_mode) and os.path.exists(failure):
        with open(log,"a") as marker: marker.write("directory\n")
    return _original_fsync(fd)
os.fsync=_injected_fsync"#,
    );

    let first =
        invoke_registration_with_helper(&root, manifest, &run_id, &record, snapshot, &helper);
    assert_eq!(
        first.get("result").and_then(Value::as_str),
        Some("unavailable")
    );
    let stage = root
        .join("runs")
        .join(super::run_manifest_directory_digest(manifest))
        .join(format!(".stage-{run_id}"));
    assert!(root.join(".staged-file-fsync-failure").is_file());
    assert!(stage.join("run.json").is_file());
    assert!(stage.join("manifest.snapshot").is_file());
    assert!(stage.join(".run.lock").is_file());

    let retry =
        invoke_registration_with_helper(&root, manifest, &run_id, &record, snapshot, &helper);
    assert_eq!(retry.get("result").and_then(Value::as_str), Some("created"));
    let observed = fs::read_to_string(root.join(".staged-retry-fsyncs"))
        .expect("retry fsync observations must exist");
    assert!(observed.lines().filter(|line| *line == "file").count() >= 3);
    assert!(observed.lines().filter(|line| *line == "directory").count() >= 3);
    fs::remove_dir_all(root).expect("private test root must be removed");
}

#[test]
fn registration_exact_retry_resyncs_after_post_rename_sync_failure() {
    let root = private_root(9014);
    let manifest = "registration-sync-retry-manifest";
    let run_id = "9".repeat(64);
    let mdigest = super::run_manifest_directory_digest(manifest);
    let snapshot = b"kind = 'matrix'\n";
    let record = registration_record(manifest, &run_id, snapshot);
    let helper = RUN_TARGET_HELPER.replace(
            "try:\n    main()",
            &format!(
                r#"_original_fsync=os.fsync
def _tracked_fsync(fd):
    info=os.fstat(fd)
    root=sys.argv[2]
    if sys.argv[1]=="register" and stat.S_ISREG(info.st_mode) and os.path.exists(os.path.join(root,".injected-fsync-failure")):
        with open(os.path.join(root,".retry-file-fsync"),"a") as marker: marker.write("file\n")
    return _original_fsync(fd)
os.fsync=_tracked_fsync
_original_sync_up=sync_up
def sync_up(path,root):
    if os.path.basename(path)=="{mdigest}" and not os.path.exists(os.path.join(root,".injected-fsync-failure")):
        with open(os.path.join(root,".injected-fsync-failure"),"x") as marker: marker.write("failed")
        raise OSError("injected parent fsync failure")
    if os.path.basename(path)=="{run_id}":
        with open(os.path.join(root,".retry-fsync-seen"),"w") as marker: marker.write("seen")
    return _original_sync_up(path,root)
try:
    main()"#
            ),
        );
    assert_ne!(
        helper, RUN_TARGET_HELPER,
        "fault injection point must exist"
    );

    let first =
        invoke_registration_with_helper(&root, manifest, &run_id, &record, snapshot, &helper);
    assert_eq!(
        first.get("result").and_then(Value::as_str),
        Some("unavailable")
    );
    let final_directory = root.join("runs").join(&mdigest).join(&run_id);
    assert!(final_directory.join("run.json").is_file());
    assert!(root.join(".injected-fsync-failure").is_file());
    assert!(!root.join(".retry-fsync-seen").exists());

    let retry =
        invoke_registration_with_helper(&root, manifest, &run_id, &record, snapshot, &helper);
    assert_eq!(
        retry.get("result").and_then(Value::as_str),
        Some("existing")
    );
    assert!(root.join(".retry-fsync-seen").is_file());
    let file_syncs = fs::read_to_string(root.join(".retry-file-fsync"))
        .expect("exact retry must fsync the observed run files");
    assert!(file_syncs.lines().next().is_some());
    fs::remove_dir_all(root).expect("private test root must be removed");
}

#[test]
fn run_read_reestablishes_cas_replacement_durability_before_returning() {
    let root = private_root(9016);
    let manifest = "cas-read-durability-manifest";
    let run_id = "7".repeat(64);
    let mdigest = super::run_manifest_directory_digest(manifest);
    let snapshot = b"kind = 'matrix'\n";
    let current = registration_record(manifest, &run_id, snapshot);
    assert_eq!(
        invoke_registration(&root, manifest, &run_id, &current, snapshot)
            .get("result")
            .and_then(Value::as_str),
        Some("created")
    );

    let mut next: Value = serde_json::from_slice(&current).unwrap();
    next["revision"] = serde_json::json!(1);
    let replacement = serde_json::to_vec(&next).unwrap();
    let cas_helper = inject_target_helper_before_main(
        r#"_original_fsync=os.fsync
_regular_fsyncs=0
def _injected_fsync(fd):
    global _regular_fsyncs
    info=os.fstat(fd)
    if sys.argv[1]=="cas" and stat.S_ISREG(info.st_mode):
        _regular_fsyncs+=1
        if _regular_fsyncs==2:
            root=sys.argv[2]
            with open(os.path.join(root,".cas-post-replace-fsync-failed"),"x") as marker: marker.write("failed")
            raise OSError("injected post-replace file fsync failure")
    return _original_fsync(fd)
os.fsync=_injected_fsync"#,
    );
    let cas_args = vec![
        "cas".to_owned(),
        mdigest.clone(),
        run_id.clone(),
        "0".to_owned(),
        super::run_record_digest_bytes(&current),
    ];
    let cas_response = invoke_helper_with_input(
        &root,
        &cas_helper,
        &cas_args,
        &super::run_record_payload(&replacement),
    );
    assert_eq!(
        cas_response.get("result").and_then(Value::as_str),
        Some("unavailable")
    );
    assert!(root.join(".cas-post-replace-fsync-failed").is_file());

    let fail_read_helper = inject_target_helper_before_main(
        r#"_original_fsync=os.fsync
def _injected_fsync(fd):
    if sys.argv[1]=="read":
        root=sys.argv[2]
        with open(os.path.join(root,".read-fsync-attempted"),"a") as marker: marker.write("attempt\n")
        raise OSError("injected recovery read fsync failure")
    return _original_fsync(fd)
os.fsync=_injected_fsync"#,
    );
    let read_args = vec!["read".to_owned(), mdigest, run_id];
    let refused = invoke_helper_with_input(&root, &fail_read_helper, &read_args, b"");
    assert_eq!(
        refused.get("result").and_then(Value::as_str),
        Some("unavailable")
    );
    assert!(root.join(".read-fsync-attempted").is_file());

    let tracking_read_helper = inject_target_helper_before_main(
        r#"_original_fsync=os.fsync
def _tracked_fsync(fd):
    info=os.fstat(fd)
    root=sys.argv[2]
    if sys.argv[1]=="read" and stat.S_ISREG(info.st_mode):
        with open(os.path.join(root,".read-regular-fsyncs"),"a") as marker: marker.write("file\n")
    if sys.argv[1]=="read" and stat.S_ISDIR(info.st_mode):
        with open(os.path.join(root,".read-directory-fsyncs"),"a") as marker: marker.write("directory\n")
    return _original_fsync(fd)
os.fsync=_tracked_fsync"#,
    );
    let read = invoke_helper_with_input(&root, &tracking_read_helper, &read_args, b"");
    assert_eq!(read.get("result").and_then(Value::as_str), Some("ok"));
    let files = fs::read_to_string(root.join(".read-regular-fsyncs"))
        .expect("recovery read must fsync the observed sidecar and snapshot");
    assert!(files.lines().count() >= 2);
    let directories = fs::read_to_string(root.join(".read-directory-fsyncs"))
        .expect("recovery read must fsync containing and ancestor directories");
    assert!(directories.lines().count() >= 3);
    fs::remove_dir_all(root).expect("private test root must be removed");
}

#[test]
fn registration_refuses_catalog_entry_and_aggregate_byte_overflow() {
    let manifest = "bounded-catalog-manifest";
    let snapshot = b"kind = 'matrix'\n";

    let count_root = private_root(9002);
    for index in 0..MAX_RUNS_PER_MANIFEST {
        let run_id = format!("{index:064x}");
        let record = registration_record(manifest, &run_id, snapshot);
        seed_catalog_run(&count_root, manifest, &run_id, &record, snapshot);
    }
    let new_id = "f".repeat(64);
    assert!(
        !count_root
            .join("runs")
            .join(super::run_manifest_directory_digest(manifest))
            .join(&new_id)
            .exists()
    );
    let record = registration_record(manifest, &new_id, snapshot);
    let response = invoke_registration(&count_root, manifest, &new_id, &record, snapshot);
    assert_eq!(
        response.get("result").and_then(Value::as_str),
        Some("unavailable")
    );
    fs::remove_dir_all(count_root).expect("private test root must be removed");

    let bytes_root = private_root(9003);
    let existing_id = "1".repeat(64);
    let mut large_record = registration_record(manifest, &existing_id, snapshot);
    assert!(large_record.len() < MAX_RUN_CATALOG_BYTES);
    large_record.resize(MAX_RUN_CATALOG_BYTES, b' ');
    seed_catalog_run(&bytes_root, manifest, &existing_id, &large_record, snapshot);
    let new_id = "2".repeat(64);
    let record = registration_record(manifest, &new_id, snapshot);
    let response = invoke_registration(&bytes_root, manifest, &new_id, &record, snapshot);
    assert_eq!(
        response.get("result").and_then(Value::as_str),
        Some("unavailable")
    );
    fs::remove_dir_all(bytes_root).expect("private test root must be removed");

    let cas_root = private_root(9005);
    let cas_id = "3".repeat(64);
    let current = registration_record(manifest, &cas_id, snapshot);
    seed_catalog_run(&cas_root, manifest, &cas_id, &current, snapshot);
    let sibling_id = "4".repeat(64);
    let sibling = registration_record(manifest, &sibling_id, snapshot);
    seed_catalog_run(&cas_root, manifest, &sibling_id, &sibling, snapshot);
    let mut replacement: Value = serde_json::from_slice(&current).unwrap();
    replacement["revision"] = serde_json::json!(1);
    let mut replacement = serde_json::to_vec(&replacement).unwrap();
    // Equality is permitted for one sidecar. The sibling makes replacing
    // this record with an individually valid max-sized record exceed the
    // aggregate catalog ceiling.
    replacement.resize(MAX_RUN_CATALOG_BYTES, b' ');
    let payload = super::run_record_payload(&replacement);
    let mdigest = super::run_manifest_directory_digest(manifest);
    let expected_digest = super::run_record_digest_bytes(&current);
    let output = Command::new("python3")
        .arg("-c")
        .arg(RUN_TARGET_HELPER)
        .arg("cas")
        .arg(&cas_root)
        .arg(&mdigest)
        .arg(&cas_id)
        .arg("0")
        .arg(expected_digest)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("python3 run-sidecar helper must start");
    let mut child = output;
    child
        .stdin
        .take()
        .expect("helper stdin must be piped")
        .write_all(&payload)
        .expect("CAS frame must reach helper");
    let output = child
        .wait_with_output()
        .expect("run-sidecar helper must finish");
    assert!(
        output.status.success(),
        "helper failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let response: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        response.get("result").and_then(Value::as_str),
        Some("unavailable")
    );
    fs::remove_dir_all(cas_root).expect("private test root must be removed");
}

#[test]
fn catalog_accounting_checks_snapshot_metadata_without_reading_bodies() {
    let root = private_root(9017);
    let manifest = "metadata-only-catalog-manifest";
    let existing_id = "5".repeat(64);
    let large_snapshot = vec![b'x'; MAX_RUN_SNAPSHOT_BYTES];
    let existing_record = registration_record(manifest, &existing_id, &large_snapshot);
    seed_catalog_run(
        &root,
        manifest,
        &existing_id,
        &existing_record,
        &large_snapshot,
    );
    let helper = inject_target_helper_before_main(
        r#"_original_safe_file=safe_file
def _reject_catalog_snapshot_read(path,limit,optional=False):
    if sys.argv[1] in ("register","list") and os.path.basename(path)=="manifest.snapshot":
        root=sys.argv[2]
        with open(os.path.join(root,".catalog-snapshot-body-read"),"x") as marker: marker.write("read")
        raise OSError("catalog accounting must not read snapshot bodies")
    return _original_safe_file(path,limit,optional)
safe_file=_reject_catalog_snapshot_read"#,
    );

    let list_args = vec![
        "list".to_owned(),
        super::run_manifest_directory_digest(manifest),
    ];
    let listed = invoke_helper_with_input(&root, &helper, &list_args, b"");
    assert_eq!(listed.get("result").and_then(Value::as_str), Some("ok"));

    let new_id = "6".repeat(64);
    let small_snapshot = b"kind = 'matrix'\n";
    let new_record = registration_record(manifest, &new_id, small_snapshot);
    let created = invoke_registration_with_helper(
        &root,
        manifest,
        &new_id,
        &new_record,
        small_snapshot,
        &helper,
    );
    assert_eq!(
        created.get("result").and_then(Value::as_str),
        Some("created")
    );
    assert!(!root.join(".catalog-snapshot-body-read").exists());
    fs::remove_dir_all(root).expect("private test root must be removed");
}

#[test]
fn run_storage_refuses_untrusted_writable_ancestor() {
    let root = private_root(9004);
    fs::set_permissions(&root, Permissions::from_mode(0o777))
        .expect("test ancestor must become writable for regression");
    let target_root = root.join("state");
    let manifest = "unsafe-ancestor-manifest";
    let run_id = "d".repeat(64);
    let snapshot = b"kind = 'matrix'\n";
    let record = registration_record(manifest, &run_id, snapshot);

    let response = invoke_registration(&target_root, manifest, &run_id, &record, snapshot);
    assert_eq!(
        response.get("result").and_then(Value::as_str),
        Some("unavailable")
    );
    assert!(!target_root.exists());

    fs::set_permissions(&root, Permissions::from_mode(0o700))
        .expect("test ancestor must be private before cleanup");
    fs::remove_dir_all(root).expect("private test root must be removed");
}

#[test]
fn run_storage_rejects_parent_traversal_before_symlink_normalization() {
    let root = private_root(9008);
    let child = root.join("child");
    fs::create_dir(&child).expect("symlink target parent must exist");
    fs::set_permissions(&child, Permissions::from_mode(0o700))
        .expect("symlink target parent must be private");
    let nested = child.join("nested");
    fs::create_dir(&nested).expect("symlink target must exist");
    fs::set_permissions(&nested, Permissions::from_mode(0o700))
        .expect("symlink target must be private");
    let link = root.join("link");
    unix::fs::symlink(&nested, &link).expect("test symlink must be created");
    let symlink_cancelled = root.join("link").join("..").join("state");
    let ordinary_parent = root.join("child").join("..").join("ordinary-state");
    let manifest = "parent-traversal-manifest";
    let snapshot = b"kind = 'matrix'\n";

    for (target_root, run_id, escaped_state) in [
        (&symlink_cancelled, "e", child.join("state")),
        (&ordinary_parent, "f", root.join("ordinary-state")),
    ] {
        let run_id = run_id.repeat(64);
        let record = registration_record(manifest, &run_id, snapshot);
        let response = invoke_registration(target_root, manifest, &run_id, &record, snapshot);
        assert_eq!(
            response.get("result").and_then(Value::as_str),
            Some("unavailable")
        );
        assert!(!target_root.exists());
        assert!(!escaped_state.exists());
    }

    fs::remove_dir_all(root).expect("private test root must be removed");
}

#[test]
fn prune_run_read_budget_is_aggregate_and_charges_conflict_rereads() {
    let half = MAX_RUN_PRUNE_READ_BYTES / 2;
    let mut exact = RunPruneReadBudget::default();
    assert!(exact.charge(half, 0));
    assert!(exact.charge(0, half));
    assert!(!exact.has_capacity());
    assert!(!exact.charge(1, 0));
    assert_eq!(exact.consumed, MAX_RUN_PRUNE_READ_BYTES);

    let mut rereads = RunPruneReadBudget::default();
    let one_response = 8 * 1024 * 1024 + 16 * 1024 * 1024;
    assert!(rereads.charge(8 * 1024 * 1024, 16 * 1024 * 1024));
    assert!(rereads.charge(8 * 1024 * 1024, 16 * 1024 * 1024));
    assert!(!rereads.charge(8 * 1024 * 1024, 16 * 1024 * 1024));
    assert_eq!(rereads.consumed, one_response * 2);
}

fn polled_running(id: &JobId) -> JobObservation {
    JobObservation {
        id: id.clone(),
        status: JobStatus::Running,
        pgid: Some(4711),
        group_alive: true,
        supervisor_alive: true,
        start_key: None,
        run_id: None,
        run_id_error: None,
        tag: None,
        manifest: None,
        gang: None,
        tenant: false,
        liveness_error: None,
    }
}

fn chunk_test_host() -> Host {
    Host {
        name: "edge".to_owned(),
        addr: "edge".to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 4,
        slots: 4,
        slots_explicit: false,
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

#[tokio::test]
async fn prune_conflict_repoll_uses_bounded_chunks_and_merges_observations() {
    let host = chunk_test_host();
    let ids: Vec<_> = (0..2 * PRUNE_POLL_CHUNK + 44)
        .map(|_| JobId::mint())
        .collect();
    let mut requests = Vec::new();
    let (boot_id, observations) = super::repoll_prune_members(&host, &ids[0], &ids, |chunk| {
        requests.push(chunk.clone());
        future::ready(Ok(PollReport {
            boot_id: "boot-a".to_owned(),
            jobs: chunk.iter().map(polled_running).collect(),
        }))
    })
    .await
    .expect("a consistent chunked re-poll must succeed");

    assert_eq!(
        requests.iter().map(Vec::len).collect::<Vec<_>>(),
        [128, 128, 44],
        "the conflict re-poll must chunk like candidate polling"
    );
    assert_eq!(
        requests.concat(),
        ids,
        "every member is polled exactly once"
    );
    assert_eq!(boot_id, "boot-a");
    let observed: Vec<_> = observations.iter().map(|row| row.id.clone()).collect();
    assert_eq!(observed, ids, "chunk observations merge in member order");
    for id in &ids {
        super::unique_prune_observation(&host, id, &observations)
            .expect("each member keeps exactly one observation");
    }
}

#[tokio::test]
async fn prune_conflict_repoll_rejects_a_boot_identity_change_between_chunks() {
    let host = chunk_test_host();
    let ids: Vec<_> = (0..=PRUNE_POLL_CHUNK).map(|_| JobId::mint()).collect();
    let mut calls = 0_usize;
    let error = super::repoll_prune_members(&host, &ids[0], &ids, |chunk| {
        calls += 1;
        let boot_id = if calls == 1 { "boot-a" } else { "boot-b" };
        future::ready(Ok(PollReport {
            boot_id: boot_id.to_owned(),
            jobs: chunk.iter().map(polled_running).collect(),
        }))
    })
    .await
    .expect_err("a reboot between chunks must not merge observations");
    assert!(
        error.to_string().contains("boot identity"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn prune_conflict_repoll_drops_observations_outside_the_polled_chunk() {
    let host = chunk_test_host();
    let ids: Vec<_> = (0..PRUNE_POLL_CHUNK + 2).map(|_| JobId::mint()).collect();
    let stray = ids[0].clone();
    let (_, observations) = super::repoll_prune_members(&host, &ids[0], &ids, |chunk| {
        let mut jobs: Vec<_> = chunk.iter().map(polled_running).collect();
        // A target answering for a job it was not asked about in this
        // request must not manufacture a duplicate for a member.
        if !chunk.contains(&stray) {
            jobs.push(polled_running(&stray));
        }
        future::ready(Ok(PollReport {
            boot_id: "boot-a".to_owned(),
            jobs,
        }))
    })
    .await
    .expect("a consistent chunked re-poll must succeed");
    super::unique_prune_observation(&host, &stray, &observations)
        .expect("only the requesting chunk's observation is kept");
}

/// A valid run with two held permits pinned to `host` at `revision`, and
/// an exited observation proving each member quiescent.
fn releasable_prune_run(host: &Host, revision: u64) -> (RunRecord, Vec<StagedPruneMember>) {
    let options = SubmissionOptions {
        allow_degraded: false,
        drain_to_completion: true,
        max_parallel: 2,
        max_tenants: None,
        retention_days: 7,
        log_cap_bytes: 4096,
        env_passthrough: Vec::new(),
    };
    let authority = RunAuthorityPin {
        namespace: "fleet".to_owned(),
        locator: "authority".to_owned(),
        endpoint: "authority.example:22".to_owned(),
        backend: RunBackend::Ssh,
        machine_id: "authority-machine".to_owned(),
        physical_state_root: "/var/lib/spacedeck".to_owned(),
        execution_uid: 1000,
        transport_identity_digest: "a".repeat(64),
    };
    let mut record = RunRecord::try_new(
        RunId::parse("b".repeat(64)).unwrap(),
        "sweep",
        ManifestKind::Matrix,
        "c".repeat(64),
        1,
        options,
        "d".repeat(64),
        authority,
        vec![
            SubmissionCandidateHost::try_new(&host.name, "edge:22", "machine-a", "/state/a")
                .unwrap(),
        ],
        vec![
            SubmissionMember::new("member-0", 0),
            SubmissionMember::new("member-1", 1),
        ],
        None,
    )
    .unwrap();
    let mut members = Vec::new();
    for member in ["member-0", "member-1"] {
        let job_id = JobId::mint();
        record
            .reserve_member(member, job_id.as_str(), &host.name, 2)
            .unwrap();
        record.mark_submitted(member, job_id.as_str()).unwrap();
        let observation = JobObservation {
            status: JobStatus::Exited(0),
            pgid: None,
            group_alive: false,
            supervisor_alive: false,
            run_id: Some(record.run_id.clone()),
            manifest: Some(record.manifest_id.clone()),
            ..polled_running(&job_id)
        };
        members.push((job_id, Ok(observation)));
    }
    record.revision = revision;
    record.validate().unwrap();
    (record, members)
}

/// The indexes keep the scans' refusals: a job with two permits, a job
/// with none, and a permit whose member is missing all stop staging, and
/// a re-poll that omits or repeats a member fails that member.
#[test]
fn prune_staging_still_refuses_missing_and_repeated_evidence() {
    let host = chunk_test_host();
    let stage = |record: &RunRecord, members: &[StagedPruneMember]| {
        super::stage_prune_batch(
            &host,
            &record.manifest_id,
            &record.run_id,
            "boot-a",
            members,
            record,
        )
        .unwrap()
        .1
        .map(|error| error.to_string())
    };
    let (record, members) = releasable_prune_run(&host, 3);
    assert_eq!(stage(&record, &members), None);

    let mut doubled = record.clone();
    doubled.permits.push(doubled.permits[0].clone());
    let error = stage(&doubled, &members).expect("a doubled permit must stop staging");
    assert!(error.contains("ambiguous"), "{error}");

    let mut stray = members.clone();
    let unknown = JobId::mint();
    stray[0].0 = unknown.clone();
    if let Ok(observation) = &mut stray[0].1 {
        observation.id = unknown;
    }
    let error = stage(&record, &stray).expect("a job with no permit must stop staging");
    assert!(error.contains("no exact permit"), "{error}");

    let mut orphan = record;
    orphan
        .members
        .retain(|member| member.id != orphan.permits[0].member_id);
    let error = stage(&orphan, &members).expect("a permit with no member must stop staging");
    assert!(error.contains("does not pin"), "{error}");

    let rows: Vec<JobObservation> = members
        .iter()
        .map(|(_, observation)| observation.clone().unwrap())
        .collect();
    let first = &members[0].0;
    let second = &members[1].0;
    let index = PruneObservations::new(&rows);
    assert_eq!(&index.unique(&host, first).unwrap().id, first);
    let repeated = [rows[0].clone(), rows[0].clone(), rows[1].clone()];
    let error = PruneObservations::new(&repeated)
        .unique(&host, first)
        .unwrap_err();
    assert!(error.to_string().contains("duplicate"), "{error}");
    let omitted = [rows[0].clone()];
    let error = PruneObservations::new(&omitted)
        .unique(&host, second)
        .unwrap_err();
    assert!(error.to_string().contains("omitted"), "{error}");
}

#[test]
fn prune_batch_staging_consumes_one_revision_for_all_released_permits() {
    let host = chunk_test_host();
    let (record, members) = releasable_prune_run(&host, u64::MAX - 1);
    let (next, stopped) = super::stage_prune_batch(
        &host,
        &record.manifest_id,
        &record.run_id,
        "boot-a",
        &members,
        &record,
    )
    .expect("a record below the ceiling must stage");
    assert!(stopped.is_none(), "unexpected stop: {stopped:?}");
    let next = next.expect("both held permits must be staged");
    assert_eq!(next.revision, u64::MAX, "the batch advances exactly once");
    assert!(
        next.permits
            .iter()
            .all(|permit| permit.state == RunPermitState::Released),
        "every member's release is staged"
    );
    next.validate_update_from(&record)
        .expect("the staged batch is one legal persisted update");

    let (exhausted, members) = releasable_prune_run(&host, u64::MAX);
    let (next, stopped) = super::stage_prune_batch(
        &host,
        &exhausted.manifest_id,
        &exhausted.run_id,
        "boot-a",
        &members,
        &exhausted,
    )
    .expect("an exhausted record stops staging rather than failing it");
    assert!(next.is_none(), "an exhausted record stages nothing");
    let error = stopped.expect("an exhausted record must be refused");
    assert!(
        error.to_string().contains("exhausted"),
        "unexpected error: {error}"
    );
}

/// Amended 2026-10-31: only `SameStore` admits a measured pin that
/// names the stored pin's store and differs in transport alone, and reports
/// it for re-pinning; an equal pin passes either policy without a re-pin, and
/// any store difference is refused, with or without a transport difference.
#[test]
fn only_a_same_store_transport_difference_is_admitted_for_re_pinning() {
    let stored = releasable_prune_run(&chunk_test_host(), 1).0.authority;
    let admit = |policy, measured: &RunAuthorityPin| {
        super::admit_run_pin(measured, &stored, policy, "authority")
            .map_err(|error| error.to_string())
    };
    let refused = |outcome: Result<bool, String>| {
        outcome.is_err_and(|error| error.contains("transport changed"))
    };
    for policy in [RunPinPolicy::Exact, RunPinPolicy::SameStore] {
        assert_eq!(admit(policy, &stored), Ok(false), "{policy:?}");
    }
    let mut moved = stored.clone();
    moved.endpoint = "203.0.113.8:22".to_owned();
    moved.transport_identity_digest = "e".repeat(64);
    let transport: [fn(&mut RunAuthorityPin); 3] = [
        |pin| pin.endpoint = "203.0.113.8:22".to_owned(),
        |pin| pin.backend = RunBackend::Local,
        |pin| pin.transport_identity_digest = "e".repeat(64),
    ];
    let mut transport_changes = vec![moved];
    for change in transport {
        let mut measured = stored.clone();
        change(&mut measured);
        transport_changes.push(measured);
    }
    for measured in &transport_changes {
        assert_eq!(
            admit(RunPinPolicy::SameStore, measured),
            Ok(true),
            "{measured:?}"
        );
        assert!(
            refused(admit(RunPinPolicy::Exact, measured)),
            "{measured:?}"
        );
    }
    let store: [fn(&mut RunAuthorityPin); 5] = [
        |pin| pin.namespace = "other-fleet".to_owned(),
        |pin| pin.locator = "other-authority".to_owned(),
        |pin| pin.machine_id = "other-machine".to_owned(),
        |pin| pin.physical_state_root = "/var/lib/other".to_owned(),
        |pin| pin.execution_uid = 1001,
    ];
    for change in store {
        for base in iter::once(&stored).chain(&transport_changes) {
            let mut measured = base.clone();
            change(&mut measured);
            for policy in [RunPinPolicy::Exact, RunPinPolicy::SameStore] {
                assert!(refused(admit(policy, &measured)), "{policy:?} {measured:?}");
            }
        }
    }
}

/// Every target answer to a run sidecar CAS maps to its typed outcome; a
/// conflict must carry the stored revision and a canonical digest.
#[test]
fn run_cas_outcome_maps_every_target_answer() {
    use crate::jobs::JobClientError;
    use serde_json::json;

    let stored = "a".repeat(64);
    let outcome = |response: Value| run_cas_outcome("authority", 4, "b".repeat(64), &response);
    assert!(outcome(json!({"result": "ok"})).is_ok());
    match outcome(json!({"result": "conflict", "revision": 5, "digest": stored})) {
        Err(JobClientError::RunRecordConflict {
            host,
            expected_revision,
            expected_digest,
            actual_revision,
            actual_digest,
        }) => assert_eq!(
            (
                host.as_str(),
                expected_revision,
                expected_digest.as_str(),
                actual_revision,
                actual_digest.as_str()
            ),
            ("authority", 4, "b".repeat(64).as_str(), 5, stored.as_str())
        ),
        other => panic!("a conflict answer became {other:?}"),
    }
    for (response, reason) in [
        (
            json!({"result": "conflict", "digest": stored}),
            "omitted revision",
        ),
        (
            json!({"result": "conflict", "revision": 5, "digest": "A".repeat(64)}),
            "omitted digest",
        ),
        (
            json!({"result": "conflict", "revision": 5}),
            "omitted digest",
        ),
        (json!({"result": "stored"}), "unknown run CAS result"),
        (json!({}), "unknown run CAS result"),
    ] {
        let answer = outcome(response);
        assert!(
            matches!(&answer, Err(JobClientError::RunSidecarProtocol { host, message })
                if host == "authority" && message.contains(reason)),
            "{answer:?}"
        );
    }
    for (response, reason) in [
        (
            json!({"result": "unavailable", "reason": "lock busy"}),
            "lock busy",
        ),
        (
            json!({"result": "unavailable"}),
            "target refused run sidecar update",
        ),
    ] {
        let answer = outcome(response);
        assert!(
            matches!(&answer, Err(JobClientError::RunSidecarUnavailable { host, message })
                if host == "authority" && message == reason),
            "{answer:?}"
        );
    }
}

/// Refuses every request: the checks below must decide without a target.
struct NoTarget;

impl Transport for NoTarget {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let host = host.name.clone();
        Box::pin(async move {
            Err(TransportError::Unreachable {
                host,
                message: "no target is expected".to_owned(),
            })
        })
    }
}

/// The retained reason of a prune refusal.
fn prune_refusal(error: &JobClientError) -> &str {
    let JobClientError::RemoteFailed { stderr, .. } = error else {
        panic!("expected a prune refusal, got {error:?}");
    };
    stderr
}

/// A coordinated prune accepts exactly the member ceiling of candidates and
/// refuses one more, or a repeated identity, before any target read.
#[tokio::test]
async fn prune_candidate_validation_is_bounded_at_the_member_ceiling() {
    let host = chunk_test_host();
    let client = JobClient::new(&NoTarget);
    let run_id = RunId::parse("b".repeat(64)).unwrap();
    let candidate = || PruneCandidate {
        job_id: JobId::mint(),
        identity: PruneIdentity::Coordinated(run_id.clone()),
    };
    let mut candidates: Vec<_> = iter::repeat_with(candidate)
        .take(token::MAX_SUBMISSION_MEMBERS)
        .collect();
    client
        .validate_all_prune_candidates(&host, &candidates)
        .await
        .expect("a candidate list at the ceiling is accepted");
    candidates.push(candidate());
    let error = client
        .validate_all_prune_candidates(&host, &candidates)
        .await
        .unwrap_err();
    assert!(
        prune_refusal(&error).contains("exceeds the bounded coordinated-member ceiling"),
        "{error:?}"
    );
    let repeated = [candidates[0].clone(), candidates[0].clone()];
    let error = client
        .validate_all_prune_candidates(&host, &repeated)
        .await
        .unwrap_err();
    assert!(
        prune_refusal(&error).contains("duplicate job identity"),
        "{error:?}"
    );
}

/// A coordinated candidate joins its run group only when its fresh
/// observation names that run and reports no run-identity error.
#[test]
fn prune_grouping_requires_the_exact_fresh_run_identity() {
    let host = chunk_test_host();
    let run_id = RunId::parse("b".repeat(64)).unwrap();
    let other = RunId::parse("c".repeat(64)).unwrap();
    let job_id = JobId::mint();
    let candidates = [PruneCandidate {
        job_id: job_id.clone(),
        identity: PruneIdentity::Coordinated(run_id.clone()),
    }];
    let poll = |run_id: &RunId, run_id_error: Option<&str>| PrunePoll {
        boot_id: "boot-a".to_owned(),
        jobs: BTreeMap::from([(
            job_id.clone(),
            JobObservation {
                run_id: Some(run_id.clone()),
                run_id_error: run_id_error.map(str::to_owned),
                manifest: Some("sweep".to_owned()),
                ..polled_running(&job_id)
            },
        )]),
    };
    let groups = super::group_prune_candidates(&host, &candidates, &poll(&run_id, None)).unwrap();
    assert_eq!(
        groups.keys().collect::<Vec<_>>(),
        [&("sweep".to_owned(), run_id.clone())]
    );
    for observed in [poll(&run_id, Some("unreadable run id")), poll(&other, None)] {
        let error = super::group_prune_candidates(&host, &candidates, &observed).unwrap_err();
        assert!(
            prune_refusal(&error).contains("does not match the candidate run identity"),
            "{error:?}"
        );
    }
}

/// A run read or catalog read maps `ok`, `unavailable` and anything else to
/// success, a typed outage carrying the target's reason, and a protocol error.
#[test]
fn run_read_and_catalog_results_map_each_outcome_to_its_type() {
    let run_id = RunId::parse("b".repeat(64)).unwrap();
    let response = |result: &str| serde_json::json!({ "result": result, "reason": "disk gone" });
    let read = |result| super::run_read_result(&response(result), "authority", "sweep", &run_id);
    let catalog = |result| super::run_catalog_result(&response(result), "authority");
    assert!(read("ok").is_ok() && catalog("ok").is_ok());
    assert!(matches!(
        read("absent"),
        Err(JobClientError::RunNotFound { .. })
    ));
    for outcome in [read("unavailable"), catalog("unavailable")] {
        assert!(
            matches!(&outcome, Err(JobClientError::RunSidecarUnavailable { host, message })
                if host == "authority" && message == "disk gone"),
            "{outcome:?}"
        );
    }
    for outcome in [read("later"), catalog("later"), catalog("absent")] {
        assert!(
            matches!(&outcome, Err(JobClientError::RunSidecarProtocol { .. })),
            "{outcome:?}"
        );
    }
}

/// A run snapshot may reach the protocol ceiling exactly; one byte more is
/// refused as oversized before its digest is compared.
#[test]
fn run_snapshot_decoding_is_bounded_at_the_protocol_ceiling() {
    let (mut record, _) = releasable_prune_run(&chunk_test_host(), 1);
    let snapshot =
        |len| serde_json::json!({ "snapshot": general_purpose::STANDARD.encode(vec![b'x'; len]) });
    record.snapshot_digest = super::run_snapshot_digest(&vec![b'x'; MAX_RUN_SNAPSHOT_BYTES]);
    let decoded =
        super::decode_run_snapshot(&snapshot(MAX_RUN_SNAPSHOT_BYTES), "authority", &record)
            .unwrap();
    assert_eq!(decoded.len(), MAX_RUN_SNAPSHOT_BYTES);
    let error =
        super::decode_run_snapshot(&snapshot(MAX_RUN_SNAPSHOT_BYTES + 1), "authority", &record)
            .unwrap_err();
    assert!(
        matches!(&error, JobClientError::RunSidecarProtocol { message, .. }
            if message.contains("16 MiB protocol ceiling")),
        "{error:?}"
    );
}

/// A catalog entry that brings the aggregate exactly to its ceiling is
/// decoded; one byte past it is refused.
#[test]
fn run_catalog_entries_may_fill_the_aggregate_ceiling_exactly() {
    let (record, _) = releasable_prune_run(&chunk_test_host(), 1);
    let bytes = record.encode().unwrap();
    let encoded = Value::String(general_purpose::STANDARD.encode(&bytes));
    let mut total = MAX_RUN_CATALOG_BYTES - bytes.len();
    let decoded =
        super::decode_run_catalog_entry(&encoded, "authority", "sweep", &mut total).unwrap();
    assert_eq!((decoded, total), (record, MAX_RUN_CATALOG_BYTES));
    let mut total = MAX_RUN_CATALOG_BYTES - bytes.len() + 1;
    let error =
        super::decode_run_catalog_entry(&encoded, "authority", "sweep", &mut total).unwrap_err();
    assert!(
        matches!(&error, JobClientError::RunSidecarProtocol { message, .. }
            if message.contains("aggregate sidecar ceiling")),
        "{error:?}"
    );
}

/// A same-store read tolerates only a transport change in the stored pin; a
/// pin naming another store is refused, as an exact read refuses any change.
#[test]
fn a_same_store_run_read_accepts_only_a_transport_change() {
    let pin = releasable_prune_run(&chunk_test_host(), 1).0.authority;
    let mut retransported = pin.clone();
    retransported.transport_identity_digest = "e".repeat(64);
    let mut moved = pin.clone();
    moved.physical_state_root = "/var/lib/elsewhere".to_owned();
    let check = |policy, stored| super::check_read_pin(policy, &pin, stored, "authority");
    assert!(check(RunPinPolicy::SameStore, &retransported).is_ok());
    for (policy, stored) in [
        (RunPinPolicy::Exact, &retransported),
        (RunPinPolicy::SameStore, &moved),
    ] {
        let outcome = check(policy, stored);
        assert!(
            matches!(&outcome, Err(JobClientError::RunSidecarUnavailable { .. })),
            "{outcome:?}"
        );
    }
}
