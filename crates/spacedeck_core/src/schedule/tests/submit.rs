//! Preparation, submission, retry and prune tests.

use std::collections::BTreeMap;

use super::{await_quiescent_job, host};
use crate::inventory::Host;
use crate::job::{JobId, JobStatus};
use crate::jobs::{JobClient, JobClientError, SubmitRequest};
use crate::manifest::{Manifest, PlannedJob};
use crate::schedule::error::{PrepareError, SubmitError};
use crate::schedule::model::{
    JobOutcome, Prepared, PreparedSubmission, SubmitOptions, SubmittedSubmission,
};
use crate::schedule::observer::{DrainObserver, SilentObserver};

#[test]
fn coordinated_retry_accepts_only_a_resolved_member_host() {
    let proposed = crate::token::SubmissionMember::new("matrix:0", 0);
    let pinned = crate::token::SubmissionMember::on_host("matrix:0", 0, "alpha");
    assert!(crate::schedule::retry::coordinated_members_match(
        std::slice::from_ref(&pinned),
        std::slice::from_ref(&proposed)
    ));

    let another_host = crate::token::SubmissionMember::on_host("matrix:0", 0, "beta");
    assert!(!crate::schedule::retry::coordinated_members_match(
        std::slice::from_ref(&another_host),
        std::slice::from_ref(&pinned)
    ));
    let changed_ordinal = crate::token::SubmissionMember::new("matrix:0", 1);
    assert!(!crate::schedule::retry::coordinated_members_match(
        std::slice::from_ref(&pinned),
        std::slice::from_ref(&changed_ordinal)
    ));
}

#[test]
fn run_admission_never_replays_a_stale_host_after_another_writer_wins() {
    let permit = crate::run::RunPermit {
        member_id: "member-1".to_owned(),
        job_id: "0123456789abcdef0123456789abcdef".to_owned(),
        host: "alpha".to_owned(),
        state: crate::run::RunPermitState::Reserved,
    };
    let winning = crate::run::RunReserveResult::ExistingIdentical {
        permit: permit.clone(),
    };

    assert!(crate::schedule::run_admission::run_reservation_matches_candidate(&winning, "alpha"));
    assert!(!crate::schedule::run_admission::run_reservation_matches_candidate(&winning, "beta"));
    assert!(
        !crate::schedule::run_admission::run_reservation_matches_candidate(
            &crate::run::RunReserveResult::ExistingIdentical {
                permit: crate::run::RunPermit {
                    state: crate::run::RunPermitState::Released,
                    ..permit
                },
            },
            "alpha"
        )
    );
}

fn submission_options() -> crate::token::SubmissionOptions {
    crate::token::SubmissionOptions {
        allow_degraded: false,
        drain_to_completion: true,
        max_parallel: 1,
        max_tenants: None,
        retention_days: 0,
        log_cap_bytes: 4096,
        env_passthrough: Vec::new(),
    }
}

#[test]
fn manifest_store_outcomes_are_typed_before_placement() {
    let target = host("authority", &[], 1);
    let definite = crate::schedule::retry::manifest_store_error(
        &target,
        "sweep",
        JobClientError::RemoteFailed {
            operation: "manifest store".to_owned(),
            host: target.name.clone(),
            exit: 1,
            stderr: "disk full".to_owned(),
        },
    );
    assert!(matches!(definite, SubmitError::ManifestStore { .. }));
    assert!(definite.to_string().contains("no jobs were launched"));

    let timed_out = crate::schedule::retry::manifest_store_error(
        &target,
        "sweep",
        JobClientError::Transport(crate::transport::TransportError::TimedOut {
            host: target.name.clone(),
            timeout_ms: 30_000,
        }),
    );
    assert!(matches!(
        timed_out,
        SubmitError::ManifestStoreIndeterminate { .. }
    ));
    assert!(timed_out.to_string().contains("remains in place"));

    let lost_status = crate::schedule::retry::manifest_store_error(
        &target,
        "sweep",
        JobClientError::RemoteFailed {
            operation: "manifest store".to_owned(),
            host: target.name.clone(),
            exit: -1,
            stderr: "the remote command ended without an exit status".to_owned(),
        },
    );
    assert!(matches!(
        lost_status,
        SubmitError::ManifestStoreIndeterminate { .. }
    ));

    let missing_ack = crate::schedule::retry::manifest_store_error(
        &target,
        "sweep",
        JobClientError::RemoteFailed {
            operation: "manifest store".to_owned(),
            host: target.name.clone(),
            exit: 1,
            stderr: "the target could not decode the manifest".to_owned(),
        },
    );
    assert!(matches!(
        missing_ack,
        SubmitError::ManifestStoreIndeterminate { .. }
    ));
}

/// A three-point manifest over two hosts, as a submit reads it.
const MANIFEST: &str = r#"
[manifest]
name = "sweep"
on = "edge"

[job]
command = ["true"]

[matrix]
seed = ["1", "2", "3"]
"#;

fn two_hosts() -> Vec<Host> {
    vec![host("edge", &[], 4), host("relay01", &[], 4)]
}

/// The bug this pins sends work to the wrong machine: an `--on` override
/// applied beside the manifest rather than to it widens the candidate list
/// and is then filtered straight back out by the job's own copy of `on`,
/// so the plan names one host and the job runs on another.
#[test]
fn an_override_reaches_the_manifest_before_expansion() {
    let prepared = crate::schedule::prepare::prepare_submit(
        MANIFEST,
        Some("relay01"),
        None,
        &crate::inventory::Limits::default(),
        &|expression| {
            assert_eq!(expression, "relay01", "nothing should resolve the old set");
            Ok(vec![host("relay01", &[], 4)])
        },
    )
    .unwrap();
    assert_eq!(prepared.expression, "relay01");
    assert_eq!(prepared.manifest.manifest.on, "relay01");
    assert!(
        prepared.planned.iter().all(|job| job.on == "relay01"),
        "every planned job carries the override, so the scheduler agrees with the plan"
    );
    assert_eq!(prepared.planned.len(), 3);
    // And the stored copy carries it too. `resume` takes its host set from
    // the text a target holds, so a submit narrowed to one machine that
    // stored the manifest's original expression would be resumed across
    // every machine that expression matches.
    let stored = Manifest::from_toml(&prepared.text).unwrap();
    assert_eq!(stored.manifest.on, "relay01");

    // Nothing overridden, nothing rewritten: the bytes that were read are
    // the bytes that are stored, comments included.
    let untouched = crate::schedule::prepare::prepare_submit(
        MANIFEST,
        None,
        None,
        &crate::inventory::Limits::default(),
        &|_| Ok(two_hosts()),
    )
    .unwrap();
    assert_eq!(untouched.text, MANIFEST);
}

/// A manifest may lower the configured cap and never raise it: a
/// blast-radius limit a submitted file can widen is not a limit.
#[test]
fn a_manifest_cannot_raise_the_configured_parallelism_cap() {
    let limits = crate::inventory::Limits {
        max_running_per_manifest: 2,
        ..crate::inventory::Limits::default()
    };
    let text = MANIFEST.replace("[job]", "max_parallel = 64\n\n[job]");
    let prepared =
        crate::schedule::prepare::prepare_submit(&text, None, None, &limits, &|_| Ok(two_hosts()))
            .unwrap();
    assert_eq!(prepared.max_parallel, 2);

    // And the caller's own request is capped the same way.
    let prepared =
        crate::schedule::prepare::prepare_submit(MANIFEST, None, Some(99), &limits, &|_| {
            Ok(two_hosts())
        })
        .unwrap();
    assert_eq!(prepared.max_parallel, 2);

    // Lowering works, which is the half that has to keep working.
    let text = MANIFEST.replace("[job]", "max_parallel = 1\n\n[job]");
    let prepared =
        crate::schedule::prepare::prepare_submit(&text, None, None, &limits, &|_| Ok(two_hosts()))
            .unwrap();
    assert_eq!(prepared.max_parallel, 1);
}

#[test]
fn a_narrowed_submit_stores_the_manifest_that_ran_and_not_the_one_it_came_from() {
    let limits = crate::inventory::Limits::default();
    let axes = vec![(
        "seed".to_owned(),
        vec![crate::manifest::AxisValue::Str("2".to_owned())],
    )];
    let prepared = crate::schedule::prepare::prepare_submit_with(
        MANIFEST,
        None,
        &axes,
        None,
        &limits,
        &|_| Ok(two_hosts()),
    )
    .unwrap();
    assert_eq!(prepared.planned.len(), 1);

    // The stored copy is what `resume` reads from a target. If it
    // were the original, resuming a one-seed run would place the other two
    // seeds — work nobody asked for, from a manifest nobody submitted.
    let stored = Manifest::from_toml(&prepared.text).unwrap();
    assert_eq!(stored.matrix["seed"].len(), 1);

    // An axis this manifest does not have is refused rather than added.
    let bogus = vec![("seeds".to_owned(), vec![crate::manifest::AxisValue::Int(2)])];
    let error = crate::schedule::prepare::prepare_submit_with(
        MANIFEST,
        None,
        &bogus,
        None,
        &limits,
        &|_| Ok(two_hosts()),
    )
    .unwrap_err();
    assert!(format!("{error}").contains("no axis \"seeds\""), "{error}");
}

#[test]
fn retry_candidates_preserve_the_original_order_and_current_intersection() {
    let record = crate::token::SubmissionRecord::new_with_candidates(
        "a".repeat(64),
        "sweep",
        crate::manifest::ManifestKind::Matrix,
        "b".repeat(64),
        1_725_000_000_123,
        submission_options(),
        vec!["b".to_owned(), "a".to_owned()],
        vec![crate::token::SubmissionMember::new("matrix:0", 0)],
    )
    .unwrap();
    let original = vec![host("b", &[], 1), host("a", &[], 1)];
    let current = vec![host("a", &[], 1), host("b", &[], 1)];
    let retry =
        crate::schedule::retry::retry_submission_hosts(&record, original, &current, true).unwrap();
    assert_eq!(
        retry
            .iter()
            .map(|host| host.name.as_str())
            .collect::<Vec<_>>(),
        ["b", "a"],
        "reordering the current inventory must not change the immutable candidate order"
    );

    let disjoint = vec![host("c", &[], 1)];
    let error = crate::schedule::retry::retry_submission_hosts(
        &record,
        vec![host("b", &[], 1), host("a", &[], 1)],
        &disjoint,
        true,
    )
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("no host in common with the immutable submission candidates"),
        "{error}"
    );
}

#[test]
fn submission_snapshot_backend_changes_refuse_before_retry_side_effects() {
    let ssh = crate::token::SubmissionCandidateHost::new(
        "edge",
        "edge.example.test",
        "machine-edge",
        "/home/user/.local/state/spacedeck/machine-edge",
    )
    .unwrap();
    let local = ssh
        .clone()
        .with_local_identity(crate::inventory::LocalIdentity {
            uid: 1000,
            hostname: "edge-kernel".to_owned(),
        })
        .unwrap();

    assert!(
        crate::schedule::record::submission_candidate_identities_match(
            std::slice::from_ref(&ssh),
            std::slice::from_ref(&ssh)
        )
    );
    assert!(
        !crate::schedule::record::submission_candidate_identities_match(
            std::slice::from_ref(&ssh),
            std::slice::from_ref(&local)
        )
    );
    assert!(
        !crate::schedule::record::submission_candidate_identities_match(
            std::slice::from_ref(&local),
            std::slice::from_ref(&ssh)
        )
    );
    assert!(
        !crate::schedule::record::submission_candidate_identities_match(
            &[],
            std::slice::from_ref(&local)
        )
    );

    let mut changed_endpoint = ssh.clone();
    changed_endpoint.addr = "replacement.example.test".to_owned();
    assert!(
        !crate::schedule::record::submission_candidate_identities_match(
            std::slice::from_ref(&ssh),
            std::slice::from_ref(&changed_endpoint)
        )
    );
}

#[cfg(feature = "system")]
#[test]
fn local_snapshot_rejects_a_fixture_transport_without_approval_identity() {
    let mut host = host("local", &[], 1);
    host.local = true;
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let error = crate::schedule::record::submission_local_identity(&client, &host).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("no local transport approval identity"),
        "{error}"
    );
}

#[test]
fn an_unlaunched_pinned_matrix_member_is_reported_when_narrowed_away() {
    let mut record = crate::token::SubmissionRecord::new_with_candidates(
        "a".repeat(64),
        "sweep",
        crate::manifest::ManifestKind::Matrix,
        "b".repeat(64),
        1_725_000_000_123,
        submission_options(),
        vec!["a".to_owned(), "b".to_owned()],
        vec![crate::token::SubmissionMember::new("matrix:0", 0)],
    )
    .unwrap();
    record.mark_hook_running().unwrap();
    record.mark_hook_completed().unwrap();
    record
        .mark_member_admitted("matrix:0", "a", &["a".to_owned(), "b".to_owned()])
        .unwrap();

    let manifest = crate::manifest::Manifest::from_toml(
        r#"
[manifest]
name = "sweep"
on = "@all"
[job]
command = ["true"]
"#,
    )
    .unwrap();
    let mut host_sets = BTreeMap::new();
    host_sets.insert("@all".to_owned(), ["b".to_owned()].into_iter().collect());
    let prepared = Prepared {
        manifest,
        planned: vec![PlannedJob {
            index: 0,
            axes: BTreeMap::new(),
            slots: 1,
            require: Vec::new(),
            on: "@all".to_owned(),
        }],
        hosts: vec![host("b", &[], 1)],
        host_sets,
        expression: "@all".to_owned(),
        max_parallel: 1,
        text: String::new(),
        limits: crate::inventory::Limits::default(),
    };
    let (remaining, unplaced) =
        crate::schedule::retry::narrow_matrix_retry(&record, &prepared, prepared.planned.clone())
            .unwrap();
    assert!(remaining.is_empty());
    assert_eq!(unplaced.len(), 1);
    assert_eq!(unplaced[0].0, 0);
    assert!(unplaced[0].1.contains("outside the current host selection"));

    // A recovered launch is already accounted for and must not become an
    // unplaced point merely because the current selection leaves its pin
    // out. Recovery removes it before this helper normally runs; this
    // direct input keeps the invariant explicit at the seam.
    let mut launched = record;
    launched.mark_member_launched("matrix:0").unwrap();
    let (remaining, unplaced) =
        crate::schedule::retry::narrow_matrix_retry(&launched, &prepared, prepared.planned.clone())
            .unwrap();
    assert!(remaining.is_empty());
    assert!(unplaced.is_empty());
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn an_inventory_alias_remap_is_refused_during_retry_probe() {
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-alias-remap-{}-{}",
        std::process::id(),
        crate::ring::now_unix_ms()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let mut original = host("alias", &[], 1);
    original.addr = "alias.example.test".to_owned();
    original.state_root = Some(root.to_string_lossy().into_owned());
    let transport = crate::transport::LocalTransport::new();
    let client = crate::jobs::JobClient::new(&transport);
    let identities =
        crate::schedule::record::capture_submission_host_identities(&client, &[original.clone()])
            .await
            .unwrap();
    let record = crate::token::SubmissionRecord::new_with_candidates_and_identities(
        "a".repeat(64),
        "sweep",
        crate::manifest::ManifestKind::Matrix,
        "b".repeat(64),
        1_725_000_000_123,
        submission_options(),
        vec!["alias".to_owned()],
        identities,
        vec![crate::token::SubmissionMember::new("matrix:0", 0)],
    )
    .unwrap();
    let mut replacement = original;
    replacement.addr = "replacement.example.test".to_owned();
    let error =
        crate::schedule::record::submission_candidate_hosts(&client, &record, &[replacement])
            .await
            .unwrap_err();
    assert!(
        error.to_string().contains("different target identity"),
        "{error}"
    );
    let _ = std::fs::remove_dir_all(root);
}

#[cfg(all(feature = "system", target_os = "linux"))]
fn backdate_ended(state_root: &std::path::Path, id: &JobId) {
    let ended = state_root.join("jobs").join(id.as_str()).join("ended");
    let file = std::fs::OpenOptions::new().write(true).open(ended).unwrap();
    let old = std::time::SystemTime::now()
        .checked_sub(std::time::Duration::from_secs(2 * 24 * 60 * 60))
        .unwrap();
    file.set_times(std::fs::FileTimes::new().set_modified(old))
        .unwrap();
}

/// The real local host transport, counting run-sidecar CAS commands.
#[cfg(all(feature = "system", target_os = "linux"))]
///
/// When armed, the next CAS first finds its sidecar one revision ahead of
/// what the caller read, exactly as if another writer had won the flock.
struct CountRunCas {
    inner: crate::local::HostTransport,
    cas: std::sync::atomic::AtomicUsize,
    conflict_once: std::sync::Mutex<Option<std::path::PathBuf>>,
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl crate::transport::Transport for CountRunCas {
    fn approval_identity(
        &self,
        host: &Host,
    ) -> Result<serde_json::Value, crate::transport::TransportError> {
        self.inner.approval_identity(host)
    }

    fn wire_command_for<'a>(
        &'a self,
        host: &'a Host,
        wire: &'a crate::render::WireCommand,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::render::WireCommand, crate::transport::TransportError>,
    > {
        self.inner.wire_command_for(host, wire)
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
    > {
        if FailProgressAfterTargetAck::is_run_cas(command) {
            self.cas.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if let Some(path) = self.conflict_once.lock().unwrap().take() {
                let mut competing =
                    crate::run::RunRecord::decode(&std::fs::read(&path).unwrap()).unwrap();
                competing.revision += 1;
                std::fs::write(&path, competing.encode().unwrap()).unwrap();
            }
        }
        self.inner.exec(host, command, stdin)
    }
}

/// Coordinated prune releases every quiescent held permit of one run in a
/// single sidecar CAS — one revision, one target round trip — rather than
/// one CAS per member, and still prunes exactly those members.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn coordinated_prune_releases_one_run_s_members_in_one_cas() {
    assert_prune_releases_run_members_together(false).await;
}

/// A competing writer between read and CAS costs one more CAS for the
/// whole run, restaged from a reread record and one batched re-poll.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn coordinated_prune_retries_a_conflicted_run_release_as_one_cas() {
    assert_prune_releases_run_members_together(true).await;
}

/// Every regular file under `root`, symlinks not followed.
#[cfg(all(feature = "system", target_os = "linux"))]
fn walk_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory).unwrap() {
            let entry = entry.unwrap();
            let kind = entry.file_type().unwrap();
            if kind.is_dir() {
                pending.push(entry.path());
            } else if kind.is_file() {
                files.push(entry.path());
            }
        }
    }
    files
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[allow(
    clippy::too_many_lines,
    reason = "submit, quiescence, aging, counted prune, and sidecar assertions stay in order"
)]
async fn assert_prune_releases_run_members_together(inject_conflict: bool) {
    use std::sync::atomic::Ordering;

    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-prune-one-cas-{}-{}",
        std::process::id(),
        JobId::mint().as_str()
    ));
    std::fs::create_dir(&root).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let mut target = host("authority", &[], 3);
    target.local = true;
    target.state_root = Some(root.to_string_lossy().into_owned());
    let inventory = vec![target.clone()];
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .unwrap()
        .trim()
        .to_owned();
    let authority =
        crate::token::TokenAuthority::new("authority", machine_id, "prune-one-cas").unwrap();
    let transport = CountRunCas {
        inner: crate::local::HostTransport::from_ssh(crate::ssh::SshTransport::new(
            crate::ssh::SshConfigFile::default(),
            "fixture-user".to_owned(),
        )),
        cas: std::sync::atomic::AtomicUsize::new(0),
        conflict_once: std::sync::Mutex::new(None),
    };
    let client = crate::jobs::JobClient::new(&transport);
    let manifest_text = r#"
[manifest]
name = "prune-one-cas"
on = "authority"

[job]
command = ["true"]

[matrix]
seed = ["zero", "one", "two"]
"#;
    let prepared = crate::schedule::prepare::prepare_submit(
        manifest_text,
        None,
        Some(3),
        &crate::inventory::Limits::default(),
        &|_| Ok(inventory.clone()),
    )
    .unwrap();
    let options = SubmitOptions {
        token: Some("prune-one-cas-token".to_owned()),
        drain_to_completion: false,
        concurrency: 3,
        ..SubmitOptions::default()
    };
    let submitted = crate::schedule::submit::submit_prepared_with_run_authority(
        &client,
        &PreparedSubmission::Matrix(prepared),
        &options,
        &authority,
        &inventory,
        &SilentObserver,
    )
    .await
    .unwrap();
    let run_id = submitted.run_id;
    let before = crate::schedule::resume::select_coordinated_run(
        &client,
        &authority,
        &inventory,
        "prune-one-cas",
        Some(&run_id),
    )
    .await
    .unwrap()
    .record;
    assert_eq!(before.permits.len(), 3, "{before:?}");
    assert!(
        before
            .permits
            .iter()
            .all(|permit| permit.state == crate::run::RunPermitState::Submitted),
        "every member must still hold its permit before the prune: {before:?}"
    );
    let state_root =
        std::path::PathBuf::from(client.context(&target).await.unwrap().state_root.path());
    let ids: Vec<JobId> = before
        .permits
        .iter()
        .map(|permit| JobId::parse(&permit.job_id).unwrap())
        .collect();
    for id in &ids {
        await_quiescent_job(&client, &target, id).await;
        backdate_ended(&state_root, id);
    }

    transport.cas.store(0, Ordering::Relaxed);
    if inject_conflict {
        let sidecars: Vec<_> = walk_files(&root)
            .into_iter()
            .filter(|path| path.file_name().is_some_and(|name| name == "run.json"))
            .collect();
        assert_eq!(sidecars.len(), 1, "{sidecars:?}");
        *transport.conflict_once.lock().unwrap() = sidecars.into_iter().next();
    }
    let pruned = client
        .prune_with_run_authority(&target, 1, Some(&authority), &inventory)
        .await
        .unwrap();
    let cas = transport.cas.load(Ordering::Relaxed);
    let after = client
        .read_run_with_authority(Some(&authority), &inventory, "prune-one-cas", &run_id)
        .await
        .unwrap()
        .record;
    let remaining: Vec<_> = ids
        .iter()
        .filter(|id| state_root.join("jobs").join(id.as_str()).exists())
        .collect();
    std::fs::remove_dir_all(&root).unwrap();

    assert_eq!(pruned, 3);
    assert!(remaining.is_empty(), "{remaining:?}");
    let rounds = if inject_conflict { 2 } else { 1 };
    assert_eq!(cas, rounds, "one run's members must be released in one CAS");
    assert!(transport.conflict_once.lock().unwrap().is_none());
    assert_eq!(after.revision, before.revision + rounds as u64);
    assert_eq!(after.permits.len(), before.permits.len());
    for (prior, permit) in before.permits.iter().zip(&after.permits) {
        assert_eq!(permit.member_id, prior.member_id);
        assert_eq!(permit.job_id, prior.job_id);
        assert_eq!(permit.host, prior.host);
        assert_eq!(permit.state, crate::run::RunPermitState::Released);
    }
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[derive(Clone, Copy)]
enum AckProgressFault {
    RunSidecarCas,
    SubmissionRecordCas,
}

#[cfg(all(feature = "system", target_os = "linux"))]
struct FailProgressAfterTargetAck {
    inner: crate::local::HostTransport,
    target_name: String,
    fault: AckProgressFault,
    acknowledged: std::sync::atomic::AtomicBool,
    acknowledgements: std::sync::atomic::AtomicUsize,
    injected_failures: std::sync::atomic::AtomicUsize,
    /// Total injections allowed, so a later retry can observe the
    /// authority without another fault.
    injection_limit: usize,
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl FailProgressAfterTargetAck {
    fn decoded_script(command: &str) -> Option<String> {
        use base64::Engine as _;

        let encoded = command
            .split_whitespace()
            .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))?;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .ok()?;
        String::from_utf8(bytes).ok()
    }

    fn is_run_cas(command: &str) -> bool {
        Self::decoded_script(command).is_some_and(|script| {
            script.contains("SPACDECK_RUN_RECORD_V1") && script.contains("'cas'")
        })
    }

    fn should_fail(&self, command: &str, stdin: Option<&[u8]>) -> bool {
        if !self.acknowledged.load(std::sync::atomic::Ordering::Acquire)
            || self
                .injected_failures
                .load(std::sync::atomic::Ordering::Acquire)
                >= self.injection_limit
        {
            return false;
        }
        match self.fault {
            AckProgressFault::RunSidecarCas => Self::is_run_cas(command),
            AckProgressFault::SubmissionRecordCas => {
                stdin.is_some_and(|bytes| bytes.starts_with(b"SPACDECK_SUBMISSION_V1 "))
            }
        }
    }
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl crate::transport::Transport for FailProgressAfterTargetAck {
    fn approval_identity(
        &self,
        host: &Host,
    ) -> Result<serde_json::Value, crate::transport::TransportError> {
        self.inner.approval_identity(host)
    }

    fn wire_command_for<'a>(
        &'a self,
        host: &'a Host,
        wire: &'a crate::render::WireCommand,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::render::WireCommand, crate::transport::TransportError>,
    > {
        self.inner.wire_command_for(host, wire)
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
    > {
        Box::pin(async move {
            if host.name == self.target_name && self.should_fail(command, stdin) {
                self.acknowledged
                    .store(false, std::sync::atomic::Ordering::Release);
                self.injected_failures
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Err(crate::transport::TransportError::ExecFailed {
                    host: host.name.clone(),
                    message: "injected authority progress failure after target ack".to_owned(),
                });
            }
            let outcome = self.inner.exec(host, command, stdin).await?;
            if host.name == self.target_name
                && outcome
                    .stdout
                    .lines()
                    .any(|line| line.starts_with("job_id="))
            {
                self.acknowledgements
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.acknowledged
                    .store(true, std::sync::atomic::Ordering::Release);
            }
            Ok(outcome)
        })
    }
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[derive(Clone, Copy)]
enum ExpectedAckProgressSource {
    RunSidecar,
    SubmissionRecord,
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[allow(
    clippy::too_many_lines,
    reason = "exercise target acknowledgement, authority failure, exact evidence, and safe cleanup together"
)]
async fn assert_post_ack_progress_failure(
    kind: crate::manifest::ManifestKind,
    fault: AckProgressFault,
    expected_source: ExpectedAckProgressSource,
    expected_member: &str,
    expected_observer_placements: usize,
    expected_permit_state: crate::run::RunPermitState,
) {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Events(AtomicUsize);
    impl DrainObserver for Events {
        fn placed(&self, _outcome: &JobOutcome) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let suffix = format!(
        "{}-{}-{}",
        std::process::id(),
        crate::ring::now_unix_ms(),
        JobId::mint().as_str()
    );
    let manifest_id = match kind {
        crate::manifest::ManifestKind::Matrix => format!("ack-matrix-{suffix}"),
        crate::manifest::ManifestKind::Gang => format!("ack-gang-{suffix}"),
    };
    let root = spacedeck_test_support::scratch_root().join(format!("spacedeck-{manifest_id}"));
    {
        use std::os::unix::fs::DirBuilderExt;
        let mut builder = std::fs::DirBuilder::new();
        builder.mode(0o700);
        builder.create(&root).unwrap();
    }
    let mut target = host(&manifest_id, &[], 1);
    target.local = true;
    target.peer_addr = Some("127.0.0.1".to_owned());
    target.state_root = Some(root.to_string_lossy().into_owned());
    let inventory = vec![target.clone()];
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .unwrap()
        .trim()
        .to_owned();
    let authority = crate::token::TokenAuthority::new(
        &target.name,
        machine_id,
        format!("ack-progress-{suffix}"),
    )
    .unwrap();
    let transport = FailProgressAfterTargetAck {
        inner: crate::local::HostTransport::from_ssh(crate::ssh::SshTransport::new(
            crate::ssh::SshConfigFile::default(),
            "fixture-user".to_owned(),
        )),
        target_name: target.name.clone(),
        fault,
        acknowledged: std::sync::atomic::AtomicBool::new(false),
        acknowledgements: AtomicUsize::new(0),
        injected_failures: AtomicUsize::new(0),
        injection_limit: 1,
    };
    let client = JobClient::new(&transport);
    let command = match kind {
        crate::manifest::ManifestKind::Matrix => format!(
            "[manifest]\nname = {manifest_id:?}\non = {:?}\n\n[job]\ncommand = [\"true\"]\n\n[matrix]\npoint = [\"only\"]\n",
            target.name
        ),
        crate::manifest::ManifestKind::Gang => format!(
            "[manifest]\nname = {manifest_id:?}\nkind = \"gang\"\non = {:?}\nworkers = 1\nmin_workers = 1\n\n[job]\ncommand = [\"true\"]\nslots_per_job = 1\n",
            target.name
        ),
    };
    let prepared = crate::schedule::prepare::prepare_submission(
        &command,
        None,
        Some(1),
        &crate::inventory::Limits::default(),
        &|_| Ok(inventory.clone()),
    )
    .unwrap();
    let options = SubmitOptions {
        token: Some(format!("token-{suffix}")),
        drain_to_completion: false,
        concurrency: 1,
        ..SubmitOptions::default()
    };
    let expected_run_id = crate::schedule::submit::submission_run_id(&prepared, &options).unwrap();
    let observer = Events(AtomicUsize::new(0));
    let error = crate::schedule::submit::submit_prepared_with_run_authority(
        &client, &prepared, &options, &authority, &inventory, &observer,
    )
    .await
    .expect_err("injected post-ack progress write must fail the submit");
    assert_eq!(
        transport.acknowledgements.load(Ordering::Relaxed),
        1,
        "exactly one target launch acknowledgement was observed"
    );
    assert_eq!(
        transport.injected_failures.load(Ordering::Relaxed),
        1,
        "the authority failure was injected after that acknowledgement"
    );
    assert_eq!(
        observer.0.load(Ordering::Relaxed),
        expected_observer_placements,
        "observer count records only callbacks already emitted before failure"
    );
    let selected = crate::schedule::resume::select_coordinated_run(
        &client,
        &authority,
        &inventory,
        &manifest_id,
        Some(&expected_run_id),
    )
    .await
    .unwrap();
    let permit = selected
        .record
        .permits
        .iter()
        .find(|permit| permit.member_id == expected_member)
        .expect("the exact run permit must remain retained");
    let job_id = JobId::parse(&permit.job_id).unwrap();
    assert_eq!(permit.host, target.name);
    assert_eq!(permit.state, expected_permit_state);
    let meta = client.meta(&target, &job_id).await.unwrap();
    assert_eq!(meta.manifest_id.as_deref(), Some(manifest_id.as_str()));
    assert_eq!(meta.run_id.as_ref(), Some(&expected_run_id));

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let poll = client
            .poll_scoped(&target, &[], crate::launch::PollScope::All)
            .await
            .unwrap();
        assert_eq!(poll.jobs.len(), 1, "fixture target must contain one job");
        let observation = &poll.jobs[0];
        assert_eq!(observation.id, job_id);
        assert_eq!(observation.run_id.as_ref(), Some(&expected_run_id));
        assert!(observation.run_id_error.is_none());
        if observation.status.is_terminal()
            && !observation.group_alive
            && !observation.supervisor_alive
            && observation.liveness_error.is_none()
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "acknowledged target job did not become quiescent before cleanup"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let SubmitError::Client(crate::jobs::JobClientError::AcknowledgedRunProgress {
        run_id,
        member_id,
        job_id: acknowledged_job_id,
        host: acknowledged_host,
        source,
    }) = error
    else {
        panic!("post-ack failure lost its target-work evidence: {error}");
    };
    assert_eq!(run_id, expected_run_id);
    assert_eq!(member_id, expected_member);
    assert_eq!(acknowledged_job_id, job_id.as_str());
    assert_eq!(acknowledged_host, target.name);
    match (expected_source, *source) {
        (
            ExpectedAckProgressSource::RunSidecar,
            crate::jobs::JobClientError::RunSidecarUnavailable { .. },
        )
        | (
            ExpectedAckProgressSource::SubmissionRecord,
            crate::jobs::JobClientError::SubmissionRecordUnavailable { .. },
        ) => {}
        (_, other) => panic!("unexpected durable progress source: {other}"),
    }
    std::fs::remove_dir_all(&root).unwrap();
    assert!(
        !root.exists(),
        "owned post-ack fixture root remained after cleanup"
    );
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn matrix_acknowledged_progress_failure_keeps_exact_target_evidence() {
    // Boxed: the fixture's future sits just past Clippy's size bound.
    Box::pin(assert_post_ack_progress_failure(
        crate::manifest::ManifestKind::Matrix,
        AckProgressFault::RunSidecarCas,
        ExpectedAckProgressSource::RunSidecar,
        "matrix:0",
        0,
        crate::run::RunPermitState::Reserved,
    ))
    .await;
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn gang_acknowledged_rank_progress_failure_keeps_exact_target_evidence() {
    // Boxed: the fixture's future sits just past Clippy's size bound.
    Box::pin(assert_post_ack_progress_failure(
        crate::manifest::ManifestKind::Gang,
        AckProgressFault::RunSidecarCas,
        ExpectedAckProgressSource::RunSidecar,
        "gang-rank:0",
        0,
        crate::run::RunPermitState::Reserved,
    ))
    .await;
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn gang_acknowledged_tail_progress_failure_keeps_exact_target_evidence() {
    // Boxed: the fixture's future sits just past Clippy's size bound.
    Box::pin(assert_post_ack_progress_failure(
        crate::manifest::ManifestKind::Gang,
        AckProgressFault::SubmissionRecordCas,
        ExpectedAckProgressSource::SubmissionRecord,
        "gang-rank:0",
        1,
        crate::run::RunPermitState::Submitted,
    ))
    .await;
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[derive(Clone, Copy, PartialEq, Eq)]
enum UnrecordedRankState {
    Terminal,
    Live,
}

#[cfg(all(feature = "system", target_os = "linux"))]
async fn await_live_job(client: &JobClient<'_>, target: &Host, id: &JobId) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let poll = client
            .poll_scoped(
                target,
                std::slice::from_ref(id),
                crate::launch::PollScope::All,
            )
            .await
            .unwrap();
        if poll.jobs.iter().any(|observation| {
            observation.id == *id
                && observation.status == JobStatus::Running
                && observation.group_alive
                && observation.liveness_error.is_none()
        }) {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "job {id} did not become affirmatively live"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// A rank whose target launch succeeded but whose permit CAS failed keeps
/// only a Reserved permit. A same-token retry must reconcile that rank's
/// deterministic job like a recorded acknowledgement before launching any
/// missing peer: a terminal rank refuses, a live one may continue. With
/// `workers = 1` the unrecorded rank alone covers every assignment, so no
/// peer remains to launch and the preflight must still reconcile it.
#[cfg(all(feature = "system", target_os = "linux"))]
#[allow(
    clippy::too_many_lines,
    reason = "exercise the lost acknowledgement, retry preflight, exact permits and cleanup together"
)]
async fn assert_unrecorded_gang_rank_retry(state: UnrecordedRankState, workers: usize) {
    struct Quiet;
    impl DrainObserver for Quiet {}

    let suffix = format!(
        "{}-{}-{}",
        std::process::id(),
        crate::ring::now_unix_ms(),
        JobId::mint().as_str()
    );
    let manifest_id = format!("unrecorded-gang-{suffix}");
    let root = spacedeck_test_support::scratch_root().join(format!("spacedeck-{manifest_id}"));
    {
        use std::os::unix::fs::DirBuilderExt;
        let mut builder = std::fs::DirBuilder::new();
        builder.mode(0o700);
        builder.create(&root).unwrap();
    }
    let mut target = host(&manifest_id, &[], u32::try_from(workers).unwrap());
    target.local = true;
    target.peer_addr = Some("127.0.0.1".to_owned());
    target.state_root = Some(root.to_string_lossy().into_owned());
    let inventory = vec![target.clone()];
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .unwrap()
        .trim()
        .to_owned();
    let authority = crate::token::TokenAuthority::new(
        &target.name,
        machine_id,
        format!("unrecorded-gang-{suffix}"),
    )
    .unwrap();
    let transport = FailProgressAfterTargetAck {
        inner: crate::local::HostTransport::from_ssh(crate::ssh::SshTransport::new(
            crate::ssh::SshConfigFile::default(),
            "fixture-user".to_owned(),
        )),
        target_name: target.name.clone(),
        fault: AckProgressFault::RunSidecarCas,
        acknowledged: std::sync::atomic::AtomicBool::new(false),
        acknowledgements: std::sync::atomic::AtomicUsize::new(0),
        injected_failures: std::sync::atomic::AtomicUsize::new(0),
        injection_limit: 1,
    };
    let client = JobClient::new(&transport);
    let command = match state {
        UnrecordedRankState::Terminal => "[\"true\"]",
        UnrecordedRankState::Live => "[\"sleep\", \"30\"]",
    };
    let text = format!(
        "[manifest]\nname = {manifest_id:?}\nkind = \"gang\"\non = {:?}\nworkers = {workers}\nmin_workers = {workers}\non_worker_exit = \"ignore\"\n\n[job]\ncommand = {command}\nslots_per_job = 1\n",
        target.name
    );
    let prepared = crate::schedule::prepare::prepare_submission(
        &text,
        None,
        Some(workers),
        &crate::inventory::Limits::default(),
        &|_| Ok(inventory.clone()),
    )
    .unwrap();
    let options = SubmitOptions {
        token: Some(format!("token-{suffix}")),
        drain_to_completion: false,
        concurrency: 1,
        ..SubmitOptions::default()
    };
    let expected_run_id = crate::schedule::submit::submission_run_id(&prepared, &options).unwrap();
    let first = crate::schedule::submit::submit_prepared_with_run_authority(
        &client, &prepared, &options, &authority, &inventory, &Quiet,
    )
    .await
    .expect_err("the injected permit CAS failure must fail the first attempt");
    assert!(
        matches!(
            &first,
            SubmitError::Client(crate::jobs::JobClientError::AcknowledgedRunProgress {
                member_id,
                ..
            }) if member_id == "gang-rank:0"
        ),
        "rank zero's lost acknowledgement must keep its target evidence: {first}"
    );
    let before = crate::schedule::resume::select_coordinated_run(
        &client,
        &authority,
        &inventory,
        &manifest_id,
        Some(&expected_run_id),
    )
    .await
    .unwrap();
    let rank_zero = before
        .record
        .permits
        .iter()
        .find(|permit| permit.member_id == "gang-rank:0")
        .expect("rank zero permit must be retained");
    assert_eq!(rank_zero.state, crate::run::RunPermitState::Reserved);
    let rank_zero_job = JobId::parse(&rank_zero.job_id).unwrap();
    match state {
        UnrecordedRankState::Terminal => {
            await_quiescent_job(&client, &target, &rank_zero_job).await;
        }
        UnrecordedRankState::Live => await_live_job(&client, &target, &rank_zero_job).await,
    }

    let retry = crate::schedule::submit::submit_prepared_with_run_authority(
        &client, &prepared, &options, &authority, &inventory, &Quiet,
    )
    .await;
    let mut on_target = client
        .poll_scoped(&target, &[], crate::launch::PollScope::All)
        .await
        .unwrap()
        .jobs
        .into_iter()
        .map(|observation| observation.id)
        .collect::<Vec<_>>();
    on_target.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    on_target.dedup();
    let after = crate::schedule::resume::select_coordinated_run(
        &client,
        &authority,
        &inventory,
        &manifest_id,
        Some(&expected_run_id),
    )
    .await
    .unwrap();
    // Quiesce every owned job before asserting so a failed expectation
    // still removes the private fixture root.
    for id in &on_target {
        let _ = client.cancel(&target, id, 1).await;
        await_quiescent_job(&client, &target, id).await;
    }
    std::fs::remove_dir_all(&root).unwrap();
    assert!(!root.exists(), "owned fixture root remained after cleanup");

    match state {
        UnrecordedRankState::Terminal => {
            assert!(
                matches!(
                    &retry,
                    Err(SubmitError::RunProgressUnknown { run_id, .. })
                        if *run_id == expected_run_id
                ),
                "retry must refuse a terminal rank whose acknowledgement was never recorded, got {retry:?}"
            );
            assert_eq!(
                on_target,
                vec![rank_zero_job],
                "a refused retry must not launch another rank"
            );
            assert_eq!(after.record.held_permits(), workers);
            assert!(
                after
                    .record
                    .permits
                    .iter()
                    .all(|permit| permit.state == crate::run::RunPermitState::Reserved),
                "a refused retry must retain every reservation unchanged"
            );
        }
        UnrecordedRankState::Live => {
            let SubmittedSubmission::Gang(report) = retry
                .expect("a live unrecorded rank may continue the gang")
                .outcome
            else {
                panic!("live unrecorded retry must return the gang submission");
            };
            assert_eq!(report.launched.len(), workers);
            assert_eq!(report.launched[0].2, rank_zero_job);
            assert_eq!(on_target.len(), workers);
            assert!(
                after
                    .record
                    .permits
                    .iter()
                    .all(|permit| permit.state == crate::run::RunPermitState::Submitted),
                "a continued retry must record every rank Submitted"
            );
        }
    }
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn gang_retry_refuses_terminal_rank_with_unrecorded_acknowledgement() {
    Box::pin(assert_unrecorded_gang_rank_retry(
        UnrecordedRankState::Terminal,
        2,
    ))
    .await;
}

/// A one-rank gang's unrecorded acknowledgement covers every assignment.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn gang_retry_refuses_terminal_sole_rank_with_unrecorded_acknowledgement() {
    Box::pin(assert_unrecorded_gang_rank_retry(
        UnrecordedRankState::Terminal,
        1,
    ))
    .await;
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn gang_retry_continues_live_rank_with_unrecorded_acknowledgement() {
    Box::pin(assert_unrecorded_gang_rank_retry(
        UnrecordedRankState::Live,
        2,
    ))
    .await;
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn gang_retry_continues_live_sole_rank_with_unrecorded_acknowledgement() {
    Box::pin(assert_unrecorded_gang_rank_retry(
        UnrecordedRankState::Live,
        1,
    ))
    .await;
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "exercise retention, durable permit release, and pruning through strict submit"
)]
async fn strict_submit_prunes_only_after_recording_run_tombstone() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Events {
        placed: AtomicUsize,
        finished: AtomicUsize,
    }
    impl DrainObserver for Events {
        fn placed(&self, _outcome: &JobOutcome) {
            self.placed.fetch_add(1, Ordering::Relaxed);
        }
        fn finished(&self, _outcome: &JobOutcome) {
            self.finished.fetch_add(1, Ordering::Relaxed);
        }
    }

    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-strict-retention-{}-{}",
        std::process::id(),
        crate::ring::now_unix_ms()
    ));
    std::fs::create_dir(&root).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let mut target = host("authority", &[], 1);
    target.local = true;
    target.state_root = Some(root.to_string_lossy().into_owned());
    let inventory = vec![target.clone()];
    let machine_id = std::fs::read_to_string("/etc/machine-id")
        .unwrap()
        .trim()
        .to_owned();
    let authority =
        crate::token::TokenAuthority::new("authority", machine_id, "strict-retention").unwrap();
    let transport = crate::local::HostTransport::from_ssh(crate::ssh::SshTransport::new(
        crate::ssh::SshConfigFile::default(),
        "fixture-user".to_owned(),
    ));
    let client = JobClient::new(&transport);
    let state_root =
        std::path::PathBuf::from(client.context(&target).await.unwrap().state_root.path());

    let legacy_id = client
        .submit(
            &target,
            &SubmitRequest {
                command: crate::manifest::RenderedCommand::Argv(vec!["true".to_owned()]),
                ..SubmitRequest::default()
            },
        )
        .await
        .unwrap();
    let legacy_observation = await_quiescent_job(&client, &target, &legacy_id).await;
    assert!(legacy_observation.run_id.is_none());
    backdate_ended(&state_root, &legacy_id);
    let legacy_dir = state_root.join("jobs").join(legacy_id.as_str());

    let prepared = crate::schedule::prepare::prepare_submit(
        r#"
[manifest]
name = "strict-retention"
on = "authority"

[job]
command = ["true"]

[matrix]
seed = ["only"]
"#,
        None,
        Some(1),
        &crate::inventory::Limits::default(),
        &|_| Ok(inventory.clone()),
    )
    .unwrap();
    let options = SubmitOptions {
        token: Some("strict-retention-token".to_owned()),
        drain_to_completion: false,
        retention_days: 1,
        concurrency: 1,
        ..SubmitOptions::default()
    };
    let events = Events {
        placed: AtomicUsize::new(0),
        finished: AtomicUsize::new(0),
    };
    let hook_calls = AtomicUsize::new(0);
    let initial = crate::schedule::submit::submit_prepared_with_run_authority_and_hook(
        &client,
        &PreparedSubmission::Matrix(prepared.clone()),
        &options,
        &authority,
        &inventory,
        &events,
        || async {
            hook_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        },
    )
    .await
    .unwrap();
    let run_id = initial.run_id;
    let SubmittedSubmission::Matrix(initial_report) = initial.outcome else {
        panic!("initial strict submit did not return a matrix report");
    };
    assert!(initial_report.prune_failed.is_empty());
    assert!(
        !legacy_dir.exists(),
        "strict submit did not prune old legacy work"
    );
    let selected = crate::schedule::resume::select_coordinated_run(
        &client,
        &authority,
        &inventory,
        "strict-retention",
        Some(&run_id),
    )
    .await
    .unwrap();
    let job_id =
        crate::token::stable_job_id(run_id.as_str(), "matrix:0", selected.record.created_at_ms);
    let coordinated_observation = await_quiescent_job(&client, &target, &job_id).await;
    assert_eq!(coordinated_observation.run_id.as_ref(), Some(&run_id));
    let held = crate::schedule::resume::select_coordinated_run(
        &client,
        &authority,
        &inventory,
        "strict-retention",
        Some(&run_id),
    )
    .await
    .unwrap();
    assert_eq!(
        held.record
            .permits
            .iter()
            .find(|permit| permit.member_id == "matrix:0")
            .map(|permit| permit.state),
        Some(crate::run::RunPermitState::Submitted)
    );
    backdate_ended(&state_root, &job_id);
    let coordinated_dir = state_root.join("jobs").join(job_id.as_str());
    assert!(
        coordinated_dir.is_dir(),
        "the held permit must still have attributable target evidence before retry"
    );

    let retry = crate::schedule::submit::submit_prepared_with_run_authority_and_hook(
        &client,
        &PreparedSubmission::Matrix(prepared.clone()),
        &options,
        &authority,
        &inventory,
        &events,
        || async {
            hook_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        },
    )
    .await
    .unwrap();
    assert_eq!(retry.run_id, run_id);
    let SubmittedSubmission::AlreadyDone { .. } = retry.outcome else {
        panic!("same-token retry did not return the durable completed state");
    };
    let tombstone = crate::schedule::resume::select_coordinated_run(
        &client,
        &authority,
        &inventory,
        "strict-retention",
        Some(&run_id),
    )
    .await
    .unwrap();
    assert_eq!(
        tombstone
            .record
            .permits
            .iter()
            .find(|permit| permit.member_id == "matrix:0")
            .map(|permit| permit.state),
        Some(crate::run::RunPermitState::Released)
    );
    assert!(!coordinated_dir.exists());
    assert_eq!(events.placed.load(Ordering::Relaxed), 1);
    assert_eq!(events.finished.load(Ordering::Relaxed), 0);
    assert_eq!(hook_calls.load(Ordering::Relaxed), 1);
    std::fs::remove_dir_all(&root).unwrap();
    assert!(
        !root.exists(),
        "owned strict-retention root remained after cleanup"
    );
}

/// Each stage is its own variant, because the CLI names the file for two
/// of them and would send the reader to the wrong place for the third.
#[test]
fn a_preparation_failure_says_which_stage_failed() {
    let error = crate::schedule::prepare::prepare_submit(
        "not a manifest",
        None,
        None,
        &crate::inventory::Limits::default(),
        &|_| Ok(two_hosts()),
    )
    .unwrap_err();
    assert!(matches!(error, PrepareError::Parse(_)), "{error}");

    let error = crate::schedule::prepare::prepare_submit(
        MANIFEST,
        None,
        None,
        &crate::inventory::Limits::default(),
        &|_| Err("the host set matched no hosts".to_owned()),
    )
    .unwrap_err();
    assert!(matches!(error, PrepareError::Hosts(_)), "{error}");

    let limits = crate::inventory::Limits {
        max_jobs_per_manifest: 2,
        ..crate::inventory::Limits::default()
    };
    let error = crate::schedule::prepare::prepare_submit(MANIFEST, None, None, &limits, &|_| {
        Ok(two_hosts())
    })
    .unwrap_err();
    assert!(matches!(error, PrepareError::Expand(_)), "{error}");
}

/// Every job on each of `hosts`, sorted, so a test can say what started there.
#[cfg(all(feature = "system", target_os = "linux"))]
async fn jobs_on(client: &JobClient<'_>, hosts: &[Host]) -> Vec<(String, JobId)> {
    let mut jobs = Vec::new();
    for target in hosts {
        let poll = client
            .poll_scoped(target, &[], crate::launch::PollScope::All)
            .await
            .unwrap();
        jobs.extend(
            poll.jobs
                .into_iter()
                .map(|observation| (target.name.clone(), observation.id)),
        );
    }
    jobs.sort_by(|left, right| (&left.0, left.1.as_str()).cmp(&(&right.0, right.1.as_str())));
    jobs.dedup();
    jobs
}

/// A private mode-0700 scratch state root for one local test host.
#[cfg(all(feature = "system", target_os = "linux"))]
fn private_root(label: &str) -> std::path::PathBuf {
    use std::os::unix::fs::DirBuilderExt;

    let root =
        spacedeck_test_support::scratch_root().join(format!("spacedeck-{label}-{}", JobId::mint()));
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&root)
        .unwrap();
    root
}

/// The launcher runs its caller's fence once, before any rank submits: a
/// fence that refuses launches no rank and returns its refusal unchanged,
/// and without one the same gang launches as it always has. That the fence
/// follows the hostfile publication is the windowed gang test's to show.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn a_refusing_gang_launch_fence_submits_no_rank() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Ranks(Vec<u32>);
    impl crate::jobs::GangAcknowledgementSink for Ranks {
        fn acknowledged(
            &mut self,
            acknowledgement: crate::jobs::GangRankAcknowledgement,
        ) -> crate::transport::BoxFuture<'_, Result<(), JobClientError>> {
            self.0.push(acknowledgement.rank);
            Box::pin(async { Ok(()) })
        }
    }

    let root = private_root("gang-fence");
    let mut target = host("fence", &[], 0);
    target.peer_addr = Some("127.0.0.1".to_owned());
    target.state_root = Some(root.to_string_lossy().into_owned());
    let manifest = Manifest::from_toml(
        "[manifest]\nname = 'fenced'\nkind = 'gang'\non = 'fence'\nworkers = 2\n\
         placement = 'pack'\non_worker_exit = 'ignore'\n[job]\ncommand = ['true']\n\
         slots_per_job = 0",
    )
    .unwrap();
    let plan = crate::gang::GangPlan::from_manifest(&manifest).unwrap();
    let admission = plan.admit(&[(target.clone(), 0)], &|_, _| true).unwrap();
    let transport = crate::transport::LocalTransport::new();
    let client = JobClient::new(&transport);
    let fenced = AtomicUsize::new(0);
    let refusal = JobClientError::GangHostClosed {
        rank: 1,
        host: target.name.clone(),
        reason: "host window closed".to_owned(),
    };
    let refuse = || {
        fenced.fetch_add(1, Ordering::SeqCst);
        Err(refusal.clone())
    };
    let options = crate::jobs::GangLaunchOptions::default();
    let environment = crate::env::CapturedEnvironment::default();
    let request = crate::jobs::GangLaunchRequest {
        hosts: std::slice::from_ref(&target),
        plan: &plan,
        admission: &admission,
        gang_id: "fenced",
        submission_id: "submission-fenced",
        created_at_ms: 1_700_000_000_000,
        options: &options,
        effective_environment: &environment,
        before_first_submit: Some(&refuse),
    };
    let mut acknowledged = Ranks(Vec::new());
    let refused = client
        .launch_gang_request(&request, &mut acknowledged)
        .await;
    let after_refusal = jobs_on(&client, std::slice::from_ref(&target)).await;
    let unfenced = crate::jobs::GangLaunchRequest {
        before_first_submit: None,
        ..request
    };
    let launched = client
        .launch_gang_request(&unfenced, &mut acknowledged)
        .await;
    let after_launch = jobs_on(&client, std::slice::from_ref(&target)).await;
    for (_, id) in &after_launch {
        await_quiescent_job(&client, &target, id).await;
    }
    std::fs::remove_dir_all(&root).unwrap();

    assert_eq!(refused.unwrap_err(), refusal);
    assert_eq!(fenced.load(Ordering::SeqCst), 1, "the fence runs once");
    assert_eq!(after_refusal, [], "a refusing fence must start no rank");
    let launched = launched.expect("an unfenced launch starts the gang");
    assert_eq!(
        launched.iter().map(|(rank, ..)| *rank).collect::<Vec<_>>(),
        [0, 1]
    );
    assert_eq!(acknowledged.0, [0, 1]);
    let mut started: Vec<(String, JobId)> = launched
        .into_iter()
        .map(|(_, host, id, _)| (host, id))
        .collect();
    started.sort_by(|left, right| (&left.0, left.1.as_str()).cmp(&(&right.0, right.1.as_str())));
    assert_eq!(after_launch, started);
}

/// A local transport for a windowed gang. It can move the test's clock past
/// a window's closing while rank 0's hostfile is being published, the last
/// awaited target work before the first rank submit, and fail the first run
/// permit CAS before it reaches the authority, so a gang's admission is
/// stored with no reservation taken.
#[cfg(all(feature = "system", target_os = "linux"))]
struct WindowedGangTransport {
    inner: crate::local::HostTransport,
    close_during_hostfile: Option<fn()>,
    fail_first_run_cas: std::sync::atomic::AtomicBool,
    acknowledgements: std::sync::atomic::AtomicUsize,
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl WindowedGangTransport {
    fn new(close_during_hostfile: Option<fn()>, fail_first_run_cas: bool) -> Self {
        Self {
            inner: crate::local::HostTransport::from_ssh(crate::ssh::SshTransport::new(
                crate::ssh::SshConfigFile::default(),
                "fixture-user".to_owned(),
            )),
            close_during_hostfile,
            fail_first_run_cas: std::sync::atomic::AtomicBool::new(fail_first_run_cas),
            acknowledgements: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Whether `stdin` is an mpirun hostfile: one `<addr> slots=<n>` per line.
    fn is_hostfile(stdin: Option<&[u8]>) -> bool {
        stdin
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
            .is_some_and(|text| {
                !text.trim().is_empty()
                    && text.lines().all(|line| {
                        let mut fields = line.split_whitespace();
                        fields.next().is_some()
                            && fields
                                .next()
                                .is_some_and(|field| field.starts_with("slots="))
                            && fields.next().is_none()
                    })
            })
    }
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl crate::transport::Transport for WindowedGangTransport {
    fn approval_identity(
        &self,
        host: &Host,
    ) -> Result<serde_json::Value, crate::transport::TransportError> {
        self.inner.approval_identity(host)
    }

    fn wire_command_for<'a>(
        &'a self,
        host: &'a Host,
        wire: &'a crate::render::WireCommand,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::render::WireCommand, crate::transport::TransportError>,
    > {
        self.inner.wire_command_for(host, wire)
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
    > {
        use std::sync::atomic::Ordering;

        Box::pin(async move {
            if FailProgressAfterTargetAck::is_run_cas(command)
                && self.fail_first_run_cas.swap(false, Ordering::SeqCst)
            {
                return Err(crate::transport::TransportError::ExecFailed {
                    host: host.name.clone(),
                    message: "injected run permit CAS failure before the authority".to_owned(),
                });
            }
            let outcome = self.inner.exec(host, command, stdin).await?;
            if Self::is_hostfile(stdin)
                && let Some(close) = self.close_during_hostfile
            {
                close();
            }
            if outcome
                .stdout
                .lines()
                .any(|line| line.starts_with("job_id="))
            {
                self.acknowledgements.fetch_add(1, Ordering::SeqCst);
            }
            Ok(outcome)
        })
    }
}

/// Two private local hosts and a coordinated gang that pins rank 0 to the
/// first, the run authority's home, and rank 1 to the second, which keeps
/// Paris's night window (22:00–06:00), judged on `clock`.
#[cfg(all(feature = "system", target_os = "linux"))]
struct WindowedGang {
    inventory: Vec<Host>,
    roots: Vec<std::path::PathBuf>,
    authority: crate::token::TokenAuthority,
    manifest_id: String,
    prepared: PreparedSubmission,
    options: SubmitOptions,
    run_id: crate::run::RunId,
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl WindowedGang {
    fn new(label: &str, clock: fn() -> jiff::Timestamp) -> Self {
        let suffix = format!(
            "{}-{}-{}",
            std::process::id(),
            crate::ring::now_unix_ms(),
            JobId::mint().as_str()
        );
        let manifest_id = format!("{label}-{suffix}");
        let mut inventory = Vec::new();
        let mut roots = Vec::new();
        for role in ["coordinator", "windowed"] {
            let root = private_root(&format!("{label}-{role}"));
            let mut target = host(&format!("{role}-{suffix}"), &[], 1);
            target.local = true;
            target.peer_addr = Some("127.0.0.1".to_owned());
            target.state_root = Some(root.to_string_lossy().into_owned());
            inventory.push(target);
            roots.push(root);
        }
        inventory[1].window = Some(super::night_window());
        let machine_id = std::fs::read_to_string("/etc/machine-id")
            .unwrap()
            .trim()
            .to_owned();
        let authority =
            crate::token::TokenAuthority::new(&inventory[0].name, machine_id, manifest_id.clone())
                .unwrap();
        let text = format!(
            "[manifest]\nname = {manifest_id:?}\nkind = \"gang\"\non = \"{0},{1}\"\nworkers = 2\n\
             on_worker_exit = \"ignore\"\n\n[job]\ncommand = [\"true\"]\nslots_per_job = 1\n\n\
             [rank.0]\non = {0:?}\n\n[rank.1]\non = {1:?}\n",
            inventory[0].name, inventory[1].name
        );
        let prepared = crate::schedule::prepare::prepare_submission(
            &text,
            None,
            Some(2),
            &crate::inventory::Limits::default(),
            &|expression| {
                Ok(inventory
                    .iter()
                    .filter(|target| expression.split(',').any(|name| name == target.name))
                    .cloned()
                    .collect())
            },
        )
        .unwrap();
        let options = SubmitOptions {
            token: Some(format!("token-{suffix}")),
            drain_to_completion: false,
            concurrency: 1,
            wall_clock: Some(clock),
            ..SubmitOptions::default()
        };
        let run_id = crate::schedule::submit::submission_run_id(&prepared, &options).unwrap();
        Self {
            inventory,
            roots,
            authority,
            manifest_id,
            prepared,
            options,
            run_id,
        }
    }

    async fn submit(
        &self,
        client: &JobClient<'_>,
    ) -> Result<crate::schedule::model::SubmittedCoordinated, SubmitError> {
        struct Quiet;
        impl DrainObserver for Quiet {}

        crate::schedule::submit::submit_prepared_with_run_authority(
            client,
            &self.prepared,
            &self.options,
            &self.authority,
            &self.inventory,
            &Quiet,
        )
        .await
    }

    /// The run's permits as `(member, job, host, state)`.
    async fn permits(
        &self,
        client: &JobClient<'_>,
    ) -> Vec<(String, String, String, crate::run::RunPermitState)> {
        crate::schedule::resume::select_coordinated_run(
            client,
            &self.authority,
            &self.inventory,
            &self.manifest_id,
            Some(&self.run_id),
        )
        .await
        .unwrap()
        .record
        .permits
        .into_iter()
        .map(|permit| (permit.member_id, permit.job_id, permit.host, permit.state))
        .collect()
    }

    /// Quiesces `jobs`, removes every private root and confirms it is gone.
    async fn remove(self, client: &JobClient<'_>, jobs: &[(String, JobId)]) {
        for (name, id) in jobs {
            let target = self
                .inventory
                .iter()
                .find(|target| target.name == *name)
                .unwrap();
            let _ = client.cancel(target, id, 1).await;
            await_quiescent_job(client, target, id).await;
        }
        for root in &self.roots {
            std::fs::remove_dir_all(root).unwrap();
            assert!(!root.exists(), "owned fixture root remained after cleanup");
        }
    }
}

/// A gang whose rank-1 host closes its window while the launch publishes
/// rank 0's hostfile, after admission and reservation, starts no rank: the
/// gang is judged again on a fresh clock immediately before its first rank
/// submit and refused whole with `no_eligible_host`, keeping both
/// reservations. Once the window reopens, a retry with the same token
/// re-enters them and launches the gang under the same job IDs.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn a_gang_host_closing_before_the_first_rank_submit_starts_no_rank() {
    use crate::run::RunPermitState::{Reserved, Submitted};
    use std::sync::atomic::{AtomicU8, Ordering};

    static PHASE: AtomicU8 = AtomicU8::new(0);
    fn clock() -> jiff::Timestamp {
        // Paris: 00:00 at admission and reservation, 06:30 once the
        // hostfile is published, 22:30 for the retry.
        match PHASE.load(Ordering::SeqCst) {
            0 => "2026-10-29T23:00Z",
            1 => "2026-10-30T05:30Z",
            _ => "2026-10-30T21:30Z",
        }
        .parse()
        .unwrap()
    }
    fn close() {
        let _ = PHASE.compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst);
    }

    let gang = WindowedGang::new("gang-closes-at-launch", clock);
    let transport = WindowedGangTransport::new(Some(close), false);
    let client = JobClient::new(&transport);
    let refused = gang.submit(&client).await;
    let acknowledged_when_refused = transport.acknowledgements.load(Ordering::SeqCst);
    let jobs_when_refused = jobs_on(&client, &gang.inventory).await;
    let kept = gang.permits(&client).await;
    PHASE.store(2, Ordering::SeqCst);
    let retried = gang.submit(&client).await;
    let jobs_after_retry = jobs_on(&client, &gang.inventory).await;
    let settled = gang.permits(&client).await;
    let (coordinator, windowed) = (
        gang.inventory[0].name.clone(),
        gang.inventory[1].name.clone(),
    );
    gang.remove(&client, &jobs_after_retry).await;

    let error = refused.expect_err("a gang whose host closed before its first rank must refuse");
    assert!(
        matches!(
            &error,
            SubmitError::Client(JobClientError::GangHostClosed { rank: 1, host, reason })
                if *host == windowed && reason.starts_with("host window closed")
        ),
        "{error}"
    );
    assert_eq!(
        crate::contract::ErrorCode::from(&error),
        crate::contract::ErrorCode::NoEligibleHost
    );
    // The served faces name the refusing host in the error's data.
    let SubmitError::Client(refusal) = &error else {
        panic!("matched above: {error}");
    };
    assert_eq!(refusal.host(), Some(windowed.as_str()));
    assert_eq!(acknowledged_when_refused, 0, "no rank may be acknowledged");
    assert_eq!(jobs_when_refused, [], "no rank may start on either host");
    let reserved: Vec<_> = kept
        .iter()
        .map(|(member, _, host, state)| (member.as_str(), host.as_str(), *state))
        .collect();
    assert_eq!(
        reserved,
        [
            ("gang-rank:0", coordinator.as_str(), Reserved),
            ("gang-rank:1", windowed.as_str(), Reserved),
        ],
        "the refusal keeps both reservations"
    );

    let SubmittedSubmission::Gang(report) = retried
        .expect("the same token launches the gang once the window reopens")
        .outcome
    else {
        panic!("a gang retry must return the gang submission");
    };
    let launched: Vec<_> = report
        .launched
        .iter()
        .map(|(rank, host, id)| (*rank, host.clone(), id.to_string()))
        .collect();
    let expected: Vec<_> = kept
        .iter()
        .enumerate()
        .map(|(rank, (_, job, host, _))| (u32::try_from(rank).unwrap(), host.clone(), job.clone()))
        .collect();
    assert_eq!(
        launched, expected,
        "the retry launches the reserved job IDs"
    );
    assert_eq!(
        jobs_after_retry
            .iter()
            .map(|(host, id)| (host.clone(), id.to_string()))
            .collect::<Vec<_>>(),
        expected
            .iter()
            .map(|(_, host, job)| (host.clone(), job.clone()))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        settled.iter().map(|(.., state)| *state).collect::<Vec<_>>(),
        [Submitted, Submitted],
        "the launch settles both reservations"
    );
}

/// A same-token retry of a gang whose admission was stored, with no permit
/// taken, by an attempt that failed at its reservation, and whose rank-1
/// host is outside its window by the retry, is refused before reserving:
/// the run gains no permit and no rank starts.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn a_stored_gang_admission_reserves_no_closed_host() {
    use std::sync::atomic::{AtomicBool, Ordering};

    static CLOSED: AtomicBool = AtomicBool::new(false);
    fn clock() -> jiff::Timestamp {
        // Paris: 00:00 for the first attempt, 06:30 for the retry.
        if CLOSED.load(Ordering::SeqCst) {
            "2026-10-30T05:30Z"
        } else {
            "2026-10-29T23:00Z"
        }
        .parse()
        .unwrap()
    }

    let gang = WindowedGang::new("gang-stored-admission", clock);
    let transport = WindowedGangTransport::new(None, true);
    let client = JobClient::new(&transport);
    let first = gang.submit(&client).await;
    let permits_after_failure = gang.permits(&client).await;
    CLOSED.store(true, Ordering::SeqCst);
    let retried = gang.submit(&client).await;
    let jobs = jobs_on(&client, &gang.inventory).await;
    let permits_after_retry = gang.permits(&client).await;
    let windowed = gang.inventory[1].name.clone();
    gang.remove(&client, &jobs).await;

    assert!(first.is_err(), "the injected permit CAS failure must fail");
    assert_eq!(
        permits_after_failure,
        [],
        "the failed attempt took no permit"
    );
    let error = retried.expect_err("a stored admission on a closed host must refuse");
    assert!(
        matches!(
            &error,
            SubmitError::Client(JobClientError::GangHostClosed { rank: 1, host, .. })
                if *host == windowed
        ),
        "{error}"
    );
    assert_eq!(jobs, [], "no rank may start on either host");
    assert_eq!(
        permits_after_retry,
        [],
        "a closed host must not be reserved"
    );
}
