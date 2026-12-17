//! Preparation, submission, retry and prune tests.

use std::collections::BTreeMap;

use super::host;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::contract::ErrorCode;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::env::CapturedEnvironment;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::gang::GangPlan;
use crate::inventory::{Host, IdentityMismatch, Limits, LocalIdentity};
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::job::{JobId, JobStatus};
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::jobs;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::jobs::GangAcknowledgementSink;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::jobs::GangLaunchOptions;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::jobs::GangRankAcknowledgement;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::jobs::SubmitRequest;
use crate::jobs::{JobClient, JobClientError};
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::launch::PollScope;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::local::HostTransport;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::manifest::RenderedCommand;
use crate::manifest::{AxisValue, Manifest, ManifestKind, PlannedJob};
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::render::WireCommand;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::ring;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::run::RunRecord;
use crate::run::{RunId, RunPermit, RunPermitState, RunReserveResult};
use crate::schedule::error::{PrepareError, SubmitError};
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::schedule::model::SubmittedCoordinated;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::schedule::model::{JobOutcome, SubmitOptions, SubmittedSubmission};
use crate::schedule::model::{Prepared, PreparedSubmission};
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::schedule::observer::{DrainObserver, SilentObserver};
use crate::schedule::placement::IdentityRefusal;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::schedule::resume;
use crate::schedule::{prepare, record, retry, run_admission, submit};
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::ssh::SshConfigFile;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::ssh::SshTransport;
use crate::token;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::token::AuthorityClaim;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::token::SubmissionRecord;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::token::TokenAuthority;
use crate::token::{SubmissionCandidateHost, SubmissionMember, SubmissionOptions};
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::transport::BoxFuture;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::transport::ExecOutcome;
#[cfg(feature = "system")]
use crate::transport::LocalTransport;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::transport::Transport;
use crate::transport::TransportError;
#[cfg(all(feature = "system", target_os = "linux"))]
use base64::engine::general_purpose;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::fs;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::fs::DirBuilder;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::fs::FileTimes;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::fs::OpenOptions;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::fs::Permissions;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::future::Future;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::ops::Deref;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::path::Path;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::path::PathBuf;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::process;
use std::slice;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::str;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::sync::Mutex;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::sync::atomic;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::sync::atomic::AtomicBool;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::sync::atomic::AtomicUsize;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::time::Duration;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::time::Instant;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::time::SystemTime;
#[cfg(all(feature = "system", target_os = "linux"))]
use tokio::time;

#[test]
fn coordinated_retry_accepts_only_a_resolved_member_host() {
    let proposed = SubmissionMember::new("matrix:0", 0);
    let pinned = SubmissionMember::on_host("matrix:0", 0, "alpha");
    assert!(retry::coordinated_members_match(
        slice::from_ref(&pinned),
        slice::from_ref(&proposed)
    ));

    let another_host = SubmissionMember::on_host("matrix:0", 0, "beta");
    assert!(!retry::coordinated_members_match(
        slice::from_ref(&another_host),
        slice::from_ref(&pinned)
    ));
    let changed_ordinal = SubmissionMember::new("matrix:0", 1);
    assert!(!retry::coordinated_members_match(
        slice::from_ref(&pinned),
        slice::from_ref(&changed_ordinal)
    ));
}

#[test]
fn run_admission_never_replays_a_stale_host_after_another_writer_wins() {
    let permit = RunPermit {
        member_id: "member-1".to_owned(),
        job_id: "0123456789abcdef0123456789abcdef".to_owned(),
        host: "alpha".to_owned(),
        state: RunPermitState::Reserved,
    };
    let winning = RunReserveResult::ExistingIdentical {
        permit: permit.clone(),
    };

    assert!(run_admission::run_reservation_matches_candidate(
        &winning, "alpha"
    ));
    assert!(!run_admission::run_reservation_matches_candidate(
        &winning, "beta"
    ));
    assert!(!run_admission::run_reservation_matches_candidate(
        &RunReserveResult::ExistingIdentical {
            permit: RunPermit {
                state: RunPermitState::Released,
                ..permit
            },
        },
        "alpha"
    ));
}

fn submission_options() -> SubmissionOptions {
    SubmissionOptions {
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
    let definite = retry::manifest_store_error(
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

    let timed_out = retry::manifest_store_error(
        &target,
        "sweep",
        JobClientError::Transport(TransportError::TimedOut {
            host: target.name.clone(),
            timeout_ms: 30_000,
        }),
    );
    assert!(matches!(
        timed_out,
        SubmitError::ManifestStoreIndeterminate { .. }
    ));
    assert!(timed_out.to_string().contains("remains in place"));

    let lost_status = retry::manifest_store_error(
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

    let missing_ack = retry::manifest_store_error(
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
    let prepared = prepare::prepare_submit(
        MANIFEST,
        Some("relay01"),
        None,
        &Limits::default(),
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
    let untouched = prepare::prepare_submit(MANIFEST, None, None, &Limits::default(), &|_| {
        Ok(two_hosts())
    })
    .unwrap();
    assert_eq!(untouched.text, MANIFEST);
}

/// A manifest may lower the configured cap and never raise it: a
/// blast-radius limit a submitted file can widen is not a limit.
#[test]
fn a_manifest_cannot_raise_the_configured_parallelism_cap() {
    let limits = Limits {
        max_running_per_manifest: 2,
        ..Limits::default()
    };
    let text = MANIFEST.replace("[job]", "max_parallel = 64\n\n[job]");
    let prepared =
        prepare::prepare_submit(&text, None, None, &limits, &|_| Ok(two_hosts())).unwrap();
    assert_eq!(prepared.max_parallel, 2);

    // And the caller's own request is capped the same way.
    let prepared =
        prepare::prepare_submit(MANIFEST, None, Some(99), &limits, &|_| Ok(two_hosts())).unwrap();
    assert_eq!(prepared.max_parallel, 2);

    // Lowering works, which is the half that has to keep working.
    let text = MANIFEST.replace("[job]", "max_parallel = 1\n\n[job]");
    let prepared =
        prepare::prepare_submit(&text, None, None, &limits, &|_| Ok(two_hosts())).unwrap();
    assert_eq!(prepared.max_parallel, 1);
}

#[test]
fn a_narrowed_submit_stores_the_manifest_that_ran_and_not_the_one_it_came_from() {
    let limits = Limits::default();
    let axes = vec![("seed".to_owned(), vec![AxisValue::Str("2".to_owned())])];
    let prepared =
        prepare::prepare_submit_with(MANIFEST, None, &axes, None, &limits, &|_| Ok(two_hosts()))
            .unwrap();
    assert_eq!(prepared.planned.len(), 1);

    // The stored copy is what `resume` reads from a target. If it
    // were the original, resuming a one-seed run would place the other two
    // seeds — work nobody asked for, from a manifest nobody submitted.
    let stored = Manifest::from_toml(&prepared.text).unwrap();
    assert_eq!(stored.matrix["seed"].len(), 1);

    // An axis this manifest does not have is refused rather than added.
    let bogus = vec![("seeds".to_owned(), vec![AxisValue::Int(2)])];
    let error =
        prepare::prepare_submit_with(MANIFEST, None, &bogus, None, &limits, &|_| Ok(two_hosts()))
            .unwrap_err();
    assert!(format!("{error}").contains("no axis \"seeds\""), "{error}");
}

#[test]
fn retry_candidates_preserve_the_original_order_and_current_intersection() {
    let record = token::SubmissionRecord::try_new_with_candidates(
        "a".repeat(64),
        "sweep",
        ManifestKind::Matrix,
        "b".repeat(64),
        1_725_000_000_123,
        submission_options(),
        vec!["b".to_owned(), "a".to_owned()],
        vec![SubmissionMember::new("matrix:0", 0)],
    )
    .unwrap();
    let original = vec![host("b", &[], 1), host("a", &[], 1)];
    let current = vec![host("a", &[], 1), host("b", &[], 1)];
    let retry = retry::retry_submission_hosts(&record, original, &current, true).unwrap();
    assert_eq!(
        retry
            .iter()
            .map(|host| host.name.as_str())
            .collect::<Vec<_>>(),
        ["b", "a"],
        "reordering the current inventory must not change the immutable candidate order"
    );

    let disjoint = vec![host("c", &[], 1)];
    let error = retry::retry_submission_hosts(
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
    let ssh = SubmissionCandidateHost::try_new(
        "edge",
        "edge.example.test",
        "machine-edge",
        "/home/user/.local/state/spacedeck/machine-edge",
    )
    .unwrap();
    let local = ssh
        .clone()
        .with_local_identity(LocalIdentity {
            uid: 1000,
            hostname: "edge-kernel".to_owned(),
        })
        .unwrap();

    assert!(record::submission_candidate_identities_match(
        slice::from_ref(&ssh),
        slice::from_ref(&ssh)
    ));
    assert!(!record::submission_candidate_identities_match(
        slice::from_ref(&ssh),
        slice::from_ref(&local)
    ));
    assert!(!record::submission_candidate_identities_match(
        slice::from_ref(&local),
        slice::from_ref(&ssh)
    ));
    assert!(!record::submission_candidate_identities_match(
        &[],
        slice::from_ref(&local)
    ));

    let mut changed_endpoint = ssh.clone();
    changed_endpoint.addr = "replacement.example.test".to_owned();
    assert!(!record::submission_candidate_identities_match(
        slice::from_ref(&ssh),
        slice::from_ref(&changed_endpoint)
    ));
}

#[cfg(feature = "system")]
#[test]
fn local_snapshot_rejects_a_fixture_transport_without_approval_identity() {
    let mut host = host("local", &[], 1);
    host.local = true;
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    let error = record::submission_local_identity(&client, &host).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("no local transport approval identity"),
        "{error}"
    );
}

#[test]
fn an_unlaunched_pinned_matrix_member_is_reported_when_narrowed_away() {
    let mut record = token::SubmissionRecord::try_new_with_candidates(
        "a".repeat(64),
        "sweep",
        ManifestKind::Matrix,
        "b".repeat(64),
        1_725_000_000_123,
        submission_options(),
        vec!["a".to_owned(), "b".to_owned()],
        vec![SubmissionMember::new("matrix:0", 0)],
    )
    .unwrap();
    record.mark_hook_running().unwrap();
    record.mark_hook_completed().unwrap();
    record
        .mark_member_admitted("matrix:0", "a", &["a".to_owned(), "b".to_owned()])
        .unwrap();

    let manifest = Manifest::from_toml(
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
        limits: Limits::default(),
    };
    let (remaining, unplaced) =
        retry::narrow_matrix_retry(&record, &prepared, prepared.planned.clone()).unwrap();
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
        retry::narrow_matrix_retry(&launched, &prepared, prepared.planned.clone()).unwrap();
    assert!(remaining.is_empty());
    assert!(unplaced.is_empty());
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn an_inventory_alias_remap_is_refused_during_retry_probe() {
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-alias-remap-{}-{}",
        process::id(),
        ring::now_unix_ms()
    ));
    let _ = fs::remove_dir_all(&root);
    let mut original = host("alias", &[], 1);
    original.addr = "alias.example.test".to_owned();
    original.state_root = Some(root.to_string_lossy().into_owned());
    let transport = LocalTransport::new();
    let client = crate::jobs::JobClient::new(&transport);
    let identities = record::capture_submission_host_identities(&client, &[original.clone()])
        .await
        .unwrap();
    let record = token::SubmissionRecord::try_new_with_candidates_and_identities(
        "a".repeat(64),
        "sweep",
        ManifestKind::Matrix,
        "b".repeat(64),
        1_725_000_000_123,
        submission_options(),
        vec!["alias".to_owned()],
        identities,
        vec![SubmissionMember::new("matrix:0", 0)],
    )
    .unwrap();
    let mut replacement = original;
    replacement.addr = "replacement.example.test".to_owned();
    let error = record::submission_candidate_hosts(&client, &record, &[replacement])
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("different target identity"),
        "{error}"
    );
    let _ = fs::remove_dir_all(root);
}

#[cfg(all(feature = "system", target_os = "linux"))]
fn backdate_ended(state_root: &Path, id: &JobId) {
    let ended = state_root.join("jobs").join(id.as_str()).join("ended");
    let file = OpenOptions::new().write(true).open(ended).unwrap();
    let old = SystemTime::now()
        .checked_sub(Duration::from_secs(2 * 24 * 60 * 60))
        .unwrap();
    file.set_times(FileTimes::new().set_modified(old)).unwrap();
}

/// The real local host transport every fixture below runs on.
#[cfg(all(feature = "system", target_os = "linux"))]
fn fixture_host_transport() -> HostTransport {
    HostTransport::from_ssh(SshTransport::new(
        SshConfigFile::default(),
        "fixture-user".to_owned(),
    ))
}

#[cfg(all(feature = "system", target_os = "linux"))]
type ExecResult = Result<ExecOutcome, TransportError>;

/// What a test transport changes about the real local host transport: how
/// it answers `exec`. [`Intercepted`] forwards everything else unchanged.
#[cfg(all(feature = "system", target_os = "linux"))]
trait ExecHook: Send + Sync {
    fn exec<'a>(
        &'a self,
        inner: &'a HostTransport,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, ExecResult>;
}

/// The real local host transport with one [`ExecHook`] in front of `exec`.
/// It dereferences to its hook, so a test reads the hook's counters directly.
#[cfg(all(feature = "system", target_os = "linux"))]
struct Intercepted<T> {
    inner: HostTransport,
    hook: T,
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl<T> Intercepted<T> {
    fn new(hook: T) -> Self {
        Self {
            inner: fixture_host_transport(),
            hook,
        }
    }
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl<T> Deref for Intercepted<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.hook
    }
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl<T: ExecHook> Transport for Intercepted<T> {
    fn approval_identity(&self, host: &Host) -> Result<serde_json::Value, TransportError> {
        self.inner.approval_identity(host)
    }

    fn wire_command_for<'a>(
        &'a self,
        host: &'a Host,
        wire: &'a WireCommand,
    ) -> BoxFuture<'a, Result<WireCommand, TransportError>> {
        self.inner.wire_command_for(host, wire)
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, ExecResult> {
        self.hook.exec(&self.inner, host, command, stdin)
    }
}

/// Counts run-sidecar CAS commands.
///
/// When armed, the next CAS first finds its sidecar one revision ahead of
/// what the caller read, exactly as if another writer had won the flock.
#[cfg(all(feature = "system", target_os = "linux"))]
struct CountRunCas {
    cas: AtomicUsize,
    conflict_once: Mutex<Option<PathBuf>>,
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl ExecHook for CountRunCas {
    fn exec<'a>(
        &'a self,
        inner: &'a HostTransport,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, ExecResult> {
        if FailProgressAfterTargetAck::is_run_cas(command) {
            self.cas.fetch_add(1, atomic::Ordering::Relaxed);
            if let Some(path) = self.conflict_once.lock().unwrap().take() {
                let mut competing = RunRecord::decode(&fs::read(&path).unwrap()).unwrap();
                competing.revision += 1;
                fs::write(&path, competing.encode().unwrap()).unwrap();
            }
        }
        inner.exec(host, command, stdin)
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
fn walk_files(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).unwrap() {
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
        process::id(),
        JobId::mint().as_str()
    ));
    fs::create_dir(&root).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&root, Permissions::from_mode(0o700)).unwrap();
    }
    let mut target = host("authority", &[], 3);
    target.local = true;
    target.state_root = Some(root.to_string_lossy().into_owned());
    let inventory = vec![target.clone()];
    let machine_id = fs::read_to_string("/etc/machine-id")
        .unwrap()
        .trim()
        .to_owned();
    let authority = TokenAuthority::try_new("authority", machine_id, "prune-one-cas").unwrap();
    let transport = Intercepted::new(CountRunCas {
        cas: AtomicUsize::new(0),
        conflict_once: Mutex::new(None),
    });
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
    let prepared =
        prepare::prepare_submit(manifest_text, None, Some(3), &Limits::default(), &|_| {
            Ok(inventory.clone())
        })
        .unwrap();
    let options = SubmitOptions {
        token: Some("prune-one-cas-token".to_owned()),
        drain_to_completion: false,
        concurrency: 3,
        ..SubmitOptions::default()
    };
    let submitted = submit::submit_prepared_with_run_authority(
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
    let before = resume::select_coordinated_run(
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
            .all(|permit| permit.state == RunPermitState::Submitted),
        "every member must still hold its permit before the prune: {before:?}"
    );
    let state_root = PathBuf::from(client.context(&target).await.unwrap().state_root.path());
    let ids: Vec<JobId> = before
        .permits
        .iter()
        .map(|permit| JobId::parse(&permit.job_id).unwrap())
        .collect();
    for id in &ids {
        super::await_quiescent_job(&client, &target, id).await;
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
    fs::remove_dir_all(&root).unwrap();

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
        assert_eq!(permit.state, RunPermitState::Released);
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
    target_name: String,
    fault: AckProgressFault,
    acknowledged: AtomicBool,
    acknowledgements: AtomicUsize,
    injected_failures: AtomicUsize,
    /// Total injections allowed, so a later retry can observe the
    /// authority without another fault.
    injection_limit: usize,
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl FailProgressAfterTargetAck {
    /// One injected `fault` on `target_name`, after its first acknowledgement.
    fn new(target_name: String, fault: AckProgressFault) -> Intercepted<Self> {
        Intercepted::new(Self {
            target_name,
            fault,
            acknowledged: AtomicBool::new(false),
            acknowledgements: AtomicUsize::new(0),
            injected_failures: AtomicUsize::new(0),
            injection_limit: 1,
        })
    }

    fn decoded_script(command: &str) -> Option<String> {
        use base64::Engine as _;

        let encoded = command
            .split_whitespace()
            .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))?;
        let bytes = general_purpose::STANDARD.decode(encoded).ok()?;
        String::from_utf8(bytes).ok()
    }

    fn is_run_cas(command: &str) -> bool {
        Self::decoded_script(command).is_some_and(|script| {
            script.contains("SPACDECK_RUN_RECORD_V1") && script.contains("'cas'")
        })
    }

    fn should_fail(&self, command: &str, stdin: Option<&[u8]>) -> bool {
        if !self.acknowledged.load(atomic::Ordering::Acquire)
            || self.injected_failures.load(atomic::Ordering::Acquire) >= self.injection_limit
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
impl ExecHook for FailProgressAfterTargetAck {
    fn exec<'a>(
        &'a self,
        inner: &'a HostTransport,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, ExecResult> {
        Box::pin(async move {
            if host.name == self.target_name && self.should_fail(command, stdin) {
                self.acknowledged.store(false, atomic::Ordering::Release);
                self.injected_failures
                    .fetch_add(1, atomic::Ordering::Relaxed);
                return Err(TransportError::ExecFailed {
                    host: host.name.clone(),
                    message: "injected authority progress failure after target ack".to_owned(),
                });
            }
            let outcome = inner.exec(host, command, stdin).await?;
            if host.name == self.target_name
                && outcome
                    .stdout
                    .lines()
                    .any(|line| line.starts_with("job_id="))
            {
                self.acknowledgements
                    .fetch_add(1, atomic::Ordering::Relaxed);
                self.acknowledged.store(true, atomic::Ordering::Release);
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

/// One progress write that fails after a target acknowledged the launch,
/// and the evidence it must leave behind.
#[cfg(all(feature = "system", target_os = "linux"))]
#[derive(Clone, Copy)]
struct AckProgressCase {
    kind: ManifestKind,
    fault: AckProgressFault,
    expected_source: ExpectedAckProgressSource,
    expected_member: &'static str,
    expected_observer_placements: usize,
    expected_permit_state: RunPermitState,
}

#[cfg(all(feature = "system", target_os = "linux"))]
const MATRIX_SIDECAR_ACK: AckProgressCase = AckProgressCase {
    kind: ManifestKind::Matrix,
    fault: AckProgressFault::RunSidecarCas,
    expected_source: ExpectedAckProgressSource::RunSidecar,
    expected_member: "matrix:0",
    expected_observer_placements: 0,
    expected_permit_state: RunPermitState::Reserved,
};

#[cfg(all(feature = "system", target_os = "linux"))]
const GANG_RANK_SIDECAR_ACK: AckProgressCase = AckProgressCase {
    kind: ManifestKind::Gang,
    expected_member: "gang-rank:0",
    ..MATRIX_SIDECAR_ACK
};

#[cfg(all(feature = "system", target_os = "linux"))]
const GANG_TAIL_RECORD_ACK: AckProgressCase = AckProgressCase {
    kind: ManifestKind::Gang,
    fault: AckProgressFault::SubmissionRecordCas,
    expected_source: ExpectedAckProgressSource::SubmissionRecord,
    expected_member: "gang-rank:0",
    expected_observer_placements: 1,
    expected_permit_state: RunPermitState::Submitted,
};

/// Boxed by its callers: the fixture's future sits just past Clippy's size
/// bound.
#[cfg(all(feature = "system", target_os = "linux"))]
#[allow(
    clippy::too_many_lines,
    reason = "exercise target acknowledgement, authority failure, exact evidence, and safe cleanup together"
)]
async fn assert_post_ack_progress_failure(
    AckProgressCase {
        kind,
        fault,
        expected_source,
        expected_member,
        expected_observer_placements,
        expected_permit_state,
    }: AckProgressCase,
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
        process::id(),
        ring::now_unix_ms(),
        JobId::mint().as_str()
    );
    let manifest_id = match kind {
        ManifestKind::Matrix => format!("ack-matrix-{suffix}"),
        ManifestKind::Gang => format!("ack-gang-{suffix}"),
    };
    let root = spacedeck_test_support::scratch_root().join(format!("spacedeck-{manifest_id}"));
    {
        use std::os::unix::fs::DirBuilderExt;
        let mut builder = DirBuilder::new();
        builder.mode(0o700);
        builder.create(&root).unwrap();
    }
    let mut target = host(&manifest_id, &[], 1);
    target.local = true;
    target.peer_addr = Some("127.0.0.1".to_owned());
    target.state_root = Some(root.to_string_lossy().into_owned());
    let inventory = vec![target.clone()];
    let machine_id = fs::read_to_string("/etc/machine-id")
        .unwrap()
        .trim()
        .to_owned();
    let authority =
        TokenAuthority::try_new(&target.name, machine_id, format!("ack-progress-{suffix}"))
            .unwrap();
    let transport = FailProgressAfterTargetAck::new(target.name.clone(), fault);
    let client = JobClient::new(&transport);
    let command = match kind {
        ManifestKind::Matrix => format!(
            "[manifest]\nname = {manifest_id:?}\non = {:?}\n\n[job]\ncommand = [\"true\"]\n\n[matrix]\npoint = [\"only\"]\n",
            target.name
        ),
        ManifestKind::Gang => format!(
            "[manifest]\nname = {manifest_id:?}\nkind = \"gang\"\non = {:?}\nworkers = 1\nmin_workers = 1\n\n[job]\ncommand = [\"true\"]\nslots_per_job = 1\n",
            target.name
        ),
    };
    let prepared =
        prepare::prepare_submission(&command, None, Some(1), &Limits::default(), &|_| {
            Ok(inventory.clone())
        })
        .unwrap();
    let options = SubmitOptions {
        token: Some(format!("token-{suffix}")),
        drain_to_completion: false,
        concurrency: 1,
        ..SubmitOptions::default()
    };
    let expected_run_id = submit::submission_run_id(&prepared, &options).unwrap();
    let observer = Events(AtomicUsize::new(0));
    let error = submit::submit_prepared_with_run_authority(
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
    let selected = resume::select_coordinated_run(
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

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let poll = client
            .poll_scoped(&target, &[], PollScope::All)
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
            Instant::now() < deadline,
            "acknowledged target job did not become quiescent before cleanup"
        );
        time::sleep(Duration::from_millis(10)).await;
    }
    let SubmitError::Client(jobs::JobClientError::AcknowledgedRunProgress {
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
            jobs::JobClientError::RunSidecarUnavailable { .. },
        )
        | (
            ExpectedAckProgressSource::SubmissionRecord,
            jobs::JobClientError::SubmissionRecordUnavailable { .. },
        ) => {}
        (_, other) => panic!("unexpected durable progress source: {other}"),
    }
    fs::remove_dir_all(&root).unwrap();
    assert!(
        !root.exists(),
        "owned post-ack fixture root remained after cleanup"
    );
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn matrix_acknowledged_progress_failure_keeps_exact_target_evidence() {
    Box::pin(assert_post_ack_progress_failure(MATRIX_SIDECAR_ACK)).await;
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn gang_acknowledged_rank_progress_failure_keeps_exact_target_evidence() {
    Box::pin(assert_post_ack_progress_failure(GANG_RANK_SIDECAR_ACK)).await;
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn gang_acknowledged_tail_progress_failure_keeps_exact_target_evidence() {
    Box::pin(assert_post_ack_progress_failure(GANG_TAIL_RECORD_ACK)).await;
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[derive(Clone, Copy, PartialEq, Eq)]
enum UnrecordedRankState {
    Terminal,
    Live,
}

#[cfg(all(feature = "system", target_os = "linux"))]
async fn await_live_job(client: &JobClient<'_>, target: &Host, id: &JobId) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let poll = client
            .poll_scoped(target, slice::from_ref(id), PollScope::All)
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
            Instant::now() < deadline,
            "job {id} did not become affirmatively live"
        );
        time::sleep(Duration::from_millis(10)).await;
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
async fn assert_unrecorded_gang_rank_retry((state, workers): (UnrecordedRankState, usize)) {
    struct Quiet;
    impl DrainObserver for Quiet {}

    let suffix = format!(
        "{}-{}-{}",
        process::id(),
        ring::now_unix_ms(),
        JobId::mint().as_str()
    );
    let manifest_id = format!("unrecorded-gang-{suffix}");
    let root = spacedeck_test_support::scratch_root().join(format!("spacedeck-{manifest_id}"));
    {
        use std::os::unix::fs::DirBuilderExt;
        let mut builder = DirBuilder::new();
        builder.mode(0o700);
        builder.create(&root).unwrap();
    }
    let mut target = host(&manifest_id, &[], u32::try_from(workers).unwrap());
    target.local = true;
    target.peer_addr = Some("127.0.0.1".to_owned());
    target.state_root = Some(root.to_string_lossy().into_owned());
    let inventory = vec![target.clone()];
    let machine_id = fs::read_to_string("/etc/machine-id")
        .unwrap()
        .trim()
        .to_owned();
    let authority = TokenAuthority::try_new(
        &target.name,
        machine_id,
        format!("unrecorded-gang-{suffix}"),
    )
    .unwrap();
    let transport =
        FailProgressAfterTargetAck::new(target.name.clone(), AckProgressFault::RunSidecarCas);
    let client = JobClient::new(&transport);
    let command = match state {
        UnrecordedRankState::Terminal => "[\"true\"]",
        UnrecordedRankState::Live => "[\"sleep\", \"30\"]",
    };
    let text = format!(
        "[manifest]\nname = {manifest_id:?}\nkind = \"gang\"\non = {:?}\nworkers = {workers}\nmin_workers = {workers}\non_worker_exit = \"ignore\"\n\n[job]\ncommand = {command}\nslots_per_job = 1\n",
        target.name
    );
    let prepared =
        prepare::prepare_submission(&text, None, Some(workers), &Limits::default(), &|_| {
            Ok(inventory.clone())
        })
        .unwrap();
    let options = SubmitOptions {
        token: Some(format!("token-{suffix}")),
        drain_to_completion: false,
        concurrency: 1,
        ..SubmitOptions::default()
    };
    let expected_run_id = submit::submission_run_id(&prepared, &options).unwrap();
    let first = submit::submit_prepared_with_run_authority(
        &client, &prepared, &options, &authority, &inventory, &Quiet,
    )
    .await
    .expect_err("the injected permit CAS failure must fail the first attempt");
    assert!(
        matches!(
            &first,
            SubmitError::Client(jobs::JobClientError::AcknowledgedRunProgress {
                member_id,
                ..
            }) if member_id == "gang-rank:0"
        ),
        "rank zero's lost acknowledgement must keep its target evidence: {first}"
    );
    let before = resume::select_coordinated_run(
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
    assert_eq!(rank_zero.state, RunPermitState::Reserved);
    let rank_zero_job = JobId::parse(&rank_zero.job_id).unwrap();
    match state {
        UnrecordedRankState::Terminal => {
            super::await_quiescent_job(&client, &target, &rank_zero_job).await;
        }
        UnrecordedRankState::Live => await_live_job(&client, &target, &rank_zero_job).await,
    }

    let retry = submit::submit_prepared_with_run_authority(
        &client, &prepared, &options, &authority, &inventory, &Quiet,
    )
    .await;
    let mut on_target: Vec<_> = client
        .poll_scoped(&target, &[], PollScope::All)
        .await
        .unwrap()
        .jobs
        .into_iter()
        .map(|observation| observation.id)
        .collect();
    on_target.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    on_target.dedup();
    let after = resume::select_coordinated_run(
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
        super::await_quiescent_job(&client, &target, id).await;
    }
    fs::remove_dir_all(&root).unwrap();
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
                    .all(|permit| permit.state == RunPermitState::Reserved),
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
                    .all(|permit| permit.state == RunPermitState::Submitted),
                "a continued retry must record every rank Submitted"
            );
        }
    }
}

/// The unrecorded rank's state and the gang's worker count, one per case.
#[cfg(all(feature = "system", target_os = "linux"))]
const TERMINAL_PEER: (UnrecordedRankState, usize) = (UnrecordedRankState::Terminal, 2);
#[cfg(all(feature = "system", target_os = "linux"))]
const TERMINAL_SOLE: (UnrecordedRankState, usize) = (UnrecordedRankState::Terminal, 1);
#[cfg(all(feature = "system", target_os = "linux"))]
const LIVE_PEER: (UnrecordedRankState, usize) = (UnrecordedRankState::Live, 2);
#[cfg(all(feature = "system", target_os = "linux"))]
const LIVE_SOLE: (UnrecordedRankState, usize) = (UnrecordedRankState::Live, 1);

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn gang_retry_refuses_terminal_rank_with_unrecorded_acknowledgement() {
    Box::pin(assert_unrecorded_gang_rank_retry(TERMINAL_PEER)).await;
}

/// A one-rank gang's unrecorded acknowledgement covers every assignment.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn gang_retry_refuses_terminal_sole_rank_with_unrecorded_acknowledgement() {
    Box::pin(assert_unrecorded_gang_rank_retry(TERMINAL_SOLE)).await;
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn gang_retry_continues_live_rank_with_unrecorded_acknowledgement() {
    Box::pin(assert_unrecorded_gang_rank_retry(LIVE_PEER)).await;
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn gang_retry_continues_live_sole_rank_with_unrecorded_acknowledgement() {
    Box::pin(assert_unrecorded_gang_rank_retry(LIVE_SOLE)).await;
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
        process::id(),
        ring::now_unix_ms()
    ));
    fs::create_dir(&root).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&root, Permissions::from_mode(0o700)).unwrap();
    }
    let mut target = host("authority", &[], 1);
    target.local = true;
    target.state_root = Some(root.to_string_lossy().into_owned());
    let inventory = vec![target.clone()];
    let machine_id = fs::read_to_string("/etc/machine-id")
        .unwrap()
        .trim()
        .to_owned();
    let authority = TokenAuthority::try_new("authority", machine_id, "strict-retention").unwrap();
    let transport = fixture_host_transport();
    let client = JobClient::new(&transport);
    let state_root = PathBuf::from(client.context(&target).await.unwrap().state_root.path());

    let legacy_id = client
        .submit(
            &target,
            &SubmitRequest {
                command: RenderedCommand::Argv(vec!["true".to_owned()]),
                ..SubmitRequest::default()
            },
        )
        .await
        .unwrap();
    let legacy_observation = super::await_quiescent_job(&client, &target, &legacy_id).await;
    assert!(legacy_observation.run_id.is_none());
    backdate_ended(&state_root, &legacy_id);
    let legacy_dir = state_root.join("jobs").join(legacy_id.as_str());

    let prepared = prepare::prepare_submit(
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
        &Limits::default(),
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
    let initial = submit::submit_prepared_with_run_authority_and_hook(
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
    let selected = resume::select_coordinated_run(
        &client,
        &authority,
        &inventory,
        "strict-retention",
        Some(&run_id),
    )
    .await
    .unwrap();
    let job_id = token::stable_job_id(run_id.as_str(), "matrix:0", selected.record.created_at_ms);
    let coordinated_observation = super::await_quiescent_job(&client, &target, &job_id).await;
    assert_eq!(coordinated_observation.run_id.as_ref(), Some(&run_id));
    let held = resume::select_coordinated_run(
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
        Some(RunPermitState::Submitted)
    );
    backdate_ended(&state_root, &job_id);
    let coordinated_dir = state_root.join("jobs").join(job_id.as_str());
    assert!(
        coordinated_dir.is_dir(),
        "the held permit must still have attributable target evidence before retry"
    );

    let retry = submit::submit_prepared_with_run_authority_and_hook(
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
    let tombstone = resume::select_coordinated_run(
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
        Some(RunPermitState::Released)
    );
    assert!(!coordinated_dir.exists());
    assert_eq!(events.placed.load(Ordering::Relaxed), 1);
    assert_eq!(events.finished.load(Ordering::Relaxed), 0);
    assert_eq!(hook_calls.load(Ordering::Relaxed), 1);
    fs::remove_dir_all(&root).unwrap();
    assert!(
        !root.exists(),
        "owned strict-retention root remained after cleanup"
    );
}

/// Each stage is its own variant, because the CLI names the file for two
/// of them and would send the reader to the wrong place for the third.
#[test]
fn a_preparation_failure_says_which_stage_failed() {
    let error = prepare::prepare_submit("not a manifest", None, None, &Limits::default(), &|_| {
        Ok(two_hosts())
    })
    .unwrap_err();
    assert!(matches!(error, PrepareError::Parse(_)), "{error}");

    let error = prepare::prepare_submit(MANIFEST, None, None, &Limits::default(), &|_| {
        Err("the host set matched no hosts".to_owned())
    })
    .unwrap_err();
    assert!(matches!(error, PrepareError::Hosts(_)), "{error}");

    let limits = Limits {
        max_jobs_per_manifest: 2,
        ..Limits::default()
    };
    let error =
        prepare::prepare_submit(MANIFEST, None, None, &limits, &|_| Ok(two_hosts())).unwrap_err();
    assert!(matches!(error, PrepareError::Expand(_)), "{error}");
}

/// Every job on each of `hosts`, sorted, so a test can say what started there.
#[cfg(all(feature = "system", target_os = "linux"))]
async fn jobs_on(client: &JobClient<'_>, hosts: &[Host]) -> Vec<(String, JobId)> {
    let mut jobs = Vec::new();
    for target in hosts {
        let poll = client
            .poll_scoped(target, &[], PollScope::All)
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
fn private_root(label: &str) -> PathBuf {
    use std::os::unix::fs::DirBuilderExt;

    let root =
        spacedeck_test_support::scratch_root().join(format!("spacedeck-{label}-{}", JobId::mint()));
    DirBuilder::new().mode(0o700).create(&root).unwrap();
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
    impl GangAcknowledgementSink for Ranks {
        fn acknowledged(
            &mut self,
            acknowledgement: GangRankAcknowledgement,
        ) -> BoxFuture<'_, Result<(), JobClientError>> {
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
    let plan = GangPlan::from_manifest(&manifest).unwrap();
    let admission = plan.admit(&[(target.clone(), 0)], &|_, _| true).unwrap();
    let transport = LocalTransport::new();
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
    let options = GangLaunchOptions::default();
    let environment = CapturedEnvironment::default();
    let request = crate::jobs::GangLaunchRequest {
        hosts: slice::from_ref(&target),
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
    let after_refusal = jobs_on(&client, slice::from_ref(&target)).await;
    let unfenced = crate::jobs::GangLaunchRequest {
        before_first_submit: None,
        ..request
    };
    let launched = client
        .launch_gang_request(&unfenced, &mut acknowledged)
        .await;
    let after_launch = jobs_on(&client, slice::from_ref(&target)).await;
    for (_, id) in &after_launch {
        super::await_quiescent_job(&client, &target, id).await;
    }
    fs::remove_dir_all(&root).unwrap();

    assert_eq!(refused.unwrap_err(), refusal);
    assert_eq!(fenced.load(Ordering::SeqCst), 1, "the fence runs once");
    assert_eq!(after_refusal, [], "a refusing fence must start no rank");
    let launched = launched.expect("an unfenced launch starts the gang");
    let ranks: Vec<u32> = launched.iter().map(|rank| rank.rank).collect();
    assert_eq!(ranks, [0, 1]);
    assert_eq!(acknowledged.0, [0, 1]);
    let mut started: Vec<(String, JobId)> = launched
        .into_iter()
        .map(|rank| (rank.host, rank.job_id))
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
    close_during_hostfile: Option<fn()>,
    fail_first_run_cas: AtomicBool,
    acknowledgements: AtomicUsize,
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl WindowedGangTransport {
    fn new(close_during_hostfile: Option<fn()>, fail_first_run_cas: bool) -> Intercepted<Self> {
        Intercepted::new(Self {
            close_during_hostfile,
            fail_first_run_cas: AtomicBool::new(fail_first_run_cas),
            acknowledgements: AtomicUsize::new(0),
        })
    }

    /// Whether `stdin` is an mpirun hostfile: one `<addr> slots=<n>` per line.
    fn is_hostfile(stdin: Option<&[u8]>) -> bool {
        stdin
            .and_then(|bytes| str::from_utf8(bytes).ok())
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
impl ExecHook for WindowedGangTransport {
    fn exec<'a>(
        &'a self,
        inner: &'a HostTransport,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, ExecResult> {
        use std::sync::atomic::Ordering;

        Box::pin(async move {
            if FailProgressAfterTargetAck::is_run_cas(command)
                && self.fail_first_run_cas.swap(false, Ordering::SeqCst)
            {
                return Err(TransportError::ExecFailed {
                    host: host.name.clone(),
                    message: "injected run permit CAS failure before the authority".to_owned(),
                });
            }
            let outcome = inner.exec(host, command, stdin).await?;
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

/// Private local hosts for coordinated runs of one manifest ID, one per
/// role, each with its own mode-0700 state root; the first is the run
/// authority's home.
#[cfg(all(feature = "system", target_os = "linux"))]
struct LocalRun {
    inventory: Vec<Host>,
    roots: Vec<PathBuf>,
    authority: TokenAuthority,
    manifest_id: String,
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl LocalRun {
    fn new(label: &str, roles: &[&str], slots: u32) -> Self {
        let suffix = format!(
            "{}-{}-{}",
            process::id(),
            ring::now_unix_ms(),
            JobId::mint().as_str()
        );
        let manifest_id = format!("{label}-{suffix}");
        let mut inventory = Vec::new();
        let mut roots = Vec::new();
        for role in roles {
            let root = private_root(&format!("{label}-{role}"));
            let mut target = host(&format!("{role}-{suffix}"), &[], slots);
            target.local = true;
            target.peer_addr = Some("127.0.0.1".to_owned());
            target.state_root = Some(root.to_string_lossy().into_owned());
            inventory.push(target);
            roots.push(root);
        }
        let machine_id = fs::read_to_string("/etc/machine-id")
            .unwrap()
            .trim()
            .to_owned();
        let authority =
            TokenAuthority::try_new(&inventory[0].name, machine_id, manifest_id.clone()).unwrap();
        Self {
            inventory,
            roots,
            authority,
            manifest_id,
        }
    }

    /// `text` prepared with `max_parallel`; a host expression is a comma list
    /// of this inventory's names.
    fn prepare(&self, text: &str, max_parallel: usize) -> PreparedSubmission {
        prepare::prepare_submission(
            text,
            None,
            Some(max_parallel),
            &Limits::default(),
            &|expression| {
                Ok(self
                    .inventory
                    .iter()
                    .filter(|target| expression.split(',').any(|name| name == target.name))
                    .cloned()
                    .collect())
            },
        )
        .unwrap()
    }

    /// One point of `command` (a TOML argv) under the first host's name,
    /// with the job's own host set `job_on` when given.
    fn matrix(&self, command: &str, job_on: Option<&str>) -> String {
        let job_on = job_on.map_or_else(String::new, |on| format!("on = {on:?}\n"));
        format!(
            "[manifest]\nname = {:?}\non = {:?}\n\n[job]\ncommand = {command}\n{job_on}\n\
             [matrix]\npoint = [\"only\"]\n",
            self.manifest_id, self.inventory[0].name
        )
    }

    /// A gang of `workers` ranks of `slots` slots each on the first host.
    fn gang(&self, workers: usize, slots: u32) -> String {
        format!(
            "[manifest]\nname = {:?}\nkind = \"gang\"\non = {:?}\nworkers = {workers}\n\
             on_worker_exit = \"ignore\"\n\n[job]\ncommand = [\"true\"]\nslots_per_job = {slots}\n",
            self.manifest_id, self.inventory[0].name
        )
    }

    async fn submit<F, Fut>(
        &self,
        client: &JobClient<'_>,
        prepared: &PreparedSubmission,
        options: &SubmitOptions,
        before_launch: F,
    ) -> Result<SubmittedCoordinated, SubmitError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(), SubmitError>>,
    {
        struct Quiet;
        impl DrainObserver for Quiet {}

        submit::submit_prepared_with_run_authority_and_hook(
            client,
            prepared,
            options,
            &self.authority,
            &self.inventory,
            &Quiet,
            before_launch,
        )
        .await
    }

    /// One submit with a hook that only counts its calls, and what it left.
    async fn observe(
        &self,
        client: &JobClient<'_>,
        prepared: &PreparedSubmission,
        options: &SubmitOptions,
    ) -> Observed {
        let calls = AtomicUsize::new(0);
        let counted = &calls;
        let result = self
            .submit(client, prepared, options, move || async move {
                counted.fetch_add(1, atomic::Ordering::SeqCst);
                Ok(())
            })
            .await;
        Observed {
            result,
            runs: self.runs(client).await,
            jobs: jobs_on(client, &self.inventory).await,
            hook_calls: calls.into_inner(),
        }
    }

    /// Every run the authority holds for this manifest ID.
    async fn runs(&self, client: &JobClient<'_>) -> Vec<RunId> {
        client
            .list_runs_with_authority(Some(&self.authority), &self.inventory, &self.manifest_id)
            .await
            .unwrap()
            .into_iter()
            .map(|record| record.run_id)
            .collect()
    }

    /// The run's permits as `(member, job, host, state)`.
    async fn permits(
        &self,
        client: &JobClient<'_>,
        run_id: &RunId,
    ) -> Vec<(String, String, String, RunPermitState)> {
        resume::select_coordinated_run(
            client,
            &self.authority,
            &self.inventory,
            &self.manifest_id,
            Some(run_id),
        )
        .await
        .unwrap()
        .record
        .permits
        .into_iter()
        .map(|permit| (permit.member_id, permit.job_id, permit.host, permit.state))
        .collect()
    }

    /// Rewrites the one run sidecar as another writer would: `edit`, then
    /// one revision ahead.
    fn edit_run(&self, edit: impl FnOnce(&mut RunRecord)) {
        let sidecars: Vec<_> = walk_files(&self.roots[0])
            .into_iter()
            .filter(|path| path.file_name().is_some_and(|name| name == "run.json"))
            .collect();
        assert_eq!(sidecars.len(), 1, "{sidecars:?}");
        let mut record = RunRecord::decode(&fs::read(&sidecars[0]).unwrap()).unwrap();
        edit(&mut record);
        record.revision += 1;
        fs::write(&sidecars[0], record.encode().unwrap()).unwrap();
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
            super::await_quiescent_job(client, target, id).await;
        }
        for root in &self.roots {
            fs::remove_dir_all(root).unwrap();
            assert!(!root.exists(), "owned fixture root remained after cleanup");
        }
    }
}

/// What one [`LocalRun::observe`] submit returned and left on its hosts.
#[cfg(all(feature = "system", target_os = "linux"))]
struct Observed {
    result: Result<SubmittedCoordinated, SubmitError>,
    runs: Vec<RunId>,
    jobs: Vec<(String, JobId)>,
    hook_calls: usize,
}

/// Options for a coordinated test submit: placement only, one at a time.
#[cfg(all(feature = "system", target_os = "linux"))]
fn local_options(token: Option<&str>) -> SubmitOptions {
    SubmitOptions {
        token: token.map(str::to_owned),
        drain_to_completion: false,
        concurrency: 1,
        ..SubmitOptions::default()
    }
}

/// Two private local hosts and a coordinated gang that pins rank 0 to the
/// first, the run authority's home, and rank 1 to the second, which keeps
/// Paris's night window (22:00–06:00), judged on `clock`.
#[cfg(all(feature = "system", target_os = "linux"))]
struct WindowedGang {
    run: LocalRun,
    text: String,
    prepared: PreparedSubmission,
    options: SubmitOptions,
    run_id: RunId,
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl Deref for WindowedGang {
    type Target = LocalRun;

    fn deref(&self) -> &LocalRun {
        &self.run
    }
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl WindowedGang {
    fn new(label: &str, clock: fn() -> jiff::Timestamp) -> Self {
        let mut run = LocalRun::new(label, &["coordinator", "windowed"], 1);
        run.inventory[1].window = Some(super::night_window());
        let text = format!(
            "[manifest]\nname = {:?}\nkind = \"gang\"\non = \"{1},{2}\"\nworkers = 2\n\
             on_worker_exit = \"ignore\"\n\n[job]\ncommand = [\"true\"]\nslots_per_job = 1\n\n\
             [rank.0]\non = {1:?}\n\n[rank.1]\non = {2:?}\n",
            run.manifest_id, run.inventory[0].name, run.inventory[1].name
        );
        let prepared = run.prepare(&text, 2);
        let options = SubmitOptions {
            wall_clock: Some(clock),
            ..local_options(Some(&format!("token-{}", run.manifest_id)))
        };
        let run_id = submit::submission_run_id(&prepared, &options).unwrap();
        Self {
            run,
            text,
            prepared,
            options,
            run_id,
        }
    }

    async fn submit(&self, client: &JobClient<'_>) -> Result<SubmittedCoordinated, SubmitError> {
        self.run
            .submit(client, &self.prepared, &self.options, || async { Ok(()) })
            .await
    }

    /// The run's permits as `(member, job, host, state)`.
    async fn permits(
        &self,
        client: &JobClient<'_>,
    ) -> Vec<(String, String, String, RunPermitState)> {
        self.run.permits(client, &self.run_id).await
    }

    /// Quiesces `jobs`, removes every private root and confirms it is gone.
    async fn remove(self, client: &JobClient<'_>, jobs: &[(String, JobId)]) {
        self.run.remove(client, jobs).await;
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
    assert_eq!(ErrorCode::from(&error), ErrorCode::NoEligibleHost);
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

/// A submit without a token is its own run: an identical second submit
/// mints another run ID and places its job again rather than replaying.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn an_untokened_submit_is_an_independent_run() {
    let run = LocalRun::new("untokened", &["coordinator"], 2);
    let prepared = run.prepare(&run.matrix("[\"true\"]", None), 1);
    let options = local_options(None);
    let transport = fixture_host_transport();
    let client = JobClient::new(&transport);
    let first = run.observe(&client, &prepared, &options).await;
    let second = run.observe(&client, &prepared, &options).await;
    run.remove(&client, &second.jobs).await;

    let first_id = first.result.expect("an untokened submit places").run_id;
    let second_id = second.result.expect("so does the next").run_id;
    assert_ne!(first_id, second_id, "each untokened submit mints its run");
    assert_eq!(second.runs.len(), 2, "{:?}", second.runs);
    assert!(second.runs.contains(&first_id) && second.runs.contains(&second_id));
    assert_eq!(second.jobs.len(), 2, "each run places its own job");
    assert_eq!((first.hook_calls, second.hook_calls), (1, 1));
}

/// A pre-launch hook that fails leaves its durable phase started: the
/// submit returns the hook's error, and a same-token retry neither runs the
/// hook again nor places work, because nothing can say what the hook did.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn a_failed_pre_launch_hook_leaves_its_retry_uncertain() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let run = LocalRun::new("failed-hook", &["coordinator"], 1);
    let prepared = run.prepare(&run.matrix("[\"true\"]", None), 1);
    let options = local_options(Some(&format!("token-{}", run.manifest_id)));
    let run_id = submit::submission_run_id(&prepared, &options).unwrap();
    let transport = fixture_host_transport();
    let client = JobClient::new(&transport);
    let calls = AtomicUsize::new(0);
    let counted = &calls;
    let failing = move || async move {
        counted.fetch_add(1, Ordering::SeqCst);
        Err(SubmitError::Fingerprint("injected hook failure".to_owned()))
    };
    let failed = run.submit(&client, &prepared, &options, failing).await;
    let retried = run.submit(&client, &prepared, &options, failing).await;
    let runs = run.runs(&client).await;
    let jobs = jobs_on(&client, &run.inventory).await;
    run.remove(&client, &jobs).await;

    let error = failed.expect_err("the hook's failure fails the submit");
    assert!(
        matches!(&error, SubmitError::Fingerprint(detail) if detail == "injected hook failure"),
        "{error}"
    );
    let error = retried.expect_err("a retry after a started hook must refuse");
    assert!(
        matches!(
            &error,
            SubmitError::RunProgressUnknown { run_id: refused, detail }
                if *refused == run_id && detail.contains("pre-launch hook started")
        ),
        "{error}"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "the hook runs at most once"
    );
    assert_eq!(runs, [run_id]);
    assert_eq!(jobs, [], "no job may start");
}

/// A competing claim of the same token that lands between the submit's
/// preflight read and its own claim.
#[cfg(all(feature = "system", target_os = "linux"))]
#[derive(Clone, Copy)]
enum TokenRace {
    /// The competitor has made the token directory but not yet published
    /// its owner.
    Pending,
    /// The competitor published the same owner with another fingerprint.
    Conflict,
}

/// Counts token authority requests and lets one [`TokenRace`], when given,
/// land just before the first.
#[cfg(all(feature = "system", target_os = "linux"))]
struct RaceTokenClaim {
    race: Option<TokenRace>,
    armed: AtomicBool,
    token_requests: AtomicUsize,
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl RaceTokenClaim {
    fn new(race: Option<TokenRace>) -> Intercepted<Self> {
        Intercepted::new(Self {
            race,
            armed: AtomicBool::new(true),
            token_requests: AtomicUsize::new(0),
        })
    }
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl ExecHook for RaceTokenClaim {
    fn exec<'a>(
        &'a self,
        inner: &'a HostTransport,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, ExecResult> {
        use std::os::unix::fs::DirBuilderExt;

        Box::pin(async move {
            let claim = stdin.unwrap_or_default();
            if !claim.starts_with(b"SPACDECK_TOKEN_V3\n") {
                return inner.exec(host, command, stdin).await;
            }
            self.token_requests.fetch_add(1, atomic::Ordering::SeqCst);
            if self.armed.swap(false, atomic::Ordering::SeqCst) {
                match self.race {
                    None => {}
                    Some(TokenRace::Pending) => {
                        let script = FailProgressAfterTargetAck::decoded_script(command).unwrap();
                        let token_dir = script
                            .lines()
                            .find_map(|line| line.strip_prefix("SD_T="))
                            .unwrap()
                            .trim_matches('\'');
                        DirBuilder::new()
                            .mode(0o700)
                            .recursive(true)
                            .create(token_dir)
                            .unwrap();
                    }
                    Some(TokenRace::Conflict) => {
                        let competing: String = str::from_utf8(claim)
                            .unwrap()
                            .lines()
                            .map(|line| {
                                if line.starts_with("fingerprint=") {
                                    format!("fingerprint={}\n", "f".repeat(64))
                                } else {
                                    format!("{line}\n")
                                }
                            })
                            .collect();
                        inner
                            .exec(host, command, Some(competing.as_bytes()))
                            .await?;
                    }
                }
            }
            inner.exec(host, command, stdin).await
        })
    }
}

/// One tokened matrix submit that loses `race`, and its token and run ID.
#[cfg(all(feature = "system", target_os = "linux"))]
async fn observe_token_race(race: TokenRace) -> (Observed, String, RunId) {
    let run = LocalRun::new("token-race", &["coordinator"], 1);
    let prepared = run.prepare(&run.matrix("[\"true\"]", None), 1);
    let token = format!("token-{}", run.manifest_id);
    let options = local_options(Some(&token));
    let run_id = submit::submission_run_id(&prepared, &options).unwrap();
    let transport = RaceTokenClaim::new(Some(race));
    let client = JobClient::new(&transport);
    let seen = run.observe(&client, &prepared, &options).await;
    run.remove(&client, &seen.jobs).await;
    (seen, token, run_id)
}

/// A token another claimant holds by the time of the claim refuses the
/// submit before the hook, a run sidecar or any job: still pending when
/// its owner is unpublished, a conflict naming the owner when published.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn a_token_claimed_after_the_preflight_read_refuses_before_any_run() {
    let (pending, pending_token, _) = Box::pin(observe_token_race(TokenRace::Pending)).await;
    let (conflict, conflict_token, conflict_run) =
        Box::pin(observe_token_race(TokenRace::Conflict)).await;

    assert!(
        matches!(&pending.result, Err(SubmitError::TokenPending { token }) if *token == pending_token),
        "{:?}",
        pending.result.as_ref().err().map(ToString::to_string)
    );
    assert!(
        matches!(
            &conflict.result,
            Err(SubmitError::TokenConflict { token, owner })
                if *token == conflict_token && owner == conflict_run.as_str()
        ),
        "{:?}",
        conflict.result.as_ref().err().map(ToString::to_string)
    );
    for seen in [pending, conflict] {
        assert_eq!(seen.hook_calls, 0, "the hook must not run");
        assert_eq!(seen.runs, [], "no run sidecar may be written");
        assert_eq!(seen.jobs, [], "no job may start");
    }
}

/// A durable submission record still at the legacy v3 schema refuses a
/// coordinated submit of its token before the submit's token claim, its
/// first durable mutation, and so before any hook or run sidecar.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn a_legacy_submission_record_refuses_before_any_run_sidecar() {
    let run = LocalRun::new("legacy-record", &["coordinator"], 1);
    let prepared = run.prepare(&run.matrix("[\"true\"]", None), 1);
    let token = format!("token-{}", run.manifest_id);
    let options = local_options(Some(&token));
    let run_id = submit::submission_run_id(&prepared, &options).unwrap();
    let fingerprint = record::effective_submission_fingerprint(
        prepared.manifest(),
        &options,
        prepared.kind(),
        &CapturedEnvironment::capture(&options.env_passthrough),
    )
    .unwrap();
    let transport = RaceTokenClaim::new(None);
    let client = JobClient::new(&transport);
    let claim = client
        .claim_token_with_authority(
            &run.authority,
            &run.inventory,
            &token,
            run_id.as_str(),
            &fingerprint,
        )
        .await
        .unwrap();
    let AuthorityClaim::Won(owner) = claim else {
        panic!("a fresh token must be won");
    };
    let mut legacy = token::SubmissionRecord::try_new(
        run_id.as_str(),
        &run.manifest_id,
        ManifestKind::Matrix,
        &fingerprint,
        owner.created_at_ms.unwrap(),
        submission_options(),
        vec![SubmissionMember::new("matrix:0", 0)],
    )
    .unwrap();
    token::LEGACY_SUBMISSION_RECORD_VERSION.clone_into(&mut legacy.schema);
    client
        .store_submission_record_with_identity(
            &run.authority,
            &run.inventory,
            &run.authority.token(&token).unwrap(),
            &owner,
            &legacy,
        )
        .await
        .unwrap();
    let before = transport.token_requests.load(atomic::Ordering::SeqCst);
    let seen = run.observe(&client, &prepared, &options).await;
    let during = transport.token_requests.load(atomic::Ordering::SeqCst) - before;
    let locator = run.authority.locator.clone();
    run.remove(&client, &seen.jobs).await;

    let error = seen.result.expect_err("a legacy record must refuse");
    assert!(
        matches!(
            &error,
            SubmitError::Client(JobClientError::SubmissionRecordProtocol { host, message })
                if *host == locator && message.contains("legacy")
        ),
        "{error}"
    );
    assert_eq!(during, 0, "the submit must not claim its token");
    assert_eq!(seen.hook_calls, 0, "the hook must not run");
    assert_eq!(seen.runs, [], "no run sidecar may be written");
    assert_eq!(seen.jobs, [], "no job may start");
}

/// Publishes a competing submission record immediately before the first
/// store attempt reaches the authority's compare-and-swap.
#[cfg(all(feature = "system", target_os = "linux"))]
struct SubmissionRecordRace {
    mismatched: bool,
    armed: AtomicBool,
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl ExecHook for SubmissionRecordRace {
    fn exec<'a>(
        &'a self,
        inner: &'a HostTransport,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, ExecResult> {
        Box::pin(async move {
            if let Some(frame) = stdin
                && frame.starts_with(b"SPACDECK_SUBMISSION_V1 ")
                && self.armed.swap(false, atomic::Ordering::SeqCst)
            {
                let header_end = frame.iter().position(|byte| *byte == b'\n').unwrap();
                let length = str::from_utf8(&frame[b"SPACDECK_SUBMISSION_V1 ".len()..header_end])
                    .unwrap()
                    .parse::<usize>()
                    .unwrap();
                let body = &frame[header_end + 1..];
                let mut winner = SubmissionRecord::decode(&body[..length]).unwrap();
                // Keep the schema and token owner valid, but change a setting
                // the submission must compare to its own immutable run.
                winner.options.retention_days += u32::from(self.mismatched);
                let record = winner.encode().unwrap();
                let length = record.len();
                let mut winning_frame = format!("SPACDECK_SUBMISSION_V1 {length}\n").into_bytes();
                winning_frame.extend_from_slice(&record);
                winning_frame
                    .extend_from_slice(format!("SPACDECK_SUBMISSION_END {length}\n").as_bytes());
                let published = inner.exec(host, command, Some(&winning_frame)).await?;
                assert!(
                    published.stdout.starts_with("result=stored\n"),
                    "{published:?}"
                );
                let conflict = inner.exec(host, command, stdin).await?;
                assert!(
                    conflict.stdout.starts_with("result=cas_mismatch\n"),
                    "{conflict:?}"
                );
                return Ok(conflict);
            }
            inner.exec(host, command, stdin).await
        })
    }
}

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn a_submission_record_creation_race_adopts_only_a_matching_winner() {
    for mismatched in [false, true] {
        let run = LocalRun::new("submission-record-race", &["coordinator"], 1);
        let prepared = run.prepare(&run.matrix("[\"true\"]", None), 1);
        let token = format!("token-{}", run.manifest_id);
        let options = local_options(Some(&token));
        let transport = Intercepted::new(SubmissionRecordRace {
            mismatched,
            armed: AtomicBool::new(true),
        });
        let client = JobClient::new(&transport);
        let seen = run.observe(&client, &prepared, &options).await;
        run.remove(&client, &seen.jobs).await;

        if mismatched {
            let error = seen.result.expect_err("a mismatched winner must refuse");
            assert!(
                matches!(
                    &error,
                    SubmitError::TokenExecutionUnknown { detail, .. }
                        if detail == "the durable submission record does not match the retry"
                ),
                "{error}"
            );
            assert_eq!(seen.hook_calls, 0);
            assert!(seen.jobs.is_empty());
        } else {
            assert!(seen.result.is_ok(), "{:?}", seen.result);
            assert_eq!(seen.hook_calls, 1);
            assert_eq!(seen.jobs.len(), 1);
        }
    }
}

/// Fails the first command whose decoded script contains `script` as a
/// lost answer would, after the target applied it when `applied`.
#[cfg(all(feature = "system", target_os = "linux"))]
struct FailCommand {
    script: String,
    applied: bool,
    armed: AtomicBool,
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl FailCommand {
    fn new(script: String, applied: bool) -> Intercepted<Self> {
        Intercepted::new(Self {
            script,
            applied,
            armed: AtomicBool::new(true),
        })
    }
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl ExecHook for FailCommand {
    fn exec<'a>(
        &'a self,
        inner: &'a HostTransport,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, ExecResult> {
        Box::pin(async move {
            if !FailProgressAfterTargetAck::decoded_script(command)
                .is_some_and(|script| script.contains(&self.script))
                || !self.armed.swap(false, atomic::Ordering::SeqCst)
            {
                return inner.exec(host, command, stdin).await;
            }
            if self.applied {
                inner.exec(host, command, stdin).await?;
            }
            Err(TransportError::ExecFailed {
                host: host.name.clone(),
                message: format!("injected failure of {}", self.script),
            })
        })
    }
}

/// How a coordinated submit answers one failed run-sidecar command.
#[cfg(all(feature = "system", target_os = "linux"))]
#[derive(Clone, Copy, Debug)]
enum RunFaultOutcome {
    /// The job is placed as if nothing had failed.
    Placed,
    /// The submit fails with the authority's sidecar outage.
    Unavailable,
    /// The submit fails as the run's own invalid answer.
    Protocol,
}

/// `(mode, applied, outcome, runs, hook calls)` for each failed command.
#[cfg(all(feature = "system", target_os = "linux"))]
const RUN_COMMAND_FAULTS: [(&str, bool, RunFaultOutcome, usize, usize); 4] = [
    // A registration the target applied is found again and adopted.
    ("register", true, RunFaultOutcome::Placed, 1, 1),
    // One it never applied leaves nothing to adopt.
    ("register", false, RunFaultOutcome::Unavailable, 0, 0),
    // A failed read is not a missing run, so nothing is registered.
    ("read", false, RunFaultOutcome::Unavailable, 0, 0),
    // The first list selects the run for matrix placement, after the hook.
    ("list", false, RunFaultOutcome::Protocol, 1, 1),
];

/// A run-sidecar command whose answer is lost is adopted when its effect
/// can be read back and otherwise refuses with the sidecar's own error,
/// starting no job either way it fails.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn a_lost_run_sidecar_answer_is_adopted_or_refused() {
    use RunFaultOutcome::{Placed, Protocol, Unavailable};

    for (mode, applied, outcome, runs, hook_calls) in RUN_COMMAND_FAULTS {
        let run = LocalRun::new(&format!("run-{mode}-fault"), &["coordinator"], 1);
        let prepared = run.prepare(&run.matrix("[\"true\"]", None), 1);
        let options = local_options(Some(&format!("token-{}", run.manifest_id)));
        // The run-sidecar helper's quoted mode follows the quoted helper.
        let transport = FailCommand::new(format!("' '{mode}' '"), applied);
        let client = JobClient::new(&transport);
        let seen = run.observe(&client, &prepared, &options).await;
        let locator = run.authority.locator.clone();
        run.remove(&client, &seen.jobs).await;

        let case = format!("{mode} (applied: {applied}, expected {outcome:?})");
        let injected = format!("injected failure of ' '{mode}' '");
        assert_eq!(seen.runs.len(), runs, "{case}");
        assert_eq!(seen.hook_calls, hook_calls, "{case}");
        let jobs = match (outcome, &seen.result) {
            (Placed, Ok(_)) => 1,
            (
                Unavailable,
                Err(SubmitError::Client(JobClientError::RunSidecarUnavailable { message, .. })),
            ) => {
                assert!(message.contains(&injected), "{case}: {message}");
                0
            }
            (
                Protocol,
                Err(SubmitError::Client(JobClientError::RunSidecarProtocol { host, message })),
            ) => {
                assert_eq!(*host, locator, "{case}");
                assert!(message.contains(&injected), "{case}: {message}");
                0
            }
            (_, result) => panic!(
                "{case}: {:?}",
                result.as_ref().err().map(ToString::to_string)
            ),
        };
        assert_eq!(seen.jobs.len(), jobs, "{case}");
    }
}

/// A job with its own host set is placed from that set, resolved against
/// the inventory: on the worker, though the manifest names the coordinator.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn a_job_host_set_places_the_job_on_its_own_hosts() {
    let run = LocalRun::new("job-hosts", &["coordinator", "worker"], 1);
    let worker = run.inventory[1].name.clone();
    let prepared = run.prepare(&run.matrix("[\"true\"]", Some(&worker)), 1);
    let options = local_options(Some(&format!("token-{}", run.manifest_id)));
    let transport = fixture_host_transport();
    let client = JobClient::new(&transport);
    let seen = run.observe(&client, &prepared, &options).await;
    run.remove(&client, &seen.jobs).await;

    let submitted = seen.result.expect("a job with its own host set places");
    let SubmittedSubmission::Matrix(report) = submitted.outcome else {
        panic!("a matrix submit must return the matrix report");
    };
    assert_eq!(report.report.unplaced.len(), 0);
    let hosts: Vec<_> = seen.jobs.iter().map(|(host, _)| host.as_str()).collect();
    assert_eq!(hosts, [worker.as_str()]);
}

/// A caller's tenant cap below the configured one bounds a gang's zero-slot
/// ranks per host: two such ranks with room for one tenant are refused
/// whole, before any permit, where room for two launches both.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn a_caller_tenant_cap_refuses_a_gang_it_cannot_fit() {
    let mut seen = Vec::new();
    for max_tenants in [1, 2] {
        let run = LocalRun::new(&format!("gang-tenants-{max_tenants}"), &["coordinator"], 0);
        let prepared = run.prepare(&run.gang(2, 0), 2);
        let options = SubmitOptions {
            max_tenants: Some(max_tenants),
            ..local_options(Some(&format!("token-{}", run.manifest_id)))
        };
        let run_id = submit::submission_run_id(&prepared, &options).unwrap();
        let transport = fixture_host_transport();
        let client = JobClient::new(&transport);
        let observed = run.observe(&client, &prepared, &options).await;
        let permits = run.permits(&client, &run_id).await;
        run.remove(&client, &observed.jobs).await;
        seen.push((observed, permits.len()));
    }
    let Ok([(refused, refused_permits), (fitted, fitted_permits)]) = <[_; 2]>::try_from(seen)
    else {
        panic!("two caps were observed");
    };

    let error = refused
        .result
        .expect_err("one tenant cannot hold two ranks");
    assert!(matches!(&error, SubmitError::GangAdmission(_)), "{error}");
    assert_eq!(refused.jobs, [], "no rank may start");
    assert_eq!(refused_permits, 0, "no rank may be reserved");
    fitted.result.expect("two tenants hold both ranks");
    assert_eq!((fitted.jobs.len(), fitted_permits), (2, 2));
}

/// Paris 00:00, inside the night window.
#[cfg(all(feature = "system", target_os = "linux"))]
fn night_clock() -> jiff::Timestamp {
    "2026-10-29T23:00Z".parse().unwrap()
}

/// What a same-token retry of a stored gang admission did.
#[cfg(all(feature = "system", target_os = "linux"))]
struct StoredGangRetry {
    first: Result<SubmittedCoordinated, SubmitError>,
    retried: Result<SubmittedCoordinated, SubmitError>,
    jobs: Vec<(String, JobId)>,
    permits: Vec<(String, String, String, RunPermitState)>,
}

/// A gang `text` whose first attempt, under the first cap, stored its
/// admission and failed at its first permit CAS, so the run holds no
/// permit. `edit` then rewrites the run as another writer would, and the
/// same token retries under the second cap.
#[cfg(all(feature = "system", target_os = "linux"))]
async fn retry_stored_gang_admission(
    run: LocalRun,
    text: &str,
    (first_cap, retry_cap): (usize, usize),
    options: &SubmitOptions,
    edit: impl FnOnce(&mut RunRecord),
) -> StoredGangRetry {
    let transport = WindowedGangTransport::new(None, true);
    let client = JobClient::new(&transport);
    let first = run.prepare(text, first_cap);
    let first = run
        .submit(&client, &first, options, || async { Ok(()) })
        .await;
    run.edit_run(edit);
    let retry = run.prepare(text, retry_cap);
    let retried = run
        .submit(&client, &retry, options, || async { Ok(()) })
        .await;
    let run_id = submit::submission_run_id(&retry, options).unwrap();
    let jobs = jobs_on(&client, &run.inventory).await;
    let permits = run.permits(&client, &run_id).await;
    run.remove(&client, &jobs).await;
    StoredGangRetry {
        first,
        retried,
        jobs,
        permits,
    }
}

/// A same-token gang retry under a cap below its stored admission's rank
/// count is refused before any permit, naming both numbers.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn a_stored_gang_admission_above_the_retry_cap_is_refused() {
    let run = LocalRun::new("gang-retry-cap", &["coordinator"], 2);
    let text = run.gang(2, 1);
    let options = local_options(Some(&format!("token-{}", run.manifest_id)));
    let seen = Box::pin(retry_stored_gang_admission(
        run,
        &text,
        (2, 1),
        &options,
        |_| {},
    ))
    .await;

    assert!(
        seen.first.is_err(),
        "the injected permit CAS failure must fail"
    );
    let error = seen.retried.expect_err("two ranks cannot fit a cap of one");
    assert!(
        matches!(
            &error,
            SubmitError::GangAdmission(detail)
                if detail == "gang has 2 ranks but the coordinated run cap is 1"
        ),
        "{error}"
    );
    assert_eq!(seen.jobs, [], "no rank may start");
    assert_eq!(seen.permits, [], "no rank may be reserved");
}

/// A gang rank whose permit is a released tombstone is never relaunched:
/// the retry cannot know the rank's outcome and refuses whole.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn a_released_gang_rank_tombstone_is_never_relaunched() {
    use crate::run::RunPermitState::Released;

    let run = LocalRun::new("gang-released-rank", &["coordinator"], 1);
    let text = run.gang(1, 1);
    let options = local_options(Some(&format!("token-{}", run.manifest_id)));
    let release_rank = |record: &mut RunRecord| {
        let coordinator = record.authority.locator.clone();
        let job_id =
            token::stable_job_id(record.run_id.as_str(), "gang-rank:0", record.created_at_ms);
        record.members[0].host = Some(coordinator.clone());
        record.permits.push(RunPermit {
            member_id: "gang-rank:0".to_owned(),
            job_id: job_id.to_string(),
            host: coordinator,
            state: Released,
        });
    };
    let seen = Box::pin(retry_stored_gang_admission(
        run,
        &text,
        (1, 1),
        &options,
        release_rank,
    ))
    .await;

    let error = seen.retried.expect_err("a released rank must refuse");
    assert!(
        matches!(
            &error,
            SubmitError::RunProgressUnknown { detail, .. } if detail.contains("released run permit")
        ),
        "{error}"
    );
    assert_eq!(seen.jobs, [], "no rank may start");
    let states: Vec<_> = seen
        .permits
        .iter()
        .map(|(member, .., state)| (member.as_str(), *state))
        .collect();
    assert_eq!(
        states,
        [("gang-rank:0", Released)],
        "only the tombstone remains"
    );
}

/// A gang rank another writer pinned to a host other than its admission's
/// loses its reservation, and the gang takes no permit.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn a_gang_rank_pinned_elsewhere_refuses_its_reservation() {
    let WindowedGang {
        run, text, options, ..
    } = WindowedGang::new("gang-pinned-elsewhere", night_clock);
    let windowed = run.inventory[1].name.clone();
    let pin_rank_elsewhere = move |record: &mut RunRecord| {
        record.members[0].host = Some(windowed);
    };
    let seen = Box::pin(retry_stored_gang_admission(
        run,
        &text,
        (2, 2),
        &options,
        pin_rank_elsewhere,
    ))
    .await;

    let error = seen
        .retried
        .expect_err("a rank pinned elsewhere must refuse");
    assert!(
        matches!(error, SubmitError::GangReservationRefused),
        "{error}"
    );
    assert_eq!(seen.jobs, [], "no rank may start");
    assert_eq!(seen.permits, [], "no rank may be reserved");
}

/// A same-token retry whose manifest text differs from the run's immutable
/// snapshot, here by one comment, refuses as another run's identity before
/// the hook runs again.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn a_retry_with_other_manifest_text_refuses_the_run_identity() {
    let run = LocalRun::new("other-text", &["coordinator"], 1);
    let text = run.matrix("[\"true\"]", None);
    let prepared = run.prepare(&text, 1);
    let commented = run.prepare(&format!("# the same manifest\n{text}"), 1);
    let options = local_options(Some(&format!("token-{}", run.manifest_id)));
    let transport = fixture_host_transport();
    let client = JobClient::new(&transport);
    let first = run.observe(&client, &prepared, &options).await;
    let retried = run.observe(&client, &commented, &options).await;
    run.remove(&client, &retried.jobs).await;

    first.result.expect("the first submit places");
    let error = retried.result.expect_err("other text is another identity");
    assert!(
        matches!(
            &error,
            SubmitError::Client(JobClientError::RunSidecarProtocol { message, .. })
                if message == "retry differs from the immutable coordinated run identity"
        ),
        "{error}"
    );
    assert_eq!(retried.hook_calls, 0, "the hook must not run again");
    assert_eq!(retried.runs.len(), 1);
    assert_eq!(retried.jobs.len(), 1, "only the first job exists");
}

/// A coordinated submit that places its work but cannot prune a host's
/// expired jobs still succeeds, and its report names the host and why.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn a_failed_prune_is_reported_on_the_placed_submission() {
    let run = LocalRun::new("prune-fails", &["coordinator"], 1);
    let prepared = run.prepare(&run.matrix("[\"true\"]", None), 1);
    let options = SubmitOptions {
        retention_days: 1,
        ..local_options(Some(&format!("token-{}", run.manifest_id)))
    };
    let transport = FailCommand::new("prune-candidates-v1".to_owned(), false);
    let client = JobClient::new(&transport);
    let seen = run.observe(&client, &prepared, &options).await;
    let coordinator = run.inventory[0].name.clone();
    run.remove(&client, &seen.jobs).await;

    let submitted = seen
        .result
        .expect("a failed prune leaves the placed submit successful");
    let SubmittedSubmission::Matrix(report) = submitted.outcome else {
        panic!("a matrix submit must return the matrix report");
    };
    let failures: Vec<_> = report
        .prune_failed
        .iter()
        .map(|failure| {
            (
                failure.host.as_str(),
                failure
                    .error
                    .contains("injected failure of prune-candidates-v1"),
            )
        })
        .collect();
    assert_eq!(failures, [(coordinator.as_str(), true)]);
    assert_eq!(seen.jobs.len(), 1, "the job is placed");
}

/// A caller cap above the run's immutable cap refuses with both caps; an
/// equal or lower one passes.
#[test]
fn only_a_caller_cap_above_the_run_cap_is_refused() {
    let run_id = RunId::parse("a".repeat(64)).unwrap();
    let refuse = |requested| submit::refuse_cap_increase(&run_id, 2, requested);

    assert!(
        matches!(
            refuse(3),
            Err(SubmitError::RunCapIncrease { run_id: refused, persisted: 2, requested: 3 })
                if refused == run_id
        ),
        "a higher cap must refuse"
    );
    assert!(refuse(2).is_ok(), "the same cap passes");
    assert!(refuse(1).is_ok(), "a lower cap passes");
}

/// A placement identity refusal of a host that one rank's entry alone
/// names refuses the gang with that host's error; a refusal of a host no
/// rank pins alone, or none, does not.
#[test]
fn only_an_identity_refusal_of_a_pinned_rank_host_refuses_the_gang() {
    let hosts = [host("a", &[], 1), host("b", &[], 1)];
    let prepared = prepare::prepare_submission(
        "[manifest]\nname = 'pinned'\nkind = 'gang'\non = 'a,b'\nworkers = 2\n\
         [job]\ncommand = ['true']\n[rank.0]\non = 'a'\n",
        None,
        Some(2),
        &Limits::default(),
        &|expression| {
            Ok(hosts
                .iter()
                .filter(|target| expression.split(',').any(|name| name == target.name))
                .cloned()
                .collect())
        },
    )
    .unwrap();
    let PreparedSubmission::Gang(gang) = prepared else {
        panic!("a gang manifest prepares a gang");
    };
    let refusal = |name: &str| IdentityRefusal {
        host: name.to_owned(),
        mismatch: IdentityMismatch {
            field: "machine_id",
            expected: "expected".to_owned(),
            probed: "probed".to_owned(),
        },
    };
    let refuse = |refused: &[IdentityRefusal]| submit::refuse_pinned_host_identity(&gang, refused);

    let pinned = refusal("a");
    let error = refuse(slice::from_ref(&pinned)).unwrap_err();
    assert!(
        matches!(&error, SubmitError::Client(refused) if *refused == pinned.error()),
        "{error}"
    );
    assert!(refuse(&[refusal("b")]).is_ok(), "b is not pinned alone");
    assert!(refuse(&[]).is_ok(), "no refusal refuses nothing");
}
