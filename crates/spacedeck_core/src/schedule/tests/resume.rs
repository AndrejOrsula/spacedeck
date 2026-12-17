//! Recovery and coordinated rediscovery tests.

#[cfg(all(feature = "system", target_os = "linux"))]
use crate::inventory::Host;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::inventory::Limits;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::jobs::JobClient;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::launch::PollScope;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::local::HostTransport;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::render::WireCommand;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::ring;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::run::RunPermitState;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::run::RunReleaseEvidence;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::schedule::ResumeError;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::schedule::model::{JobOutcome, PreparedSubmission, SubmitOptions, SubmittedSubmission};
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::schedule::observer::{DrainObserver, SilentObserver};
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::schedule::prepare;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::schedule::resume;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::schedule::run_admission;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::schedule::state::RunMatrixAdmission;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::schedule::submit;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::ssh::SshConfigFile;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::ssh::SshTransport;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::token;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::token::SubmissionLaunchPhase;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::token::TokenAuthority;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::token::TokenOwner;
#[cfg(all(feature = "system", target_os = "linux"))]
use crate::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
#[cfg(all(feature = "system", target_os = "linux"))]
use std::collections::BTreeSet;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::fs;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::fs::FileTimes;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::fs::OpenOptions;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::fs::Permissions;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::path::PathBuf;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::process;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::slice;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(all(feature = "system", target_os = "linux"))]
use std::time::Duration;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::time::Instant;
#[cfg(all(feature = "system", target_os = "linux"))]
use std::time::SystemTime;
#[cfg(all(feature = "system", target_os = "linux"))]
use tokio::time;

#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "the report regression exercises the complete durable retry path"
)]
async fn recovery_report_includes_existing_jobs_without_replaying_observer_events() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingObserver {
        placed: AtomicUsize,
        finished: AtomicUsize,
    }

    impl DrainObserver for CountingObserver {
        fn placed(&self, _outcome: &JobOutcome) {
            self.placed.fetch_add(1, Ordering::Relaxed);
        }

        fn finished(&self, _outcome: &JobOutcome) {
            self.finished.fetch_add(1, Ordering::Relaxed);
        }
    }

    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-partial-recovery-{}-{}",
        process::id(),
        ring::now_unix_ms()
    ));
    fs::create_dir(&root).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&root, Permissions::from_mode(0o700)).unwrap();
    }
    let mut target = super::host("authority", &[], 2);
    target.local = true;
    target.state_root = Some(root.to_string_lossy().into_owned());
    let inventory = vec![target.clone()];
    let machine_id = fs::read_to_string("/etc/machine-id")
        .unwrap()
        .trim()
        .to_owned();
    let authority = TokenAuthority::try_new("authority", machine_id, "partial-recovery").unwrap();
    let transport = HostTransport::from_ssh(SshTransport::new(
        SshConfigFile::default(),
        "fixture-user".to_owned(),
    ));
    let client = crate::jobs::JobClient::new(&transport);
    let manifest_text = r#"
[manifest]
name = "partial-recovery"
on = "authority"

[job]
command = ["true"]

[matrix]
seed = ["zero", "one"]
"#;
    let prepared =
        prepare::prepare_submit(manifest_text, None, Some(1), &Limits::default(), &|_| {
            Ok(inventory.clone())
        })
        .unwrap();
    let options = SubmitOptions {
        token: Some("partial-recovery-token".to_owned()),
        drain_to_completion: false,
        concurrency: 1,
        ..SubmitOptions::default()
    };
    let hook_calls = AtomicUsize::new(0);
    let submitted = submit::submit_prepared_with_run_authority_and_hook(
        &client,
        &PreparedSubmission::Matrix(prepared.clone()),
        &options,
        &authority,
        &inventory,
        &SilentObserver,
        || async {
            hook_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        },
    )
    .await
    .unwrap();
    let run_id = submitted.run_id;
    let selected = resume::select_coordinated_run(
        &client,
        &authority,
        &inventory,
        "partial-recovery",
        Some(&run_id),
    )
    .await
    .unwrap();
    let first_id = token::stable_job_id(run_id.as_str(), "matrix:0", selected.record.created_at_ms);
    let created_at_ms = selected.record.created_at_ms;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let poll = client
            .poll_scoped(&target, slice::from_ref(&first_id), PollScope::All)
            .await
            .unwrap();
        if poll.jobs.iter().any(|observation| {
            observation.id == first_id
                && observation.status.is_terminal()
                && !observation.group_alive
                && !observation.supervisor_alive
                && observation.liveness_error.is_none()
        }) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "existing recovery job did not become attributable and quiescent"
        );
        time::sleep(Duration::from_millis(10)).await;
    }

    assert_eq!(
        selected
            .record
            .permits
            .iter()
            .find(|permit| permit.member_id == "matrix:0")
            .map(|permit| permit.state),
        Some(RunPermitState::Submitted),
        "the terminal member still holds its run-wide permit before retry"
    );
    let observer = CountingObserver {
        placed: AtomicUsize::new(0),
        finished: AtomicUsize::new(0),
    };
    let submitted = submit::submit_prepared_with_run_authority_and_hook(
        &client,
        &PreparedSubmission::Matrix(prepared.clone()),
        &options,
        &authority,
        &inventory,
        &observer,
        || async {
            hook_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        },
    )
    .await
    .unwrap();
    assert_eq!(
        submitted.run_id, run_id,
        "same-token retry changed run identity"
    );
    let SubmittedSubmission::Matrix(report) = submitted.outcome else {
        panic!("partial recovery did not return a matrix report");
    };
    assert_eq!(report.report.running.len(), 1, "{report:?}");
    assert_eq!(report.report.running[0].index, 1, "{report:?}");
    assert_eq!(report.report.finished.len(), 1, "{report:?}");
    assert_eq!(
        report
            .report
            .finished
            .iter()
            .map(|outcome| outcome.index)
            .collect::<BTreeSet<_>>(),
        [0].into_iter().collect()
    );
    assert_eq!(
        observer.placed.load(Ordering::Relaxed),
        1,
        "the recovered member must not look newly placed"
    );
    assert_eq!(
        observer.finished.load(Ordering::Relaxed),
        0,
        "the recovered member must not replay completion hooks"
    );
    assert_eq!(
        hook_calls.load(Ordering::Relaxed),
        1,
        "the completed hook must not replay"
    );
    let after_retry = resume::select_coordinated_run(
        &client,
        &authority,
        &inventory,
        "partial-recovery",
        Some(&run_id),
    )
    .await
    .unwrap();
    assert_eq!(
        after_retry
            .record
            .permits
            .iter()
            .find(|permit| permit.member_id == "matrix:0")
            .map(|permit| permit.state),
        Some(RunPermitState::Released),
        "the observed terminal member's held permit must be released"
    );
    let second_id = token::stable_job_id(run_id.as_str(), "matrix:1", created_at_ms);
    assert_eq!(report.report.running[0].id, second_id);
    let deadline = Instant::now() + Duration::from_secs(10);
    let second_quiescent = loop {
        let poll = client
            .poll_scoped(&target, slice::from_ref(&second_id), PollScope::All)
            .await
            .unwrap();
        if let Some(observation) = poll.jobs.iter().find(|observation| {
            observation.id == second_id
                && observation.status.is_terminal()
                && !observation.group_alive
                && !observation.supervisor_alive
                && observation.liveness_error.is_none()
        }) {
            break (poll.boot_id, observation.clone());
        }
        assert!(
            Instant::now() < deadline,
            "second recovery job did not become attributable and quiescent"
        );
        time::sleep(Duration::from_millis(10)).await;
    };
    let ids = [first_id, second_id];

    let before_resume = resume::select_coordinated_run(
        &client,
        &authority,
        &inventory,
        "partial-recovery",
        Some(&run_id),
    )
    .await
    .unwrap();
    assert!(
        resume::validate_run_target_evidence(&before_resume.record, &[]).is_err(),
        "a missing target record must not release a submitted permit"
    );
    let mut diagnostic = second_quiescent.1.clone();
    diagnostic.liveness_error = Some("injected uncertainty".to_owned());
    assert!(
        RunReleaseEvidence::from_observation(
            &before_resume.record,
            "matrix:1",
            &target.name,
            &second_quiescent.0,
            &diagnostic,
        )
        .is_err(),
        "a diagnostic observation must not release a submitted permit"
    );

    let hosts_for = |expression: &str| {
        if expression == "authority" {
            Ok(inventory.clone())
        } else {
            Err(format!("unexpected expression {expression:?}"))
        }
    };
    let mut coordinated = resume::find_coordinated_resumption(
        &client,
        &authority,
        &inventory,
        "partial-recovery",
        None,
        Some(1),
        &Limits::default(),
        &hosts_for,
        1,
        Some("authority"),
    )
    .await
    .unwrap();
    assert!(coordinated.inner.remaining.is_empty());
    let second_permit_state = coordinated
        .record
        .permits
        .iter()
        .find(|permit| permit.member_id == "matrix:1")
        .expect("the second member keeps its acknowledged permit")
        .state;
    if second_permit_state != RunPermitState::Released {
        let expected = coordinated.record.clone();
        let mut next = expected.clone();
        let evidence = RunReleaseEvidence::from_observation(
            &expected,
            "matrix:1",
            &target.name,
            &second_quiescent.0,
            &second_quiescent.1,
        )
        .unwrap();
        next.release_member(evidence).unwrap();
        client
            .compare_exchange_run_with_authority(
                Some(&authority),
                &inventory,
                &expected.manifest_id,
                &expected.run_id,
                &expected,
                &next,
            )
            .await
            .unwrap();
        coordinated.record = next;
    }
    let submission_identity = coordinated.record.token_identity.clone().unwrap();
    let submission_owner = TokenOwner::try_new_at(
        run_id.as_str(),
        Some(&coordinated.record.fingerprint),
        Some(coordinated.record.created_at_ms),
    )
    .unwrap();
    let durable_submission = client
        .read_submission_record_with_identity(
            &authority,
            &inventory,
            &submission_identity,
            &submission_owner,
        )
        .await
        .unwrap()
        .unwrap();
    // Reproduce a crash-era v4 record whose run sidecar has durable
    // Submitted/Released evidence but whose token progress lost launches.
    let mut incomplete_submission = durable_submission.clone();
    incomplete_submission.admission = None;
    incomplete_submission.progress.launch = SubmissionLaunchPhase::Pending;
    incomplete_submission.progress.launched_members.clear();
    client
        .store_submission_record_cas_with_identity(
            &authority,
            &inventory,
            &submission_identity,
            &submission_owner,
            &durable_submission,
            &incomplete_submission,
        )
        .await
        .unwrap();
    let mut stale_released_run = coordinated.record.clone();
    stale_released_run
        .permits
        .iter_mut()
        .find(|permit| permit.member_id == "matrix:0")
        .unwrap()
        .state = RunPermitState::Reserved;
    let caller_cap = stale_released_run.options.max_parallel;
    let mut stale_released_admission = RunMatrixAdmission {
        client: &client,
        authority: &authority,
        inventory: &inventory,
        record: &mut stale_released_run,
        submission: Some(&mut incomplete_submission),
        submission_identity: Some(&submission_identity),
        submission_owner: Some(&submission_owner),
        caller_cap,
    };
    run_admission::reconcile_reserved_submission_progress(
        &mut stale_released_admission,
        &coordinated.inner.existing,
    )
    .await
    .unwrap();
    assert!(
        !incomplete_submission.is_completed(),
        "Released recovery should repair only its exact member"
    );

    let mut stale_submitted_run = coordinated.record.clone();
    stale_submitted_run
        .permits
        .iter_mut()
        .find(|permit| permit.member_id == "matrix:1")
        .unwrap()
        .state = RunPermitState::Reserved;
    let caller_cap = stale_submitted_run.options.max_parallel;
    let mut stale_submitted_admission = RunMatrixAdmission {
        client: &client,
        authority: &authority,
        inventory: &inventory,
        record: &mut stale_submitted_run,
        submission: Some(&mut incomplete_submission),
        submission_identity: Some(&submission_identity),
        submission_owner: Some(&submission_owner),
        caller_cap,
    };
    run_admission::reconcile_reserved_submission_progress(
        &mut stale_submitted_admission,
        &coordinated.inner.existing,
    )
    .await
    .unwrap();
    assert!(
        incomplete_submission.is_completed(),
        "conflict rereads of Released and Submitted permits must repair token progress"
    );

    let resumed = resume::resume_coordinated_manifest(
        &client,
        &coordinated,
        &options,
        &authority,
        &inventory,
        &observer,
    )
    .await
    .unwrap();
    assert!(resumed.report.running.is_empty());
    assert!(resumed.report.finished.is_empty());
    let after_empty_resume = resume::select_coordinated_run(
        &client,
        &authority,
        &inventory,
        "partial-recovery",
        Some(&run_id),
    )
    .await
    .unwrap();
    assert!(
        after_empty_resume
            .record
            .permits
            .iter()
            .all(|permit| permit.state == RunPermitState::Released),
        "an empty-queue resume must release all quiescent submitted permits"
    );

    let submitted = submit::submit_prepared_with_run_authority_and_hook(
        &client,
        &PreparedSubmission::Matrix(prepared.clone()),
        &options,
        &authority,
        &inventory,
        &observer,
        || async {
            hook_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        },
    )
    .await
    .unwrap();
    assert_eq!(submitted.run_id, run_id);
    let SubmittedSubmission::AlreadyDone { .. } = submitted.outcome else {
        panic!("final same-token retry did not return the durable completed state");
    };
    assert_eq!(observer.placed.load(Ordering::Relaxed), 1);
    assert_eq!(observer.finished.load(Ordering::Relaxed), 0);
    assert_eq!(hook_calls.load(Ordering::Relaxed), 1);

    let old_ended_time = SystemTime::now()
        .checked_sub(Duration::from_secs(2 * 24 * 60 * 60))
        .unwrap();
    let target_state_root = PathBuf::from(client.context(&target).await.unwrap().state_root.path());
    for id in &ids {
        let ended = target_state_root
            .join("jobs")
            .join(id.as_str())
            .join("ended");
        let file = OpenOptions::new().write(true).open(ended).unwrap();
        file.set_times(FileTimes::new().set_modified(old_ended_time))
            .unwrap();
    }
    assert_eq!(
        client
            .prune_with_run_authority(&target, 1, Some(&authority), &inventory)
            .await
            .unwrap(),
        ids.len()
    );
    let after_prune = resume::find_coordinated_resumption(
        &client,
        &authority,
        &inventory,
        "partial-recovery",
        None,
        Some(1),
        &Limits::default(),
        &hosts_for,
        1,
        Some("authority"),
    )
    .await
    .unwrap();
    assert!(after_prune.inner.existing.is_empty());
    assert!(after_prune.inner.remaining.is_empty());
    let pruned_resume = resume::resume_coordinated_manifest(
        &client,
        &after_prune,
        &options,
        &authority,
        &inventory,
        &observer,
    )
    .await
    .unwrap();
    assert!(pruned_resume.report.running.is_empty());
    assert!(pruned_resume.report.finished.is_empty());
    assert_eq!(observer.placed.load(Ordering::Relaxed), 1);
    assert_eq!(hook_calls.load(Ordering::Relaxed), 1);
    fs::remove_dir_all(&root).unwrap();
    assert!(!root.exists(), "owned recovery root remained after cleanup");
}

/// Coordinated matrix rediscovery must reuse the limits the submission
/// was prepared under. Both the submit's drain rediscovery and the
/// resume's post-approval revalidation re-expand the immutable snapshot;
/// with the compiled-in defaults instead of the configured `[limits]`, a
/// manifest larger than the default `max_jobs_per_manifest` fails that
/// expansion and a cap above the default `max_running_per_manifest` is
/// silently clamped.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "the regression exercises submit rediscovery and resume revalidation end to end"
)]
async fn coordinated_rediscovery_keeps_configured_limits_above_defaults() {
    let defaults = Limits::default();
    let limits = Limits {
        max_jobs_per_manifest: defaults.max_jobs_per_manifest * 2,
        max_running_per_manifest: defaults.max_running_per_manifest * 2,
        ..defaults.clone()
    };
    let points = defaults.max_jobs_per_manifest + 1;
    let cap = defaults.max_running_per_manifest + 1;

    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-wide-limits-{}-{}",
        process::id(),
        ring::now_unix_ms()
    ));
    fs::create_dir(&root).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&root, Permissions::from_mode(0o700)).unwrap();
    }
    // One slot keeps the drain to a single launched member.
    let mut target = super::host("authority", &[], 1);
    target.local = true;
    target.state_root = Some(root.to_string_lossy().into_owned());
    let inventory = vec![target.clone()];
    let machine_id = fs::read_to_string("/etc/machine-id")
        .unwrap()
        .trim()
        .to_owned();
    let authority = TokenAuthority::try_new("authority", machine_id, "wide-limits").unwrap();
    let transport = HostTransport::from_ssh(SshTransport::new(
        SshConfigFile::default(),
        "fixture-user".to_owned(),
    ));
    let client = JobClient::new(&transport);

    let seeds = (0..points)
        .map(|seed| seed.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let manifest_text = format!(
        "[manifest]\nname = \"wide-limits\"\non = \"authority\"\n\n[job]\ncommand = [\"true\"]\n\n[matrix]\nseed = [{seeds}]\n"
    );
    let prepared = prepare::prepare_submit(&manifest_text, None, Some(cap), &limits, &|_| {
        Ok(inventory.clone())
    })
    .unwrap();
    assert_eq!(prepared.planned.len(), points);
    assert_eq!(prepared.max_parallel, cap);
    let options = SubmitOptions {
        token: Some("wide-limits-token".to_owned()),
        drain_to_completion: false,
        concurrency: 1,
        ..SubmitOptions::default()
    };
    let submitted = submit::submit_prepared_with_run_authority_and_hook(
        &client,
        &PreparedSubmission::Matrix(prepared),
        &options,
        &authority,
        &inventory,
        &SilentObserver,
        || async { Ok(()) },
    )
    .await
    .expect("submit rediscovery must expand under the prepared limits");
    let run_id = submitted.run_id;
    let SubmittedSubmission::Matrix(report) = submitted.outcome else {
        panic!("wide-limits submit did not return a matrix report");
    };
    let launched: Vec<_> = report
        .report
        .running
        .iter()
        .chain(&report.report.finished)
        .map(|outcome| outcome.id.clone())
        .collect();
    assert!(!launched.is_empty(), "{report:?}");
    for id in &launched {
        super::await_quiescent_job(&client, &target, id).await;
    }

    let hosts_for = |expression: &str| {
        if expression == "authority" {
            Ok(inventory.clone())
        } else {
            Err(format!("unexpected expression {expression:?}"))
        }
    };
    let coordinated = resume::find_coordinated_resumption(
        &client,
        &authority,
        &inventory,
        "wide-limits",
        Some(&run_id),
        None,
        &limits,
        &hosts_for,
        1,
        Some("authority"),
    )
    .await
    .unwrap();
    assert_eq!(coordinated.inner.planned.len(), points);
    assert_eq!(coordinated.inner.max_parallel, cap);

    let resume_options = SubmitOptions {
        run_id: Some(run_id.clone()),
        ..options.clone()
    };
    let fresh = resume::revalidate_coordinated_selection(
        &client,
        &coordinated,
        &resume_options,
        &authority,
        &inventory,
    )
    .await
    .expect("resume revalidation must expand under the selected limits");
    assert_eq!(fresh.inner.planned.len(), points);
    assert_eq!(
        fresh.inner.max_parallel, cap,
        "resume revalidation clamped the run cap to the default limits"
    );

    fs::remove_dir_all(&root).unwrap();
    assert!(
        !root.exists(),
        "owned wide-limits root remained after cleanup"
    );
}

/// Delegates to a local host transport, except that the first approval
/// identity asked for after arming names a different transport.
#[cfg(all(feature = "system", target_os = "linux"))]
struct SkewOnce {
    inner: HostTransport,
    armed: AtomicBool,
}

#[cfg(all(feature = "system", target_os = "linux"))]
impl Transport for SkewOnce {
    fn approval_identity(&self, host: &Host) -> Result<serde_json::Value, TransportError> {
        let mut identity = self.inner.approval_identity(host)?;
        if self.armed.swap(false, Ordering::SeqCst) {
            // Still the same backend, but a different transport identity.
            identity["skew"] = serde_json::json!(true);
        }
        Ok(identity)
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
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.inner.exec(host, command, stdin)
    }
}

/// A private state root and the local authority host that keeps its state
/// there, for the skewed-pin selection test.
#[cfg(all(feature = "system", target_os = "linux"))]
fn skewed_pin_authority() -> (PathBuf, Host) {
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-skewed-pin-{}-{}",
        process::id(),
        ring::now_unix_ms()
    ));
    fs::create_dir(&root).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&root, Permissions::from_mode(0o700)).unwrap();
    }
    let mut target = super::host("authority", &[], 1);
    target.local = true;
    target.state_root = Some(root.to_string_lossy().into_owned());
    (root, target)
}

/// Coordinated rediscovery observes the authority host once even when it
/// is the run's only candidate, and a run selection refuses a run whose
/// authority pin differs from the one it measured first, even when its own
/// sidecar read measured the stored pin again.
#[cfg(all(feature = "system", target_os = "linux"))]
#[tokio::test]
async fn coordinated_selection_observes_the_authority_once_and_keeps_its_first_pin() {
    let (root, target) = skewed_pin_authority();
    let inventory = vec![target.clone()];
    let machine_id = fs::read_to_string("/etc/machine-id")
        .unwrap()
        .trim()
        .to_owned();
    let authority = TokenAuthority::try_new("authority", machine_id, "skewed-pin").unwrap();
    let transport = SkewOnce {
        inner: HostTransport::from_ssh(SshTransport::new(
            SshConfigFile::default(),
            "fixture-user".to_owned(),
        )),
        armed: AtomicBool::new(false),
    };
    let client = JobClient::new(&transport);
    let manifest_text = "[manifest]\nname = \"skewed-pin\"\non = \"authority\"\n\n[job]\ncommand = [\"true\"]\n\n[matrix]\nseed = [\"zero\"]\n";
    let hosts_for = |_: &str| Ok(inventory.clone());
    let prepared =
        prepare::prepare_submit(manifest_text, None, Some(1), &Limits::default(), &hosts_for)
            .unwrap();
    let options = SubmitOptions {
        token: Some("skewed-pin-token".to_owned()),
        drain_to_completion: false,
        concurrency: 1,
        ..SubmitOptions::default()
    };
    let submitted = submit::submit_prepared_with_run_authority_and_hook(
        &client,
        &PreparedSubmission::Matrix(prepared),
        &options,
        &authority,
        &inventory,
        &SilentObserver,
        || async { Ok(()) },
    )
    .await
    .unwrap();
    let run_id = submitted.run_id;
    let SubmittedSubmission::Matrix(report) = submitted.outcome else {
        panic!("skewed-pin submit did not return a matrix report");
    };
    for outcome in report.report.running.iter().chain(&report.report.finished) {
        super::await_quiescent_job(&client, &target, &outcome.id).await;
    }

    let coordinated = resume::find_coordinated_resumption(
        &client,
        &authority,
        &inventory,
        "skewed-pin",
        Some(&run_id),
        None,
        &Limits::default(),
        &hosts_for,
        1,
        None,
    )
    .await
    .unwrap();
    let observed: Vec<&str> = coordinated
        .inner
        .observation_hosts
        .iter()
        .map(|host| host.name.as_str())
        .collect();
    assert_eq!(observed, ["authority"]);

    transport.armed.store(true, Ordering::SeqCst);
    let refused = resume::select_coordinated_run(
        &client,
        &authority,
        &inventory,
        "skewed-pin",
        Some(&run_id),
    )
    .await;
    assert!(
        matches!(&refused, Err(ResumeError::Stored { detail, .. })
            if detail.contains("pin changed since the run was created")),
        "{:?}",
        refused.as_ref().map(|selected| &selected.record.run_id)
    );
    assert!(!transport.armed.load(Ordering::SeqCst));

    fs::remove_dir_all(&root).unwrap();
    assert!(
        !root.exists(),
        "owned skewed-pin root remained after cleanup"
    );
}
