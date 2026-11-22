//! Strict matrix submit and coordinated resume revalidation on a real local
//! target.

use std::fs::Permissions;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::{fs, process};

use crate::inventory::{Host, Limits};
use crate::job::JobId;
use crate::jobs::{JobClient, JobClientError, run};
use crate::local::HostTransport;
use crate::manifest::ManifestKind;
use crate::run::{RunId, RunRecord};
use crate::schedule::error::{CoordinatedResumeError, ResumeError};
use crate::schedule::model::{CoordinatedResumption, Prepared, SubmitOptions, Submitted};
use crate::schedule::observer::SilentObserver;
use crate::schedule::state::{MatrixAdmission, RunMatrixAdmission};
use crate::schedule::{prepare, resume, submit};
use crate::ssh::{SshConfigFile, SshTransport};
use crate::token::{SubmissionCandidateHost, SubmissionMember, SubmissionOptions, TokenAuthority};

/// One private local target holding a submitted two-point matrix.
struct Fleet {
    name: String,
    root: PathBuf,
    target: Host,
    authority: TokenAuthority,
    transport: HostTransport,
    options: SubmitOptions,
    manifest: String,
}

impl Fleet {
    fn new(name: &str) -> Self {
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-{name}-{}-{}",
            process::id(),
            JobId::mint().as_str()
        ));
        fs::create_dir(&root).unwrap();
        fs::set_permissions(&root, Permissions::from_mode(0o700)).unwrap();
        let mut target = super::host("authority", &[], 2);
        target.local = true;
        target.state_root = Some(root.to_string_lossy().into_owned());
        let machine_id = fs::read_to_string("/etc/machine-id")
            .unwrap()
            .trim()
            .to_owned();
        Self {
            name: name.to_owned(),
            root,
            target,
            authority: TokenAuthority::try_new("authority", machine_id, name).unwrap(),
            transport: HostTransport::from_ssh(SshTransport::new(
                SshConfigFile::default(),
                "fixture-user".to_owned(),
            )),
            options: SubmitOptions {
                token: Some(format!("{name}-token")),
                drain_to_completion: false,
                concurrency: 2,
                ..SubmitOptions::default()
            },
            manifest: format!(
                "[manifest]\nname = \"{name}\"\non = \"authority\"\n\n[job]\ncommand = [\"true\"]\n\n[matrix]\nseed = [\"zero\", \"one\"]\n"
            ),
        }
    }

    fn inventory(&self) -> Vec<Host> {
        vec![self.target.clone()]
    }

    fn prepared(&self) -> Prepared {
        let inventory = self.inventory();
        prepare::prepare_submit(&self.manifest, None, Some(2), &Limits::default(), &|_| {
            Ok(inventory.clone())
        })
        .unwrap()
    }

    /// Submits the matrix and waits until both points have ended.
    async fn submit(&self, client: &JobClient<'_>) {
        let submitted = submit::submit_manifest_with_authority(
            client,
            &self.prepared(),
            &self.options,
            &self.authority,
            &self.inventory(),
            &SilentObserver,
        )
        .await
        .unwrap();
        let Submitted::Placed(report) = submitted else {
            panic!("a first strict submit must place: {submitted:?}");
        };
        let launched: Vec<_> = report
            .report
            .running
            .iter()
            .chain(&report.report.finished)
            .map(|outcome| outcome.id.clone())
            .collect();
        assert_eq!(launched.len(), 2, "{report:?}");
        for id in &launched {
            super::await_quiescent_job(client, &self.target, id).await;
        }
    }

    async fn resumption(&self, client: &JobClient<'_>) -> CoordinatedResumption {
        let inventory = self.inventory();
        let hosts_for = |_: &str| Ok(inventory.clone());
        resume::find_coordinated_resumption(
            client,
            &self.authority,
            &inventory,
            &self.name,
            None,
            None,
            &Limits::default(),
            &hosts_for,
            1,
            None,
        )
        .await
        .unwrap()
    }

    async fn revalidate(
        &self,
        client: &JobClient<'_>,
        coordinated: &CoordinatedResumption,
        run_id: Option<RunId>,
    ) -> Result<CoordinatedResumption, CoordinatedResumeError> {
        let options = SubmitOptions {
            run_id,
            ..self.options.clone()
        };
        resume::revalidate_coordinated_selection(
            client,
            coordinated,
            &options,
            &self.authority,
            &self.inventory(),
        )
        .await
    }

    /// Registers a two-member matrix run, admitting at most two at once, on
    /// the fixture's authority.
    async fn create_run(&self, client: &JobClient<'_>) -> RunRecord {
        let inventory = self.inventory();
        let pin = client
            .measure_run_authority_pin(Some(&self.authority), &inventory)
            .await
            .unwrap();
        let snapshot = self.manifest.as_bytes();
        let options = SubmissionOptions {
            allow_degraded: false,
            drain_to_completion: false,
            max_parallel: 2,
            max_tenants: None,
            retention_days: 7,
            log_cap_bytes: 4096,
            env_passthrough: Vec::new(),
        };
        let candidate = SubmissionCandidateHost::try_new(
            &self.target.name,
            &self.target.addr,
            &self.authority.machine_id,
            self.root.to_string_lossy(),
        )
        .unwrap();
        let record = RunRecord::try_new(
            RunId::parse("e".repeat(64)).unwrap(),
            self.name.clone(),
            ManifestKind::Matrix,
            "c".repeat(64),
            1,
            options,
            run::run_snapshot_digest(snapshot),
            pin,
            vec![candidate],
            vec![
                SubmissionMember::new("matrix:0", 0),
                SubmissionMember::new("matrix:1", 1),
            ],
            None,
        )
        .unwrap();
        client
            .create_run_with_authority(Some(&self.authority), &inventory, &record, snapshot)
            .await
            .unwrap();
        record
    }

    /// Asks a run admission holding `record` as its view, under `cap`, to
    /// admit `member` as `job` on the fixture's target.
    async fn admit(
        &self,
        client: &JobClient<'_>,
        inventory: &[Host],
        record: &mut RunRecord,
        cap: usize,
        (member, job): (&str, &JobId),
    ) -> Result<bool, JobClientError> {
        let mut admission = RunMatrixAdmission {
            client,
            authority: &self.authority,
            inventory,
            record,
            submission: None,
            submission_identity: None,
            submission_owner: None,
            caller_cap: cap,
        };
        admission
            .admit(member, job.as_str(), &self.target.name)
            .await
    }

    /// The run sidecar the authority holds for `record`.
    async fn stored_run(&self, client: &JobClient<'_>, record: &RunRecord) -> RunRecord {
        client
            .read_run_with_authority(
                Some(&self.authority),
                &self.inventory(),
                &record.manifest_id,
                &record.run_id,
            )
            .await
            .unwrap()
            .record
    }

    fn remove(self) {
        fs::remove_dir_all(&self.root).unwrap();
        assert!(!self.root.exists(), "owned fixture root remained");
    }
}

fn stored_detail(result: Result<impl Sized, ResumeError>) -> String {
    match result {
        Err(ResumeError::Stored { detail, .. }) => detail,
        Err(other) => panic!("expected a stored-record refusal, got {other:?}"),
        Ok(_) => panic!("expected a refusal"),
    }
}

fn identity_detail(result: Result<CoordinatedResumption, CoordinatedResumeError>) -> String {
    match result {
        Err(CoordinatedResumeError::Identity { detail, .. }) => detail,
        Err(other) => panic!("expected an identity refusal, got {other:?}"),
        Ok(_) => panic!("expected a refusal"),
    }
}

#[tokio::test]
async fn a_strict_matrix_submit_places_once_and_then_reports_already_done() {
    let fleet = Fleet::new("strict-once");
    let client = JobClient::new(&fleet.transport);
    fleet.submit(&client).await;
    let mut hook_ran = false;
    let again = submit::submit_manifest_with_authority_and_hook(
        &client,
        &fleet.prepared(),
        &fleet.options,
        &fleet.authority,
        &fleet.inventory(),
        &SilentObserver,
        || {
            hook_ran = true;
            async { Ok(()) }
        },
    )
    .await
    .unwrap();
    assert!(
        matches!(again, Submitted::AlreadyDone { .. }),
        "a completed token was placed again: {again:?}"
    );
    assert!(!hook_ran, "the completed hook ran a second time");
    fleet.remove();
}

#[tokio::test]
async fn resume_revalidation_refuses_any_change_since_approval() {
    let fleet = Fleet::new("revalidated");
    let client = JobClient::new(&fleet.transport);
    fleet.submit(&client).await;
    let coordinated = fleet.resumption(&client).await;
    let fresh = fleet.revalidate(&client, &coordinated, None).await.unwrap();
    assert_eq!(fresh.run_id, coordinated.run_id);

    let selector = fleet
        .revalidate(&client, &coordinated, Some(coordinated.run_id.clone()))
        .await;
    assert_eq!(
        identity_detail(selector),
        "the requested run selector changed after approval"
    );
    let mut catalog = coordinated.clone();
    catalog.run_ids.clear();
    assert_eq!(
        identity_detail(fleet.revalidate(&client, &catalog, None).await),
        "the coordinated run catalog changed after approval"
    );
    let mut raised = coordinated.clone();
    raised.inner.max_parallel = 3;
    let error = fleet.revalidate(&client, &raised, None).await.unwrap_err();
    assert!(
        matches!(
            error,
            CoordinatedResumeError::CapIncrease {
                persisted: 2,
                requested: 3,
                ..
            }
        ),
        "{error:?}"
    );
    let mut renamed = coordinated.clone();
    renamed.record.manifest_id = "never-submitted".to_owned();
    assert!(!identity_detail(fleet.revalidate(&client, &renamed, None).await).is_empty());
    fleet.remove();
}

#[tokio::test]
async fn a_selected_run_must_still_match_its_candidates_and_target_jobs() {
    let fleet = Fleet::new("evidence");
    let client = JobClient::new(&fleet.transport);
    fleet.submit(&client).await;
    let coordinated = fleet.resumption(&client).await;
    let record = &coordinated.record;
    let detail = stored_detail(resume::selected_run_candidates(&client, &[], record, None).await);
    assert!(
        detail.contains("absent from the complete inventory"),
        "{detail}"
    );
    let mut moved = record.clone();
    moved.candidates[0].machine_id = "0".repeat(32);
    let detail = stored_detail(
        resume::selected_run_candidates(&client, &fleet.inventory(), &moved, None).await,
    );
    assert!(detail.contains("different target identity"), "{detail}");

    let existing = &coordinated.inner.existing;
    assert_eq!(existing.len(), 2, "{existing:?}");
    resume::validate_run_target_evidence(record, existing).unwrap();
    let mut foreign = existing.clone();
    foreign[0].1.run_id = None;
    foreign[1].1.run_id = Some(RunId::parse("f".repeat(64)).unwrap());
    resume::validate_run_target_evidence(record, &foreign).unwrap();
    let detail = stored_detail(resume::validate_run_target_evidence(record, &existing[..1]));
    assert!(
        detail.contains("has no attributable target record"),
        "{detail}"
    );
    let mut stray = existing.clone();
    stray[0].1.job_id = JobId::mint();
    let detail = stored_detail(resume::validate_run_target_evidence(record, &stray));
    assert!(
        detail.contains("does not match a stable run member ID"),
        "{detail}"
    );
    let mut unpermitted = record.clone();
    unpermitted.permits.clear();
    let detail = stored_detail(resume::validate_run_target_evidence(&unpermitted, existing));
    assert!(
        detail.contains("exists without its durable run permit"),
        "{detail}"
    );
    let mut elsewhere = existing.clone();
    elsewhere[0].0 = "beta".to_owned();
    let detail = stored_detail(resume::validate_run_target_evidence(record, &elsewhere));
    assert!(
        detail.contains("does not match its run permit pin"),
        "{detail}"
    );
    fleet.remove();
}

/// A client whose snapshot shows the run's cap held rereads the sidecar once
/// before refusing a member: a sidecar as full as the snapshot, or one that
/// cannot be read, keeps the member out without writing, and a sidecar where
/// another client already reserved this member admits it there.
#[tokio::test]
async fn a_full_run_snapshot_is_reread_once_before_a_member_is_refused() {
    let fleet = Fleet::new("full-reread");
    let client = JobClient::new(&fleet.transport);
    let inventory = fleet.inventory();
    let (first, second) = (JobId::mint(), JobId::mint());
    let mut winner = fleet.create_run(&client).await;
    let admit_first = ("matrix:0", &first);
    let admit_second = ("matrix:1", &second);
    assert!(
        fleet
            .admit(&client, &inventory, &mut winner, 2, admit_first)
            .await
            .unwrap()
    );

    // With a one-permit cap the loser's snapshot is already full.
    let mut loser = winner.clone();
    let refused = fleet
        .admit(&client, &inventory, &mut loser, 1, admit_second)
        .await;
    assert!(
        !refused.unwrap(),
        "a sidecar as full as the snapshot admitted"
    );
    assert_eq!(
        fleet.stored_run(&client, &winner).await,
        winner,
        "a refusal wrote the run"
    );
    let unreadable = fleet.admit(&client, &[], &mut loser, 1, admit_second).await;
    assert!(!unreadable.unwrap(), "an unreadable sidecar admitted");

    assert!(
        fleet
            .admit(&client, &inventory, &mut winner, 2, admit_second)
            .await
            .unwrap()
    );
    let stale = loser.clone();
    let converged = fleet
        .admit(&client, &inventory, &mut loser, 1, admit_second)
        .await;
    assert!(
        converged.unwrap(),
        "the reread missed the winner's reservation"
    );
    assert_ne!(loser, stale);
    assert_eq!(loser, fleet.stored_run(&client, &winner).await);

    let other_job = ("matrix:0", &second);
    let conflict = fleet
        .admit(&client, &inventory, &mut loser, 2, other_job)
        .await;
    let message = conflict.unwrap_err().to_string();
    assert!(message.contains("conflicting run permit"), "{message}");
    fleet.remove();
}
