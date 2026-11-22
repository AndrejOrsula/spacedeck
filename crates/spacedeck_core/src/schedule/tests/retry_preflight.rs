//! Coordinated retry identity, partial gang retry preflight and launch
//! recording tests.

use base64::Engine as _;
use base64::engine::general_purpose;
use serde_json::json;

use super::host;
use crate::gang::{Admission, Assignment};
use crate::inventory::Host;
use crate::jobs::{JobClient, JobClientError, run};
use crate::manifest::ManifestKind;
use crate::run::{
    RunAuthorityPin, RunBackend, RunError, RunId, RunPermit, RunPermitState, RunRecord,
};
use crate::schedule::error::SubmitError;
use crate::schedule::model::SubmitOptions;
use crate::schedule::retry;
use crate::schedule::state::{MatrixAdmission, RunMatrixAdmission};
use crate::token::{
    SubmissionAdmission, SubmissionCandidateHost, SubmissionMember, SubmissionOptions,
    SubmissionRecord, TokenAuthority, TokenIdentity,
};
use crate::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
use crate::{capability, token};
use std::sync::atomic::{AtomicUsize, Ordering};

const SNAPSHOT: &[u8] = b"retry snapshot";
const GANG_ID: &str = "gang-retry";

fn options() -> SubmissionOptions {
    SubmissionOptions {
        allow_degraded: false,
        drain_to_completion: true,
        max_parallel: 2,
        max_tenants: None,
        retention_days: 7,
        log_cap_bytes: 4096,
        env_passthrough: Vec::new(),
    }
}

/// A valid two-rank coordinated run on candidates `alpha` and `beta`, with no
/// permit yet.
fn coordinated_run() -> RunRecord {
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
    RunRecord::try_new(
        RunId::parse("b".repeat(64)).unwrap(),
        "sweep",
        ManifestKind::Matrix,
        "c".repeat(64),
        1,
        options(),
        run::run_snapshot_digest(SNAPSHOT),
        authority,
        vec![
            SubmissionCandidateHost::try_new("alpha", "alpha:22", "machine-a", "/state/a").unwrap(),
            SubmissionCandidateHost::try_new("beta", "beta:22", "machine-b", "/state/b").unwrap(),
        ],
        vec![
            SubmissionMember::new("gang-rank:0", 0),
            SubmissionMember::new("gang-rank:1", 1),
        ],
        None,
    )
    .unwrap()
}

/// Why `validate_coordinated_retry` refused `proposed` against
/// [`coordinated_run`], or `None` when it accepted it.
fn retry_refusal(proposed: &RunRecord) -> Option<String> {
    let actual = coordinated_run();
    match retry::validate_coordinated_retry(
        &actual,
        proposed,
        SNAPSHOT,
        SNAPSHOT,
        &SubmitOptions::default(),
    ) {
        Ok(()) => None,
        Err(SubmitError::Client(JobClientError::RunSidecarProtocol { message, .. })) => {
            Some(message)
        }
        Err(other) => Some(format!("unexpected refusal: {other}")),
    }
}

/// A retry keeps its run's authority, original candidates, members and
/// token identity; changing any one of them alone is refused.
#[test]
fn a_coordinated_retry_keeps_each_membership_fact_of_its_run() {
    let changed = |change: &dyn Fn(&mut RunRecord)| {
        let mut proposed = coordinated_run();
        change(&mut proposed);
        retry_refusal(&proposed)
    };
    assert_eq!(changed(&|_| {}), None);
    let identity = "retry differs from the immutable coordinated run identity";
    for change in [
        &(|run: &mut RunRecord| run.authority.locator = "elsewhere".to_owned())
            as &dyn Fn(&mut RunRecord),
        &|run| {
            run.candidates.push(
                SubmissionCandidateHost::try_new("gamma", "gamma:22", "machine-c", "/state/c")
                    .unwrap(),
            );
        },
        &|run| run.members[1] = SubmissionMember::new("gang-rank:1", 5),
        &|run| {
            run.token_identity = Some(TokenIdentity {
                protocol: "p".to_owned(),
                digest_version: "v".to_owned(),
                namespace: "fleet".to_owned(),
                digest: "e".repeat(64),
            });
        },
    ] {
        assert_eq!(changed(change).as_deref(), Some(identity));
    }
}

/// The deterministic job of `rank` in [`coordinated_run`].
fn rank_job(run: &RunRecord, rank: u32) -> String {
    token::stable_job_id(
        run.run_id.as_str(),
        &format!("gang-rank:{rank}"),
        run.created_at_ms,
    )
    .to_string()
}

fn permit(rank: u32, job_id: String, host: &str, state: RunPermitState) -> RunPermit {
    RunPermit {
        member_id: format!("gang-rank:{rank}"),
        job_id,
        host: host.to_owned(),
        state,
    }
}

/// The two-rank admission: rank 0 on `alpha`, rank 1 on `beta`.
fn admission() -> Admission {
    let assignment = |rank: u32, host: &str| Assignment {
        rank,
        host: host.to_owned(),
        local_rank: 0,
        slots: 1,
    };
    Admission {
        assignments: vec![assignment(0, "alpha"), assignment(1, "beta")],
        world_size: 2,
        coord_addr: "alpha".to_owned(),
        coord_port: 29500,
        peers: vec!["alpha:29500".to_owned(), "beta:29500".to_owned()],
    }
}

/// A submission record holding [`admission`]'s pins.
fn submission() -> SubmissionRecord {
    let mut record = SubmissionRecord::try_new(
        "b".repeat(64),
        "sweep",
        ManifestKind::Matrix,
        "c".repeat(64),
        1,
        options(),
        vec![
            SubmissionMember::new("gang-rank:0", 0),
            SubmissionMember::new("gang-rank:1", 1),
        ],
    )
    .unwrap();
    record.admission = Some(SubmissionAdmission {
        hosts: vec!["alpha".to_owned(), "beta".to_owned()],
        members: vec![
            SubmissionMember::on_host("gang-rank:0", 0, "alpha"),
            SubmissionMember::on_host("gang-rank:1", 1, "beta"),
        ],
        fingerprint: "d".repeat(64),
        world_size: 2,
        coord_addr: "alpha".to_owned(),
        coord_port: 29500,
        peers: vec!["alpha:29500".to_owned(), "beta:29500".to_owned()],
    });
    record
}

/// A target answering its capability probe, a metadata batch read with
/// rank 0's record, and a complete poll with `row`; every other exec fails.
struct PeerTarget {
    row: String,
    execs: AtomicUsize,
}

impl PeerTarget {
    fn answer(&self, host: &Host, script: &str) -> Option<String> {
        let run = coordinated_run();
        let job = rank_job(&run, 0);
        if script == capability::PROBE_SCRIPT {
            let name = &host.name;
            return Some(format!(
                "uname=Linux x86_64\nhost={name}\nsh=yes\nsetsid=yes\nsetsid_wait=yes\n\
                 base64=-d\nproc=yes\nmachine_id=machine-{name}\nboot_id=boot-{name}\n\
                 path=/usr/bin:/bin\nhome=/tmp\n"
            ));
        }
        if script.contains("meta-batch-v1") {
            let meta = json!({
                "schema": "spacedeck/job-v2",
                "run_id": run.run_id.as_str(),
                "job_id": job,
                "manifest_id": run.manifest_id,
                "gang_id": GANG_ID,
                "rank": 0,
                "host": "alpha",
                "owner": "owner",
                "submitted_at": "2026-01-01T00:00:00Z",
                "log_cap_bytes": 4096,
            });
            let data = general_purpose::STANDARD.encode(meta.to_string());
            return Some(format!(
                "meta-batch-v1\nrecord\t{job}\tpresent\t{data}\ncount\t1\ncomplete\n"
            ));
        }
        script.contains("SD_ANY_UNKNOWN").then(|| {
            format!(
                "boot_id\tboot-{}\njob\t{job}\t{}\npoll_complete\t1\n",
                host.name, self.row
            )
        })
    }
}

impl Transport for PeerTarget {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.execs.fetch_add(1, Ordering::SeqCst);
        let answer = command
            .split_whitespace()
            .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
            .and_then(|encoded| general_purpose::STANDARD.decode(encoded).ok())
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .and_then(|script| self.answer(host, &script));
        Box::pin(async move {
            answer
                .map(|stdout| ExecOutcome {
                    exit: Some(0),
                    stdout,
                    ..ExecOutcome::default()
                })
                .ok_or_else(|| TransportError::ExecFailed {
                    host: host.name.clone(),
                    message: "this target answers only probes, metadata and polls".to_owned(),
                })
        })
    }
}

/// Runs the partial gang retry preflight of [`coordinated_run`] with
/// `permits` against a target polling `row`, returning the refusal detail
/// (or `None`) and how many execs reached the target.
async fn preflight(permits: Vec<RunPermit>, row: &str) -> (Option<String>, usize) {
    let mut run = coordinated_run();
    run.permits = permits;
    let target = PeerTarget {
        row: row.to_owned(),
        execs: AtomicUsize::new(0),
    };
    let client = JobClient::new(&target);
    let hosts = [host("alpha", &[], 1), host("beta", &[], 1)];
    let result = retry::preflight_partial_gang_retry(
        &client,
        &hosts,
        &run,
        &submission(),
        &admission(),
        GANG_ID,
        &run.run_id,
    )
    .await;
    let detail = match result {
        Ok(()) => None,
        Err(SubmitError::RunProgressUnknown { detail, .. }) => Some(detail),
        Err(other) => Some(format!("unexpected refusal: {other}")),
    };
    (detail, target.execs.load(Ordering::SeqCst))
}

/// A Reserved rank whose durable job or host pin differs is refused before
/// any probe reaches a target.
#[tokio::test]
async fn a_reserved_rank_with_a_moved_pin_is_refused_before_any_probe() {
    let run = coordinated_run();
    let recorded = permit(0, rank_job(&run, 0), "alpha", RunPermitState::Submitted);
    for reserved in [
        permit(1, rank_job(&run, 1), "alpha", RunPermitState::Reserved),
        permit(1, rank_job(&run, 0), "beta", RunPermitState::Reserved),
    ] {
        let (detail, execs) = preflight(vec![recorded.clone(), reserved], "").await;
        assert_eq!(
            (detail.as_deref(), execs),
            (
                Some("reserved rank 1 does not match its durable job and host pin"),
                0
            )
        );
    }
}

/// An acknowledged peer is live only when its poll names this run and its
/// process still runs: a launching peer by its supervisor, a running one by
/// its group.
#[tokio::test]
async fn an_acknowledged_peer_is_live_only_when_attributed_and_running() {
    let run = coordinated_run();
    let recorded = vec![permit(
        0,
        rank_job(&run, 0),
        "alpha",
        RunPermitState::Submitted,
    )];
    let attributed = format!("v2:{}", run.run_id.as_str());
    let row = |status: &str, alive: &str, identity: &str| {
        format!("{status}\t42\t{alive}\t\tmanifest\t\tno\t\tliveness=ok\t{identity}")
    };
    let not_live = "acknowledged rank 0 on \"alpha\" is terminal, diagnostic, mismatched, or not affirmatively live";
    for (status, alive, identity, expected) in [
        ("launching", "no,yes", attributed.as_str(), None),
        ("running", "yes,no", attributed.as_str(), None),
        ("launching", "yes,no", attributed.as_str(), Some(not_live)),
        ("running", "yes,yes", "legacy", Some(not_live)),
    ] {
        let (detail, _) = preflight(recorded.clone(), &row(status, alive, identity)).await;
        assert_eq!(detail.as_deref(), expected, "{status} {alive} {identity}");
    }
}

/// Records `rank 0`'s launch of `job_id` on `alpha` against a run whose
/// only permit is rank 0's released one for `released_job`.
async fn record_launch(released_job: &str, job_id: &str, host: &str) -> Result<(), JobClientError> {
    let mut run = coordinated_run();
    run.reserve_member("gang-rank:0", released_job, "alpha", 2)
        .unwrap();
    run.permits[0].state = RunPermitState::Released;
    run.validate().unwrap();
    let target = PeerTarget {
        row: String::new(),
        execs: AtomicUsize::new(0),
    };
    let client = JobClient::new(&target);
    let authority = TokenAuthority {
        locator: "authority".to_owned(),
        machine_id: "authority-machine".to_owned(),
        namespace: "fleet".to_owned(),
    };
    let mut admission = RunMatrixAdmission {
        client: &client,
        authority: &authority,
        inventory: &[],
        record: &mut run,
        submission: None,
        submission_identity: None,
        submission_owner: None,
        caller_cap: 2,
    };
    let recorded = admission.submitted("gang-rank:0", job_id, host).await;
    assert_eq!(target.execs.load(Ordering::SeqCst), 0);
    recorded
}

/// A launch counts as already recorded only for the released permit of the
/// same member and job; the member's permit for another job is an identity
/// conflict, not a finished launch.
#[tokio::test]
async fn only_the_exact_released_permit_records_a_launch_as_done() {
    let run = coordinated_run();
    let released = rank_job(&run, 0);
    let other = rank_job(&run, 1);
    record_launch(&released, &released, "alpha").await.unwrap();
    let moved = record_launch(&released, &released, "beta").await;
    assert!(
        matches!(&moved, Err(JobClientError::RunSidecarProtocol { message, .. })
            if message == "run permit host differs from the acknowledged target"),
        "{moved:?}"
    );
    let conflict = record_launch(&released, &other, "alpha").await;
    let identity = RunError::IdentityConflict {
        member_id: "gang-rank:0".to_owned(),
    }
    .to_string();
    assert!(
        matches!(&conflict, Err(JobClientError::RunSidecarProtocol { message, .. })
            if *message == identity),
        "{conflict:?}"
    );
}
