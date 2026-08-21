//! The failures a fleet actually produces, provoked on purpose.
//!
//! Every test here breaks something in the middle of an operation and then
//! checks what the engine says about it. That is a different question from
//! "does the happy path work", and it is the one that matters: a job engine is
//! judged on what it reports when a machine reboots, a supervisor is OOM-killed,
//! two clients want the same GPU, or a cancel lands in the same millisecond as a
//! natural exit.
//!
//! The rule these all check: the truth about a job lives on the host that
//! runs it, and a client is only ever reading it. Nothing below is allowed to
//! produce a confident wrong answer — `lost` is an acceptable outcome, a job
//! pinned `running` forever is not.

#![cfg(all(feature = "system", target_os = "linux"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use spacedeck_core::inventory::Host;
use spacedeck_core::job::{JobId, JobStatus};
use spacedeck_core::jobs::{CancelOutcome, JobClient, SubmitRequest};
use spacedeck_core::manifest::{Manifest, RenderedCommand};
use spacedeck_core::schedule::{drain, DrainOptions, SilentObserver};
use spacedeck_core::token::TokenClaim;
use spacedeck_core::transport::{
    BoxFuture, ExecOutcome, LocalTransport, Transport, TransportError,
};

/// A scratch directory standing in for a target's `$HOME`.
struct Fixture {
    host: Host,
    root: PathBuf,
}

impl Fixture {
    fn new(name: &str, slots: u32) -> Self {
        let root =
            std::env::temp_dir().join(format!("spacedeck-chaos-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        Self {
            host: Host {
                name: "sandbox".to_owned(),
                addr: "sandbox".to_owned(),
                peer_addr: None,
                tags: Vec::new(),
                gpus: 0,
                slots,
                strict_gpu: false,
                path: None,
                state_root: Some(root.to_string_lossy().into_owned()),
            },
            root,
        }
    }

    /// The job directory the recipe wrote, found by walking past the machine-id
    /// component the client derived.
    fn job_dir(&self, id: &JobId) -> PathBuf {
        std::fs::read_dir(&self.root)
            .unwrap()
            .flatten()
            .map(|e| e.path().join("jobs").join(id.to_string()))
            .find(|p| p.is_dir())
            .expect("no job directory")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// A transport that can be made to fail part-way through a run.
///
/// `LocalTransport`'s unreachable list is fixed at construction, which cannot
/// express the case that matters: a host that answers, takes work, and *then*
/// stops answering.
struct Flaky {
    inner: LocalTransport,
    down: Arc<AtomicBool>,
}

impl Transport for Flaky {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        if self.down.load(Ordering::SeqCst) {
            return Box::pin(async move {
                Err(TransportError::Unreachable {
                    host: host.name.clone(),
                    message: "the network went away".to_owned(),
                })
            });
        }
        self.inner.exec(host, command, stdin)
    }
}

/// A transport whose channel ends without an exit status once armed.
///
/// This is what a dropped connection looks like from the client's side: the
/// bytes that arrived are a *prefix* of the answer, and nothing marks them as
/// one. It is the only way to provoke the case, because a real `sh` always
/// reports a status.
struct Truncating {
    inner: LocalTransport,
    truncate: Arc<AtomicBool>,
}

impl Transport for Truncating {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let truncate = Arc::clone(&self.truncate);
        let inner = self.inner.exec(host, command, stdin);
        Box::pin(async move {
            let mut outcome = inner.await?;
            if truncate.load(Ordering::SeqCst) {
                // Half the output, and no status — exactly what sshd leaves
                // behind when the link drops mid-reply.
                outcome.stdout.truncate(outcome.stdout.len() / 2);
                outcome.exit = None;
            }
            Ok(outcome)
        })
    }
}

fn request(argv: &[&str]) -> SubmitRequest {
    SubmitRequest {
        command: RenderedCommand::Argv(argv.iter().map(|s| (*s).to_owned()).collect()),
        log_cap_bytes: 0,
        ..SubmitRequest::default()
    }
}

fn read(dir: &std::path::Path, name: &str) -> String {
    std::fs::read_to_string(dir.join(name))
        .unwrap_or_default()
        .trim_end()
        .to_owned()
}

fn kill(spec: &str) {
    let _ = std::process::Command::new("sh")
        .arg("-c")
        .arg(format!("kill -KILL {spec}"))
        .status();
}

async fn await_status(
    client: &JobClient<'_>,
    host: &Host,
    id: &JobId,
    want: impl Fn(&JobStatus) -> bool,
    timeout: Duration,
) -> JobStatus {
    let deadline = Instant::now() + timeout;
    let mut last = JobStatus::Launching;
    while Instant::now() < deadline {
        if let Ok(status) = client.status(host, id).await {
            last = status;
            if want(&last) {
                return last;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    last
}

#[tokio::test]
async fn a_job_whose_supervisor_is_killed_becomes_lost_rather_than_pinned() {
    // The supervisor is the only thing that writes a terminal status. If it is
    // OOM-killed — the honest hole the design names — the job must end up
    // `lost`, not `running` forever. A fleet tool that cannot say "this one
    // vanished" has to say something false instead.
    let fixture = Fixture::new("supervisor-oom", 1);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let id = client
        .submit(&fixture.host, &request(&["sleep", "60"]))
        .await
        .unwrap();
    await_status(
        &client,
        &fixture.host,
        &id,
        |s| matches!(s, JobStatus::Running),
        Duration::from_secs(30),
    )
    .await;

    let dir = fixture.job_dir(&id);
    let supervisor = read(&dir, "supervisor_pgid");
    let pgid = read(&dir, "pgid");
    assert!(!supervisor.is_empty() && !pgid.is_empty());

    // Kill the bookkeeper, leave the work running.
    kill(&supervisor);
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Still running: the group is alive, and a live group is a live job
    // whatever happened to the process that was going to report on it.
    assert_eq!(
        client.status(&fixture.host, &id).await.unwrap(),
        JobStatus::Running,
        "a live process group was declared dead because its supervisor died"
    );

    // Now the work dies too, with nobody left to record an outcome.
    kill(&format!("-{pgid}"));
    assert_eq!(
        await_status(
            &client,
            &fixture.host,
            &id,
            JobStatus::is_terminal,
            Duration::from_secs(30)
        )
        .await,
        JobStatus::Lost
    );

    // The lease is still held: the supervisor is the only thing that releases
    // one, and it is dead. Left alone, this is how a host silently loses a GPU
    // every time it reboots under a running job.
    assert_eq!(client.occupancy(&fixture.host).await.unwrap().free(), 0);

    // Reclaim is the deliberate act that closes it, and it re-checks liveness
    // on the target rather than trusting the client's reconcile.
    assert_eq!(client.reclaim_lost(&fixture.host, &id).await.unwrap(), 1);
    assert_eq!(
        client.occupancy(&fixture.host).await.unwrap().free(),
        1,
        "a lost job kept its slot forever"
    );
}

#[tokio::test]
async fn a_reclaim_refuses_to_touch_a_lease_whose_owner_is_alive() {
    // The dangerous half of reclaim. Between deciding a job is lost and acting
    // on it, the client is several round trips behind — and `rm -rf` on a lease
    // that was re-claimed in the meantime destroys a live job's slot.
    let fixture = Fixture::new("reclaim-safety", 1);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let id = client
        .submit(&fixture.host, &request(&["sleep", "30"]))
        .await
        .unwrap();
    await_status(
        &client,
        &fixture.host,
        &id,
        |s| matches!(s, JobStatus::Running),
        Duration::from_secs(30),
    )
    .await;

    // The job is perfectly healthy; ask to reclaim it anyway.
    assert_eq!(
        client.reclaim_lost(&fixture.host, &id).await.unwrap(),
        0,
        "reclaim destroyed a live job's lease"
    );
    assert_eq!(client.occupancy(&fixture.host).await.unwrap().free(), 0);
    assert_eq!(
        client.status(&fixture.host, &id).await.unwrap(),
        JobStatus::Running
    );

    client.cancel(&fixture.host, &id, 3).await.unwrap();
}

#[tokio::test]
async fn a_host_that_goes_away_mid_drain_does_not_abort_the_drain() {
    // A fleet-wide drain must not end because one machine rebooted. The host
    // simply stops being a placement candidate.
    let fixture = Fixture::new("partition", 2);
    let down = Arc::new(AtomicBool::new(false));
    let transport = Flaky {
        inner: LocalTransport::new(),
        down: Arc::clone(&down),
    };
    let client = JobClient::new(&transport);

    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "partitioned"
on = "sandbox"
[matrix]
seed = [0, 1, 2, 3]
[job]
command = ["sh", "-c", "sleep 0.2"]
tag = "s{seed}"
"#,
    )
    .unwrap();
    let planned = manifest.expand(256).unwrap();

    let flip = Arc::clone(&down);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(400)).await;
        flip.store(true, Ordering::SeqCst);
    });

    let options = DrainOptions {
        max_parallel: 2,
        log_cap_bytes: 0,
        poll_interval: Duration::from_millis(100),
        ..DrainOptions::default()
    };
    let hosts = vec![fixture.host.clone()];
    let report = tokio::time::timeout(
        Duration::from_secs(30),
        drain(
            &client,
            &hosts,
            &manifest,
            &planned,
            &options,
            &SilentObserver,
        ),
    )
    .await
    .expect("the drain hung instead of giving up on an unreachable fleet")
    .unwrap();

    // What matters is that it *returned*, with an account of what it could not
    // place, rather than looping on a fleet that is not there.
    assert!(
        !report.unplaced.is_empty() || !report.running.is_empty(),
        "a drain against a vanished fleet reported nothing outstanding: {report:?}"
    );
}

#[tokio::test]
async fn two_clients_racing_for_one_slot_produce_exactly_one_job() {
    // The premise of occupancy is a target-side fact because the
    // documented topology has several clients. Two of them, no shared memory,
    // one slot.
    let fixture = Fixture::new("race", 1);
    let transport = LocalTransport::new();
    let one = JobClient::new(&transport);
    let two = JobClient::new(&transport);

    let job = request(&["sleep", "30"]);
    let (first, second) = tokio::join!(
        one.submit(&fixture.host, &job),
        two.submit(&fixture.host, &job),
    );

    let winners = [&first, &second].iter().filter(|r| r.is_ok()).count();
    assert_eq!(
        winners, 1,
        "one slot admitted {winners} jobs: {first:?} / {second:?}"
    );
    assert_eq!(one.occupancy(&fixture.host).await.unwrap().held.len(), 1);

    for result in [first, second].into_iter().flatten() {
        one.cancel(&fixture.host, &result, 3).await.unwrap();
    }
}

#[tokio::test]
async fn concurrent_claims_of_one_token_produce_exactly_one_winner() {
    // The retry this exists for is often several retries at once — an agent
    // with a timeout, a human with an impatient shell.
    let fixture = Fixture::new("token-race", 4);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    let hosts = vec![fixture.host.clone()];

    let attempts = (0..6).map(|i| {
        let client = &client;
        let hosts = &hosts;
        async move {
            client
                .claim_token_fleetwide(hosts, "one-token", &format!("owner-{i}"))
                .await
        }
    });
    let results = futures::future::join_all(attempts).await;

    let won = results
        .iter()
        .filter(|r| matches!(r, Ok(TokenClaim::Won)))
        .count();
    assert_eq!(won, 1, "{results:?}");

    // Everyone else must learn *who* won, not merely that they lost: the point
    // of an idempotent submit is being told what the first one produced.
    let informed = results
        .iter()
        .filter(|r| matches!(r, Ok(TokenClaim::Lost { .. })))
        .count();
    assert_eq!(informed, 5, "{results:?}");
}

#[tokio::test]
async fn a_cancel_that_arrives_after_the_job_ended_says_so() {
    // The race every operator hits eventually: the job finished while the
    // cancel was in flight. It must not be reported as a successful kill, and
    // it must not overwrite the exit code the job earned.
    let fixture = Fixture::new("cancel-race", 1);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let id = client
        .submit(&fixture.host, &request(&["sh", "-c", "exit 5"]))
        .await
        .unwrap();
    let status = await_status(
        &client,
        &fixture.host,
        &id,
        JobStatus::is_terminal,
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(status, JobStatus::Exited(5));

    let outcome = client.cancel(&fixture.host, &id, 3).await.unwrap();
    assert!(
        matches!(
            outcome,
            CancelOutcome::AlreadyGone | CancelOutcome::NoProcessGroup
        ),
        "{outcome:?}"
    );
    assert_eq!(
        client.status(&fixture.host, &id).await.unwrap(),
        JobStatus::Exited(5),
        "a late cancel overwrote the exit code the job earned"
    );
}

#[tokio::test]
async fn a_job_directory_wiped_underneath_is_reported_as_absent_not_running() {
    // A host reinstalled, a `$HOME` cleaned by a well-meaning script. The
    // client must not keep reporting the last thing it saw.
    let fixture = Fixture::new("wiped", 1);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let id = client
        .submit(&fixture.host, &request(&["sleep", "30"]))
        .await
        .unwrap();
    await_status(
        &client,
        &fixture.host,
        &id,
        |s| matches!(s, JobStatus::Running),
        Duration::from_secs(30),
    )
    .await;

    let dir = fixture.job_dir(&id);
    let pgid = read(&dir, "pgid");
    std::fs::remove_dir_all(&dir).unwrap();

    let error = client.status(&fixture.host, &id).await.unwrap_err();
    assert!(
        error.to_string().contains("no job directory"),
        "a wiped job was still reported: {error}"
    );

    kill(&format!("-{pgid}"));
}

#[tokio::test]
async fn a_truncated_log_changes_generation_so_a_follower_knows() {
    // A payload that rotates its own log, or a supervisor trimming at the cap.
    // Either way the follower's byte offset stops meaning anything, and it has
    // to learn that instead of reading from the middle of a line.
    let fixture = Fixture::new("rotation", 1);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let id = client
        .submit(
            &fixture.host,
            &request(&["sh", "-c", "printf 'first-run-output\\n'"]),
        )
        .await
        .unwrap();
    await_status(
        &client,
        &fixture.host,
        &id,
        JobStatus::is_terminal,
        Duration::from_secs(30),
    )
    .await;

    let before = client
        .log(&fixture.host, &id, false, 0, 4096)
        .await
        .unwrap();
    assert_eq!(before.text().trim(), "first-run-output");
    assert_eq!(before.generation, 0);

    // Simulate the trim: shorter content, bumped generation.
    let dir = fixture.job_dir(&id);
    std::fs::write(dir.join("stdout.log"), "tail\n").unwrap();
    std::fs::write(dir.join("log_generation"), "1\n").unwrap();

    let after = client
        .log(&fixture.host, &id, false, before.next_offset, 4096)
        .await
        .unwrap();
    assert_eq!(
        after.generation, 1,
        "the follower was given no way to notice the log was replaced"
    );
    assert!(
        after.size < before.size,
        "size must reflect the truncation, or a follower cannot tell it is past the end"
    );
}

#[tokio::test]
async fn a_reboot_makes_a_running_job_lost_and_stops_the_signal() {
    // A recycled process-group id after a reboot is a safety problem, not a
    // tidiness one: without the guard the next cancel sends SIGKILL to whatever
    // now owns that number.
    let fixture = Fixture::new("reboot", 1);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let id = client
        .submit(&fixture.host, &request(&["sleep", "30"]))
        .await
        .unwrap();
    await_status(
        &client,
        &fixture.host,
        &id,
        |s| matches!(s, JobStatus::Running),
        Duration::from_secs(30),
    )
    .await;

    let dir = fixture.job_dir(&id);
    let key = read(&dir, "start_key");
    let ticks = key.split_once(' ').unwrap().1.to_owned();
    std::fs::write(dir.join("start_key"), format!("a-previous-boot {ticks}\n")).unwrap();

    assert_eq!(
        client.status(&fixture.host, &id).await.unwrap(),
        JobStatus::Lost
    );
    assert_eq!(
        client.cancel(&fixture.host, &id, 3).await.unwrap(),
        CancelOutcome::StaleBoot
    );

    let pgid = read(&dir, "pgid");
    let alive = std::process::Command::new("sh")
        .arg("-c")
        .arg(format!("kill -0 -{pgid}"))
        .status()
        .unwrap()
        .success();
    assert!(alive, "the guard did not stop the signal");
    kill(&format!("-{pgid}"));
}

#[tokio::test]
async fn a_job_polled_during_its_launch_window_is_not_called_lost() {
    // Between the job directory appearing and the payload recording its pgid
    // there is a window with no process group to check. A poller that treats
    // "no pgid" as "no job" reports every fresh submit as lost.
    let fixture = Fixture::new("launching", 4);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    for _ in 0..8 {
        let id = client
            .submit(&fixture.host, &request(&["sh", "-c", "sleep 0.5"]))
            .await
            .unwrap();
        // Immediately, with no settling time at all.
        let status = client.status(&fixture.host, &id).await.unwrap();
        assert!(
            matches!(
                status,
                JobStatus::Launching | JobStatus::Running | JobStatus::Exited(_)
            ),
            "a job polled at launch reported {status}"
        );
        await_status(
            &client,
            &fixture.host,
            &id,
            JobStatus::is_terminal,
            Duration::from_secs(30),
        )
        .await;
    }
}

#[tokio::test]
async fn a_truncated_answer_is_an_error_and_not_a_shorter_truth() {
    // Every parser in the client reads its input as a complete answer, because
    // for a command that ran to completion it is one. A dropped connection
    // breaks that: the bytes that arrived are a prefix, and a prefix of a poll
    // is a job that has silently vanished from the listing.
    //
    // The client used to treat a missing exit status as success — `Some(0) |
    // None` — while `exec.rs` had always called the same thing a failure for
    // `run`. One piece of evidence, read two ways.
    let fixture = Fixture::new("truncated", 4);
    let truncate = Arc::new(AtomicBool::new(false));
    let transport = Truncating {
        inner: LocalTransport::new(),
        truncate: Arc::clone(&truncate),
    };
    let client = JobClient::new(&transport);

    let id = client
        .submit(&fixture.host, &request(&["sh", "-c", "sleep 5"]))
        .await
        .unwrap();
    // The job really is there, and a whole answer says so.
    let whole = client.poll(&fixture.host, &[]).await.unwrap();
    assert!(whole.jobs.iter().any(|j| j.id == id));

    truncate.store(true, Ordering::SeqCst);
    let answer = client.poll(&fixture.host, &[]).await;
    assert!(
        answer.is_err(),
        "a truncated poll reported {:?} as though it were the whole fleet's answer",
        answer.map(|r| r.jobs.len())
    );

    // And a cancel does not come back `no_such_job` for a job that exists.
    let answer = client.cancel(&fixture.host, &id, 1).await;
    assert!(
        answer.is_err(),
        "a truncated cancel answered {answer:?} about a live job"
    );

    truncate.store(false, Ordering::SeqCst);
    let _ = client.cancel(&fixture.host, &id, 5).await;
}
