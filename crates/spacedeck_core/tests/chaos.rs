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
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use spacedeck_core::inventory::Host;
use spacedeck_core::job::{JobId, JobStatus};
use spacedeck_core::jobs::{CancelOutcome, JobClient, JobClientError, SubmitRequest};
use spacedeck_core::manifest::{Manifest, RenderedCommand};
use spacedeck_core::schedule::{DrainOptions, SilentObserver, drain};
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
        let root = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-chaos-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        Self {
            host: Host {
                name: "sandbox".to_owned(),
                addr: "sandbox".to_owned(),
                local: false,
                peer_addr: None,
                tags: Vec::new(),
                gpus: 0,
                slots,
                slots_explicit: true,
                strict_gpu: false,
                strict_runner: false,
                path: None,
                state_root: Some(root.to_string_lossy().into_owned()),
                mac: None,
                reserve: None,
                window: None,
                identity: None,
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

/// A transport that returns one fixed poll outcome after the capability
/// probe. It exercises the client-side exit-status gate without depending on
/// a target shell or on the launch writer's process markers.
struct FixedPollOutcome {
    inner: LocalTransport,
    calls: AtomicUsize,
    outcome: ExecOutcome,
}

impl Transport for FixedPollOutcome {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            return self.inner.exec(host, command, stdin);
        }
        let outcome = self.outcome.clone();
        Box::pin(async move { Ok(outcome) })
    }
}

fn complete_poll_with_unknown() -> String {
    let healthy = "sd-01JTESTTESTTESTTESTTESTTES";
    let uncertain = "sd-01JTESTTESTTESTTESTTESTTEF";
    format!(
        "boot_id\tboot\njob\t{healthy}\trunning\t123\tyes,yes\tboot 1\tmanifest\t\tno\ttag\tliveness=ok\njob\t{uncertain}\trunning\t\tyes,yes\tboot 1\tmanifest\t\tno\t\tliveness=unknown:process_group_liveness_unknown\npoll_complete\t2\n"
    )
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

/// The same request, with the consent a degraded host requires.
fn degraded(argv: &[&str]) -> SubmitRequest {
    SubmitRequest {
        allow_degraded: true,
        ..request(argv)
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
    // A caller that only waits used to go on with whatever status was last
    // read, so a job that never got there failed later, or not at all.
    panic!("job {id} did not reach the awaited status within {timeout:?}; last read {last}");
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

#[tokio::test]
async fn a_complete_uncertain_poll_keeps_healthy_rows_and_job_occupancy() {
    let fixture = Fixture::new("uncertain-poll", 1);
    let transport = FixedPollOutcome {
        inner: LocalTransport::new(),
        calls: AtomicUsize::new(0),
        outcome: ExecOutcome {
            exit: Some(75),
            stdout: complete_poll_with_unknown(),
            stderr: "poll liveness uncertain".to_owned(),
            truncated: false,
        },
    };
    let client = JobClient::new(&transport);

    let report = client.poll(&fixture.host, &[]).await.unwrap();
    assert_eq!(report.jobs.len(), 2, "the uncertain row hid a healthy row");
    assert_eq!(report.jobs[0].liveness_error, None);
    assert_eq!(
        report.jobs[1].liveness_error.as_deref(),
        Some("process_group_liveness_unknown")
    );
    assert_eq!(
        report.jobs[1].reconcile(&report.boot_id),
        JobStatus::Running,
        "uncertainty fabricated a terminal state"
    );
}

#[tokio::test]
async fn poll_exit_and_framing_gates_reject_incomplete_or_inconsistent_answers() {
    let fixture = Fixture::new("poll-gates", 1);
    let cases = [
        (None, "boot_id\tboot\npoll_complete\t0\n", false),
        (Some(1), "boot_id\tboot\npoll_complete\t0\n", false),
        (Some(0), "boot_id\tboot\npoll_complete\t1\n", false),
        (
            Some(0),
            "boot_id\tboot\njob\tsd-01JTESTTESTTESTTESTTESTTES\trunning\t\tyes,yes\tboot 1\t\t\tno\t\tliveness=unknown:process_group_liveness_unknown\npoll_complete\t1\n",
            false,
        ),
        (Some(75), "boot_id\tboot\npoll_complete\t0\n", false),
        (Some(0), "boot_id\tboot\npoll_complete\t0\n", true),
    ];
    for (exit, stdout, truncated) in cases {
        let transport = FixedPollOutcome {
            inner: LocalTransport::new(),
            calls: AtomicUsize::new(0),
            outcome: ExecOutcome {
                exit,
                stdout: stdout.to_owned(),
                stderr: String::new(),
                truncated,
            },
        };
        let client = JobClient::new(&transport);
        assert!(
            client.poll(&fixture.host, &[]).await.is_err(),
            "invalid poll outcome was accepted: exit={exit:?}, truncated={truncated}"
        );
    }
}

#[tokio::test]
async fn generic_execution_still_rejects_exit_75() {
    let fixture = Fixture::new("generic-exit-75", 1);
    let transport = FixedPollOutcome {
        inner: LocalTransport::new(),
        calls: AtomicUsize::new(0),
        outcome: ExecOutcome {
            exit: Some(75),
            stdout: String::new(),
            stderr: "ordinary command failed".to_owned(),
            truncated: false,
        },
    };
    let client = JobClient::new(&transport);

    let error = client.occupancy(&fixture.host).await.unwrap_err();
    assert!(
        matches!(error, JobClientError::RemoteFailed { exit: 75, .. }),
        "generic exit 75 was accepted: {error:?}"
    );
}

/// A transport that hides `setsid --wait` from everything it carries.
///
/// The degraded path is reached by a host whose `setsid` predates
/// `--wait` — a `busybox` target, an old `util-linux` — and the whole point is
/// that the client discovers this by *probing* rather than by being told. So
/// the mask goes on the wire, not on a `LaunchSpec` field: the probe runs
/// through it and reaches its own conclusion, and every script that follows is
/// the one a real degraded host would get.
///
/// The shim passes plain `setsid` through, because the degraded launcher still
/// needs it — what it loses is only the ability to wait.
struct NoSetsidWait {
    inner: LocalTransport,
    bin: PathBuf,
}

impl NoSetsidWait {
    fn new(root: &std::path::Path) -> Self {
        let bin = root.join("mask-bin");
        std::fs::create_dir_all(&bin).unwrap();
        // The real one is found now rather than hardcoded: `setsid` is
        // `/usr/bin` on Debian and `/bin` elsewhere, and a shim that cannot
        // find it would degrade the host past what this test means to mask.
        let real = String::from_utf8(
            std::process::Command::new("sh")
                .args(["-c", "command -v setsid"])
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap();
        let real = real.trim().to_owned();
        assert!(!real.is_empty(), "this test needs a real setsid to shadow");

        let shim = bin.join("setsid");
        install_executable(
            &shim,
            format!("#!/bin/sh\ncase \"$1\" in --wait) exit 1;; esac\nexec {real} \"$@\"\n"),
        );
        Self {
            inner: LocalTransport::new(),
            bin,
        }
    }
}

impl Transport for NoSetsidWait {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let masked = format!("PATH={}:$PATH\nexport PATH\n{command}", self.bin.display());
        Box::pin(async move {
            let outcome = self.inner.exec(host, &masked, stdin).await?;
            Ok(outcome)
        })
    }
}

#[tokio::test]
async fn a_host_without_setsid_wait_still_reports_a_real_exit_code() {
    // The degraded launch path has been script-tested and never
    // run. It is the half of the launcher where the supervisor cannot learn an
    // exit status from `wait` and the payload has to record its own, so a bug
    // here does not fail loudly — it reports the wrong exit code, or none, on
    // exactly the hosts nobody develops against.
    let fixture = Fixture::new("no-setsid-wait", 1);
    let transport = NoSetsidWait::new(&fixture.root);

    // The probe reaches its own conclusion through the mask; nothing here told
    // it what to think.
    let capabilities = spacedeck_core::capability::probe(&transport, &fixture.host)
        .await
        .unwrap();
    assert!(
        capabilities.has_setsid && !capabilities.setsid_wait,
        "the mask has to leave `setsid` present and only `--wait` missing, \
         or this test is exercising a different degradation: {capabilities:?}"
    );

    let client = JobClient::new(&transport);

    // The gate is real: a degraded host is refused unless the caller says
    // otherwise, so reaching the degraded launch path at all takes consent.
    assert!(
        matches!(
            client
                .submit(&fixture.host, &request(&["true"]))
                .await
                .unwrap_err(),
            JobClientError::JobsDegraded { .. }
        ),
        "a degraded host took work nobody consented to"
    );

    let id = client
        .submit(&fixture.host, &degraded(&["sh", "-c", "exit 42"]))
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

    // 42 and not 0: a degraded host that reported success for a failed job
    // would be worse than one that refused the work.
    assert_eq!(
        status,
        JobStatus::Exited(42),
        "the payload's own exit record did not reach the client"
    );
    assert_eq!(read(&fixture.job_dir(&id), "payload_exit"), "42");

    // And the slot comes back. The degraded supervisor polls rather than
    // waits, so releasing the lease is a separate code path from the one every
    // other test covers.
    assert_eq!(client.occupancy(&fixture.host).await.unwrap().free(), 1);
}

#[tokio::test]
async fn a_killed_job_on_a_degraded_host_is_not_mistaken_for_a_clean_exit() {
    // The other half of the design, and the reason `payload_exit` is written only on
    // a normal exit: on a degraded host the *absence* of that file is the only
    // thing distinguishing "was killed" from "exited 0". If the payload ever
    // wrote it unconditionally, every cancelled job on an old host would report
    // success.
    let fixture = Fixture::new("degraded-kill", 1);
    let transport = NoSetsidWait::new(&fixture.root);
    let client = JobClient::new(&transport);

    let id = client
        .submit(&fixture.host, &degraded(&["sleep", "60"]))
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

    let outcome = client.cancel(&fixture.host, &id, 3).await.unwrap();
    assert!(
        matches!(outcome, CancelOutcome::Terminated | CancelOutcome::Killed),
        "{outcome:?}"
    );

    let status = await_status(
        &client,
        &fixture.host,
        &id,
        JobStatus::is_terminal,
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(
        status,
        JobStatus::Killed,
        "a cancelled job on a degraded host reported an exit it never made"
    );
    assert_eq!(
        read(&fixture.job_dir(&id), "payload_exit"),
        "",
        "a killed payload must not leave an exit record behind"
    );
    assert_eq!(client.occupancy(&fixture.host).await.unwrap().free(), 1);
}

/// A transport that fails exactly the gang's hostfile write.
///
/// The hostfile is the one exec whose stdin is a list of `addr slots=N` lines,
/// which is what this matches on: matching the command would mean decoding the
/// base64 the script travels as, and the point here is the failure, not
/// the encoding.
struct HostfileFails {
    inner: LocalTransport,
}

impl Transport for HostfileFails {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let is_hostfile = stdin
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
            .is_some_and(|text| {
                !text.trim().is_empty()
                    && text.lines().all(|line| {
                        let mut parts = line.split_whitespace();
                        parts.next().is_some_and(|addr| !addr.is_empty())
                            && parts
                                .next()
                                .is_some_and(|slots| slots.starts_with("slots="))
                            && parts.next().is_none()
                    })
            });
        if is_hostfile {
            return Box::pin(async move {
                Ok(ExecOutcome {
                    exit: Some(1),
                    stdout: String::new(),
                    stderr: "cat: write error: No space left on device".to_owned(),
                    truncated: false,
                })
            });
        }
        self.inner.exec(host, command, stdin)
    }
}

/// A gang whose hostfile cannot be written must not be left running.
///
/// Rank 0's environment already carries `SPACEDECK_HOSTFILE`, so by the time
/// this write happens the client has promised a file to a process that is
/// running. The old code discarded the error: `mpirun --hostfile` then died on
/// a missing path, on the target, and every other rank sat in a rendezvous
/// that would never complete — with the client reporting a launched gang.
#[tokio::test]
async fn a_gang_whose_hostfile_cannot_be_written_is_unwound_rather_than_launched_blind() {
    let mut fixture = Fixture::new("gang-hostfile", 2);
    // A gang needs an address its own peers can dial.
    fixture.host.peer_addr = Some("127.0.0.1".to_owned());
    let transport = HostfileFails {
        inner: LocalTransport::new(),
    };
    let client = JobClient::new(&transport);

    let text = r#"
[manifest]
name = "pair"
kind = "gang"
on = "@all"
workers = 2
placement = "pack"

[job]
command = ["sh", "-c", "sleep 30"]
slots_per_job = 1
"#;
    let plan =
        spacedeck_core::gang::GangPlan::from_manifest(&Manifest::from_toml(text).unwrap()).unwrap();
    let admission = plan
        .admit(&[(fixture.host.clone(), 2)], &|_, _| true)
        .unwrap();

    let error = client
        .launch_gang(
            std::slice::from_ref(&fixture.host),
            &plan,
            &admission,
            "gang-hostfile-test",
            &spacedeck_core::jobs::GangLaunchOptions::default(),
        )
        .await
        .expect_err("a gang launched with no hostfile its rank 0 was told to read");
    assert!(
        format!("{error}").contains("hostfile"),
        "the failure did not say what could not be written: {error}"
    );

    // And the ranks that had started are gone rather than orphaned: nothing on
    // the host is still holding a slot.
    let occupancy = client.occupancy(&fixture.host).await.unwrap();
    assert_eq!(
        occupancy.free(),
        2,
        "the unwind left a rank holding a slot: {occupancy:?}"
    );
}

/// Installed by a child process so this process never holds a writable
/// descriptor on the executable: another thread's `fork` could inherit it,
/// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
/// the real tool instead.
fn install_executable(path: impl AsRef<std::path::Path>, text: impl AsRef<[u8]>) {
    let path = path.as_ref();
    let mut staging = path.as_os_str().to_owned();
    staging.push(".src");
    let staging = std::path::PathBuf::from(staging);
    std::fs::write(&staging, text)
        .unwrap_or_else(|error| panic!("write {}: {error}", staging.display()));
    let installed = std::process::Command::new("/usr/bin/install")
        .args(["-m", "700"])
        .arg(&staging)
        .arg(path)
        .output()
        .unwrap_or_else(|error| panic!("install {}: {error}", path.display()));
    assert!(
        installed.status.success(),
        "install {}: {}",
        path.display(),
        String::from_utf8_lossy(&installed.stderr)
    );
    std::fs::remove_file(&staging)
        .unwrap_or_else(|error| panic!("remove {}: {error}", staging.display()));
}
