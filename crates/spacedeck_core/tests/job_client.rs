//! The client layer, exercised end to end against a real shell.
//!
//! `LocalTransport` runs the same wire command a target would receive, through
//! a real `sh`, so everything below the transport seam is genuine: the probe,
//! the slot leases, the two-session launch, the poller, the cancel path. What
//! is simulated is only the network — which is exactly the split the design
//! asks for, with the live `SPACEDECK_LIVE_HOST` test covering the rest.

#![cfg(all(feature = "system", target_os = "linux"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::time::{Duration, Instant};

use spacedeck_core::inventory::Host;
use spacedeck_core::job::JobStatus;
use spacedeck_core::jobs::{CancelOutcome, JobClient, JobClientError, SubmitRequest};
use spacedeck_core::manifest::{Manifest, RenderedCommand};
use spacedeck_core::transport::LocalTransport;

/// A host whose state root is a scratch directory rather than the real `$HOME`.
struct Fixture {
    host: Host,
    root: PathBuf,
}

impl Fixture {
    fn new(name: &str, slots: u32) -> Self {
        let root =
            std::env::temp_dir().join(format!("spacedeck-client-{}-{name}", std::process::id()));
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
                mac: None,
            },
            root,
        }
    }
}

impl Fixture {
    /// The job directory the recipe wrote, found by walking past the machine-id
    /// component the client derived.
    fn job_dir(&self, id: &spacedeck_core::job::JobId) -> PathBuf {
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

fn request(argv: &[&str]) -> SubmitRequest {
    SubmitRequest {
        command: RenderedCommand::Argv(argv.iter().map(|s| (*s).to_owned()).collect()),
        log_cap_bytes: 0,
        ..SubmitRequest::default()
    }
}

async fn await_terminal(
    client: &JobClient<'_>,
    host: &Host,
    id: &spacedeck_core::job::JobId,
) -> JobStatus {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut last = JobStatus::Launching;
    while Instant::now() < deadline {
        last = client.status(host, id).await.unwrap();
        if last.is_terminal() {
            return last;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    last
}

#[tokio::test]
async fn submit_claims_a_slot_and_the_supervisor_gives_it_back() {
    let fixture = Fixture::new("submit", 2);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    assert_eq!(client.occupancy(&fixture.host).await.unwrap().free(), 2);

    let id = client
        .submit(
            &fixture.host,
            &request(&["sh", "-c", "echo hello; sleep 1; exit 3"]),
        )
        .await
        .unwrap();

    // Occupancy is read from the host, not remembered here — which is the whole
    // point of the lease: a second client sees the same number.
    let occupancy = client.occupancy(&fixture.host).await.unwrap();
    assert_eq!(occupancy.held.len(), 1, "the job did not hold its slot");
    assert_eq!(occupancy.free(), 1);

    assert_eq!(
        await_terminal(&client, &fixture.host, &id).await,
        JobStatus::Exited(3)
    );
    assert_eq!(
        client.occupancy(&fixture.host).await.unwrap().free(),
        2,
        "the supervisor did not release the lease"
    );

    let meta = client.meta(&fixture.host, &id).await.unwrap();
    assert_eq!(meta.job_id, id);
    assert_eq!(meta.host, "sandbox");
    assert_eq!(meta.schema, spacedeck_core::contract::SCHEMA);

    // The field exists so an older client can refuse a newer layout, and
    // nothing read it until now: a record from a contract this client does not
    // speak is refused rather than interpreted with today's meanings.
    let meta_path = fixture.job_dir(&id).join("meta.json");
    let text = std::fs::read_to_string(&meta_path).unwrap();
    std::fs::write(
        &meta_path,
        text.replace(spacedeck_core::contract::SCHEMA, "spacedeck/v99"),
    )
    .unwrap();
    let refused = client.meta(&fixture.host, &id).await;
    assert!(
        matches!(
            refused,
            Err(spacedeck_core::jobs::JobClientError::SchemaMismatch { .. })
        ),
        "{refused:?}"
    );
    std::fs::write(&meta_path, text).unwrap();
    assert_eq!(meta.slots.len(), 1);
    assert!(
        meta.submitted_at.starts_with("20") && meta.submitted_at.ends_with('Z'),
        "{}",
        meta.submitted_at
    );
}

#[tokio::test]
async fn a_full_host_refuses_the_next_job_rather_than_overcommitting() {
    let fixture = Fixture::new("full", 1);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let id = client
        .submit(&fixture.host, &request(&["sleep", "30"]))
        .await
        .unwrap();

    let error = client
        .submit(&fixture.host, &request(&["true"]))
        .await
        .unwrap_err();
    assert!(
        matches!(error, JobClientError::NoCapacity { .. }),
        "{error}"
    );

    // A zero-slot job is a CPU tenant and is admitted anyway: a coordinator
    // that occupies no GPU should not be blocked by a full GPU host.
    let tenant = SubmitRequest {
        slots: 0,
        ..request(&["true"])
    };
    let tenant_id = client.submit(&fixture.host, &tenant).await.unwrap();
    assert_eq!(
        await_terminal(&client, &fixture.host, &tenant_id).await,
        JobStatus::Exited(0)
    );

    assert_eq!(
        client.cancel(&fixture.host, &id, 3).await.unwrap(),
        CancelOutcome::Terminated
    );
    assert_eq!(
        await_terminal(&client, &fixture.host, &id).await,
        JobStatus::Killed
    );
}

#[tokio::test]
async fn a_log_is_read_by_offset_and_never_split_mid_character() {
    let fixture = Fixture::new("logs", 1);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    // Four bytes of ASCII then a three-byte character, so a read capped at six
    // bytes lands inside it.
    let id = client
        .submit(
            &fixture.host,
            &request(&["sh", "-c", "printf 'abcd✓ef'; printf 'x' >&2"]),
        )
        .await
        .unwrap();
    await_terminal(&client, &fixture.host, &id).await;

    let first = client.log(&fixture.host, &id, false, 0, 6).await.unwrap();
    assert_eq!(first.text(), "abcd", "a partial character was returned");
    assert_eq!(
        first.next_offset, 4,
        "held-back bytes must not count as consumed"
    );
    assert_eq!(first.generation, 0);
    assert_eq!(first.size, 9);

    let second = client
        .log(&fixture.host, &id, false, first.next_offset, 1024)
        .await
        .unwrap();
    assert_eq!(second.text(), "✓ef");
    assert_eq!(second.next_offset, 9);

    let stderr = client.log(&fixture.host, &id, true, 0, 1024).await.unwrap();
    assert_eq!(stderr.text(), "x");
}

#[tokio::test]
async fn a_manifest_expands_and_every_job_carries_its_own_axes() {
    let fixture = Fixture::new("manifest", 4);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "demo"
on = "sandbox"

[matrix]
seed = [0, 1]

[job]
command = ["sh", "-c", "echo seed={seed}; echo 'result: done-{seed}'"]
tag = "s{seed}"
"#,
    )
    .unwrap();

    let planned = manifest.expand(256).unwrap();
    assert_eq!(planned.len(), 2);

    let mut ids = Vec::new();
    for job in &planned {
        // Placement supplies `{host}`, minting supplies `{job_id}`, so a job is
        // rendered here rather than at expansion.
        let rendered = job
            .render(&manifest, "sd-pending", &fixture.host.name)
            .unwrap();
        let id = client
            .submit(
                &fixture.host,
                &SubmitRequest {
                    command: rendered.command,
                    tag: rendered.tag,
                    manifest_id: Some("demo".to_owned()),
                    axes: job.axes.clone(),
                    slots: job.slots,
                    log_cap_bytes: 0,
                    ..SubmitRequest::default()
                },
            )
            .await
            .unwrap();
        ids.push(id);
    }

    for (index, id) in ids.iter().enumerate() {
        assert_eq!(
            await_terminal(&client, &fixture.host, id).await,
            JobStatus::Exited(0)
        );
        let meta = client.meta(&fixture.host, id).await.unwrap();
        assert_eq!(meta.tag.as_deref(), Some(format!("s{index}").as_str()));
        assert_eq!(meta.axes["seed"], index.to_string());
        assert_eq!(meta.manifest_id.as_deref(), Some("demo"));
        let log = client.log(&fixture.host, id, false, 0, 4096).await.unwrap();
        assert!(
            log.text().contains(&format!("seed={index}")),
            "{}",
            log.text()
        );
    }
}

#[tokio::test]
async fn one_poll_covers_every_job_on_a_host() {
    // O(hosts), not O(jobs): the whole reason the active index exists.
    let fixture = Fixture::new("poll", 4);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(
            client
                .submit(&fixture.host, &request(&["sleep", "30"]))
                .await
                .unwrap(),
        );
    }

    let report = client.poll(&fixture.host, &[]).await.unwrap();
    assert_eq!(report.jobs.len(), 3);
    assert!(!report.boot_id.is_empty(), "the poll reported no boot id");
    for id in &ids {
        let observation = report.jobs.iter().find(|j| &j.id == id).unwrap();
        assert!(
            observation.supervisor_alive,
            "the supervisor is not visible"
        );
    }

    for id in &ids {
        client.cancel(&fixture.host, id, 3).await.unwrap();
    }
    for id in &ids {
        assert_eq!(
            await_terminal(&client, &fixture.host, id).await,
            JobStatus::Killed
        );
    }
}

#[tokio::test]
async fn an_unreachable_host_is_an_error_and_not_a_lost_job() {
    let fixture = Fixture::new("unreachable", 1);
    let transport = LocalTransport::new().with_unreachable("sandbox");
    let client = JobClient::new(&transport);

    let error = client
        .submit(&fixture.host, &request(&["true"]))
        .await
        .unwrap_err();
    assert!(matches!(error, JobClientError::Transport(_)), "{error}");
}

/// Collects drain events so a test can assert on the sequence rather than only
/// on the final report.
#[derive(Default)]
struct Recorder {
    placed: std::sync::Mutex<Vec<String>>,
    finished: std::sync::Mutex<Vec<String>>,
}

impl spacedeck_core::schedule::DrainObserver for Recorder {
    fn placed(&self, outcome: &spacedeck_core::schedule::JobOutcome) {
        self.placed
            .lock()
            .unwrap()
            .push(outcome.tag.clone().unwrap_or_default());
    }

    fn finished(&self, outcome: &spacedeck_core::schedule::JobOutcome) {
        self.finished
            .lock()
            .unwrap()
            .push(outcome.tag.clone().unwrap_or_default());
    }
}

#[tokio::test]
async fn draining_a_matrix_runs_every_point_and_respects_the_parallelism_cap() {
    use spacedeck_core::schedule::{drain, DrainOptions};

    let fixture = Fixture::new("drain", 2);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "sweep"
on = "sandbox"

[matrix]
seed = [0, 1, 2, 3]

[job]
command = ["sh", "-c", "sleep 0.3; echo 'result: {seed}'"]
tag = "s{seed}"
"#,
    )
    .unwrap();
    let planned = manifest.expand(256).unwrap();

    let recorder = Recorder::default();
    let options = DrainOptions {
        // Two slots on one host, so the cap is the host's, not this number.
        max_parallel: 8,
        log_cap_bytes: 0,
        poll_interval: Duration::from_millis(100),
        ..DrainOptions::default()
    };
    let hosts = vec![fixture.host.clone()];
    let report = drain(&client, &hosts, &manifest, &planned, &options, &recorder)
        .await
        .unwrap();

    assert_eq!(report.finished.len(), 4, "{:?}", report.unplaced);
    assert_eq!(report.succeeded(), 4);
    assert!(report.running.is_empty());
    assert!(report.unplaced.is_empty(), "{:?}", report.unplaced);

    let mut placed = recorder.placed.lock().unwrap().clone();
    placed.sort();
    assert_eq!(placed, vec!["s0", "s1", "s2", "s3"]);
    assert_eq!(recorder.finished.lock().unwrap().len(), 4);

    // Every lease is back: the drain left the fleet as it found it.
    assert_eq!(client.occupancy(&fixture.host).await.unwrap().free(), 2);
}

#[tokio::test]
async fn every_drained_job_renders_its_own_id_and_not_a_placeholder() {
    use spacedeck_core::schedule::{drain, DrainOptions};

    // `{job_id}` is a documented template built-in, and the reason it exists is
    // collision-free artifact paths. The drain loop used to render it against
    // the literal `"sd-pending"`, because the real id was not minted until
    // `submit` — so every job in a sweep resolved it to the same string, and a
    // manifest following the documented idiom had all of its jobs write over
    // one another. Nothing failed; the outputs were simply one job's.
    //
    // The manifest below sets no tag either, which exercises the second half of
    // the same defect: with no tag, `{tag}` falls back to `{job_id}`.
    let fixture = Fixture::new("jobid", 4);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "ids"
on = "sandbox"

[matrix]
seed = [0, 1, 2]

[job]
command = ["sh", "-c", "echo id={job_id} tag={tag}"]
"#,
    )
    .unwrap();
    let planned = manifest.expand(256).unwrap();

    let recorder = Recorder::default();
    let options = DrainOptions {
        max_parallel: 8,
        log_cap_bytes: 0,
        poll_interval: Duration::from_millis(100),
        ..DrainOptions::default()
    };
    let hosts = vec![fixture.host.clone()];
    let report = drain(&client, &hosts, &manifest, &planned, &options, &recorder)
        .await
        .unwrap();
    assert_eq!(report.finished.len(), 3, "{:?}", report.unplaced);

    for outcome in &report.finished {
        let slice = client
            .log(&fixture.host, &outcome.id, false, 0, 4096)
            .await
            .unwrap();
        let text = slice.text().trim().to_owned();
        assert_eq!(
            text,
            format!("id={} tag={}", outcome.id, outcome.id),
            "the job rendered an id that is not its own"
        );
    }

    // Distinctness is the property the artifact-path idiom actually depends on,
    // and it is worth asserting separately: three jobs agreeing on one id would
    // satisfy every check above if the ids were also what was launched.
    let mut ids: Vec<String> = report.finished.iter().map(|o| o.id.to_string()).collect();
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 3, "two jobs shared an id");
}

#[tokio::test]
async fn one_poll_carries_every_label_so_listing_costs_no_extra_round_trips() {
    // The property is that a host costs the same whatever it is running,
    // and the poll script honours it — but `jobs` then read every job's
    // `meta.json` to fill the label column, which is one round trip per job.
    // Sixteen jobs on a *loopback* host measured 1.10 s against a 0.15 s
    // baseline; on a real link it is a round trip each, forever.
    let fixture = Fixture::new("tags", 8);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let mut expected = Vec::new();
    for n in 0..4 {
        let tag = format!("point-{n}");
        let request = SubmitRequest {
            command: RenderedCommand::Argv(vec!["true".to_owned()]),
            tag: Some(tag.clone()),
            slots: 1,
            log_cap_bytes: 0,
            ..SubmitRequest::default()
        };
        let id = client.submit(&fixture.host, &request).await.unwrap();
        expected.push((id, tag));
    }

    // One poll. Not one per job.
    let report = client
        .poll_scoped(&fixture.host, &[], spacedeck_core::launch::PollScope::All)
        .await
        .unwrap();

    for (id, tag) in &expected {
        let observation = report
            .jobs
            .iter()
            .find(|j| &j.id == id)
            .expect("the job is in the poll");
        assert_eq!(
            observation.tag.as_deref(),
            Some(tag.as_str()),
            "the poll did not carry the label"
        );
    }

    // A job with no label reports none rather than an empty string, so a caller
    // can tell "unlabelled" from "labelled with nothing".
    let plain = client
        .submit(
            &fixture.host,
            &SubmitRequest {
                command: RenderedCommand::Argv(vec!["true".to_owned()]),
                slots: 1,
                log_cap_bytes: 0,
                ..SubmitRequest::default()
            },
        )
        .await
        .unwrap();
    let report = client
        .poll_scoped(&fixture.host, &[], spacedeck_core::launch::PollScope::All)
        .await
        .unwrap();
    let observation = report.jobs.iter().find(|j| j.id == plain).unwrap();
    assert_eq!(observation.tag, None);
}

#[tokio::test]
async fn zero_slot_jobs_are_capped_because_nothing_else_counts_them() {
    // `slots_per_job = 0` is how a coordinator, an orchestrator or anything
    // that uses a machine without occupying a card is expressed. Such a job
    // takes no lease, so the `mkdir` mutex that stops capacity being
    // double-booked never sees it, and the CLI spec says plainly that it is "otherwise
    // unbounded". `limits.max_tenants` is the answer, and it was parsed,
    // defaulted, and read by nothing — so a fleet could take any number.
    let fixture = Fixture::new("tenants", 1);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let tenant = || SubmitRequest {
        command: RenderedCommand::Argv(vec![
            "sh".to_owned(),
            "-c".to_owned(),
            "sleep 5".to_owned(),
        ]),
        slots: 0,
        log_cap_bytes: 0,
        max_tenants: Some(2),
        ..SubmitRequest::default()
    };

    // The host has one slot, and these take none of it.
    client.submit(&fixture.host, &tenant()).await.unwrap();
    client.submit(&fixture.host, &tenant()).await.unwrap();

    let error = client
        .submit(&fixture.host, &tenant())
        .await
        .expect_err("a third tenant must be refused");
    assert!(
        matches!(
            error,
            JobClientError::TooManyTenants {
                cap: 2,
                running: 2,
                ..
            }
        ),
        "{error}"
    );

    // A job that *does* take a slot is bounded by the lease instead, so the
    // tenant cap has nothing to say about it. One slot, so it fits.
    client
        .submit(
            &fixture.host,
            &SubmitRequest {
                command: RenderedCommand::Argv(vec!["true".to_owned()]),
                slots: 1,
                log_cap_bytes: 0,
                max_tenants: Some(2),
                ..SubmitRequest::default()
            },
        )
        .await
        .expect("a slot-taking job is not a tenant");

    // And with no cap configured, nothing is refused — which is what a caller
    // holding no configuration should get rather than a guessed number.
    client
        .submit(
            &fixture.host,
            &SubmitRequest {
                max_tenants: None,
                ..tenant()
            },
        )
        .await
        .expect("no cap means no cap");
}

#[tokio::test]
async fn a_drain_never_exceeds_a_host_s_capacity() {
    use spacedeck_core::schedule::{drain, DrainOptions, SilentObserver};

    // One slot, four jobs: the queue must serialise rather than overcommit.
    let fixture = Fixture::new("serial", 1);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "serial"
on = "sandbox"

[matrix]
seed = [0, 1, 2]

[job]
command = ["sh", "-c", "test ! -e $SD_MARK && touch $SD_MARK && sleep 0.4 && rm $SD_MARK"]
tag = "s{seed}"

[job.env]
SD_MARK = "{host}-overlap-marker"
"#,
    )
    .unwrap();
    let planned = manifest.expand(256).unwrap();

    let options = DrainOptions {
        max_parallel: 8,
        log_cap_bytes: 0,
        poll_interval: Duration::from_millis(100),
        ..DrainOptions::default()
    };
    let hosts = vec![fixture.host.clone()];
    let report = drain(
        &client,
        &hosts,
        &manifest,
        &planned,
        &options,
        &SilentObserver,
    )
    .await
    .unwrap();

    // The marker file is the assertion: any two jobs running at once would
    // find it present and exit non-zero.
    assert_eq!(report.finished.len(), 3);
    assert_eq!(
        report.succeeded(),
        3,
        "two jobs overlapped on a one-slot host: {:?}",
        report.finished
    );
}

#[tokio::test]
async fn max_parallel_is_the_number_of_jobs_that_actually_run() {
    use spacedeck_core::schedule::{drain, DrainOptions, SilentObserver};

    // Regression: `in_flight` grows on each placement, so a loop that also
    // counted a local `placed` halved the cap — max_parallel = 4 ran two.
    let fixture = Fixture::new("parallel", 4);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "par"
on = "sandbox"
[matrix]
seed = [0, 1, 2, 3]
[job]
command = ["sleep", "5"]
tag = "s{seed}"
"#,
    )
    .unwrap();
    let planned = manifest.expand(256).unwrap();

    let options = DrainOptions {
        max_parallel: 4,
        log_cap_bytes: 0,
        poll_interval: Duration::from_millis(100),
        max_placements: Some(4),
        wait_for_completion: false,
        ..DrainOptions::default()
    };
    let hosts = vec![fixture.host.clone()];
    let report = drain(
        &client,
        &hosts,
        &manifest,
        &planned,
        &options,
        &SilentObserver,
    )
    .await
    .unwrap();

    assert_eq!(
        report.running.len(),
        4,
        "four slots and a cap of four placed {} job(s)",
        report.running.len()
    );

    for job in &report.running {
        client.cancel(&fixture.host, &job.id, 3).await.unwrap();
    }
}
