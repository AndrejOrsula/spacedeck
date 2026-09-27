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
                local: false,
                peer_addr: None,
                tags: Vec::new(),
                gpus: 0,
                slots,
                slots_explicit: true,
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

    /// Whether any job directory for `id` is still on disk.
    fn job_dir_exists(&self, id: &spacedeck_core::job::JobId) -> bool {
        std::fs::read_dir(&self.root)
            .unwrap()
            .flatten()
            .any(|e| e.path().join("jobs").join(id.to_string()).exists())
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
async fn one_listing_answers_for_every_face() {
    // Four faces built this answer four times, and two of them had already
    // diverged: the CLI dropped jobs that had reached a terminal state and
    // sorted by id, the HTTP route did neither, the cockpit paid a `meta.json`
    // read per job for a label the poll line carries, and the MCP tool asked
    // the hosts one at a time. What this pins is the reconciled behaviour they
    // all get now — the part a face could quietly drift from again.
    use spacedeck_core::launch::PollScope;
    use spacedeck_core::listing::{list_jobs, Retention};

    let fixture = Fixture::new("listing", 4);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    let hosts = [fixture.host.clone()];

    let long = client
        .submit(&fixture.host, &request(&["sh", "-c", "sleep 30"]))
        .await
        .unwrap();
    let short = client
        .submit(&fixture.host, &request(&["sh", "-c", "exit 0"]))
        .await
        .unwrap();
    assert_eq!(
        await_terminal(&client, &fixture.host, &short).await,
        JobStatus::Exited(0)
    );

    // Active means what is running. A job that exited a moment before the poll
    // is still in the index and is not.
    let active = list_jobs(&client, &hosts, PollScope::Active, 4, Retention::Skip).await;
    let ids: Vec<String> = active.rows.iter().map(|r| r.job_id.to_string()).collect();
    assert!(ids.contains(&long.to_string()), "{ids:?}");
    assert!(
        !ids.contains(&short.to_string()),
        "a finished job is not active: {ids:?}"
    );
    assert_eq!(active.unreachable, 0);

    // All means the directories, finished ones included.
    let all = list_jobs(&client, &hosts, PollScope::All, 4, Retention::Skip).await;
    let ids: Vec<String> = all.rows.iter().map(|r| r.job_id.to_string()).collect();
    assert!(
        ids.contains(&long.to_string()) && ids.contains(&short.to_string()),
        "{ids:?}"
    );

    // Sorted by id, which is a ULID and therefore by age. Two faces sorted and
    // two did not, so one fleet answered in two orders.
    let mut sorted = all.rows.clone();
    sorted.sort_by(|a, b| a.job_id.cmp(&b.job_id));
    assert_eq!(all.rows, sorted, "the listing is not in id order");

    // Every field comes off the poll line, not from a per-job `meta.json` read:
    // this request carries no label, and the row says so without a round trip.
    let row = all.rows.iter().find(|r| r.job_id == long).unwrap();
    assert_eq!(row.host, "sandbox");
    assert_eq!(row.tag, None);
    assert_eq!(row.manifest_id, None);

    // An unreachable host is counted rather than silently dropped, or a fleet
    // with nine machines down answers with a short list that looks complete.
    let mut absent = fixture.host.clone();
    absent.name = "gone".to_owned();
    absent.state_root = Some("/nonexistent/spacedeck-listing".to_owned());
    let mixed = list_jobs(
        &client,
        &[fixture.host.clone(), absent],
        PollScope::Active,
        4,
        Retention::Skip,
    )
    .await;
    assert!(mixed.rows.iter().all(|r| r.host == "sandbox"));

    let _ = client.cancel(&fixture.host, &long, 1).await;
}

#[tokio::test]
async fn a_half_written_record_is_not_a_missing_job() {
    // U2. `meta.json` is written through `.tmp` plus `mv` so a reader cannot
    // catch it half-written, but a truncated file on disk -- a full disk, a
    // crash under an older client -- surfaced as `NoSuchJob`: a live job
    // reported as gone, which is worse than an error because the operator acts
    // on it.
    let fixture = Fixture::new("corrupt-meta", 1);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let id = client
        .submit(&fixture.host, &request(&["sh", "-c", "exit 0"]))
        .await
        .unwrap();
    assert_eq!(
        await_terminal(&client, &fixture.host, &id).await,
        JobStatus::Exited(0)
    );
    let meta_path = fixture.job_dir(&id).join("meta.json");
    let whole = std::fs::read_to_string(&meta_path).unwrap();
    assert!(client.meta(&fixture.host, &id).await.is_ok());

    // Half of it, which is what a partial write leaves behind.
    std::fs::write(&meta_path, &whole[..whole.len() / 2]).unwrap();
    match client.meta(&fixture.host, &id).await {
        Err(JobClientError::CorruptMetadata { id: reported, .. }) => {
            assert_eq!(reported, id.to_string());
        }
        other => panic!("a record that exists and does not parse is not a missing job: {other:?}"),
    }

    // And nothing there is still nothing there.
    std::fs::remove_file(&meta_path).unwrap();
    assert!(matches!(
        client.meta(&fixture.host, &id).await,
        Err(JobClientError::NoSuchJob { .. })
    ));
}

#[tokio::test]
async fn the_listing_collects_what_the_retention_window_has_released() {
    // S3's other half. The sweep used to run only when somebody typed
    // `sd job list`, so an operator driving the fleet from the cockpit or
    // through an agent collected nothing — and every job directory holds the
    // mode-0600 `env` file whose life at rest the retention window is what
    // bounds. It now travels with the listing every face calls, and this is
    // the test that it actually deletes something.
    use spacedeck_core::launch::PollScope;
    use spacedeck_core::listing::{list_jobs, Retention};

    let fixture = Fixture::new("retention", 2);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    let hosts = [fixture.host.clone()];

    let old = client
        .submit(&fixture.host, &request(&["sh", "-c", "exit 0"]))
        .await
        .unwrap();
    let recent = client
        .submit(&fixture.host, &request(&["sh", "-c", "exit 0"]))
        .await
        .unwrap();
    assert_eq!(
        await_terminal(&client, &fixture.host, &old).await,
        JobStatus::Exited(0)
    );
    assert_eq!(
        await_terminal(&client, &fixture.host, &recent).await,
        JobStatus::Exited(0)
    );

    // Age is the `ended` file's mtime, which is what the sweep's `find` reads.
    // Backdated through the shell for the same reason the rest of this file
    // runs through one: the recipe under test is shell, and the fixture is a
    // real directory.
    let old_dir = fixture.job_dir(&old);
    let status = std::process::Command::new("touch")
        .arg("-d")
        .arg("10 days ago")
        .arg(old_dir.join("ended"))
        .status()
        .unwrap();
    assert!(status.success(), "the fixture could not be aged");

    // Retention off sweeps nothing, whatever the ages are.
    let untouched = list_jobs(&client, &hosts, PollScope::All, 4, Retention::Days(0)).await;
    assert!(untouched.prune_failed.is_empty());
    assert!(
        old_dir.is_dir(),
        "`days = 0` is retention off, not delete all"
    );

    let swept = list_jobs(&client, &hosts, PollScope::All, 4, Retention::Days(1)).await;
    assert!(swept.prune_failed.is_empty(), "{:?}", swept.prune_failed);
    assert!(
        !old_dir.is_dir(),
        "a job that ended ten days ago is past a one-day window"
    );
    assert!(
        fixture.job_dir(&recent).is_dir(),
        "a job that ended a moment ago is not"
    );
    // And the answer no longer mentions what it just deleted.
    let ids: Vec<String> = swept.rows.iter().map(|r| r.job_id.to_string()).collect();
    assert!(!ids.contains(&old.to_string()), "{ids:?}");
    assert!(ids.contains(&recent.to_string()), "{ids:?}");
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

    // One slot, three jobs: the queue must serialise rather than overcommit.
    let fixture = Fixture::new("serial", 1);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);

    let marker = fixture.root.join("overlap-marker");
    let manifest = Manifest::from_toml(&format!(
        r#"
[manifest]
name = "serial"
on = "sandbox"

[matrix]
seed = [0, 1, 2]

[job]
command = ["sh", "-c", 'mkdir -- "$SD_MARK" && sleep 0.4 && rmdir -- "$SD_MARK"']
tag = "s{{seed}}"

[job.env]
SD_MARK = {marker:?}
"#,
        marker = marker.to_string_lossy(),
    ))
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

    // The marker belongs to this fixture, not the test process working
    // directory. Atomic directory creation detects overlap without a separate
    // exists/check race, and unrelated concurrent test runs cannot interfere.
    assert_eq!(report.finished.len(), 3, "incomplete drain: {report:?}");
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

/// Two scratch hosts with distinct names and distinct state roots.
///
/// `LocalTransport` marks a host unreachable by inventory name, so the pair is
/// what lets one test see a job on a host and then lose the host.
fn named_pair(prefix: &str) -> (Fixture, Fixture) {
    let mut alpha = Fixture::new(&format!("{prefix}-alpha"), 4);
    "alpha".clone_into(&mut alpha.host.name);
    "alpha".clone_into(&mut alpha.host.addr);
    let mut beta = Fixture::new(&format!("{prefix}-beta"), 4);
    "beta".clone_into(&mut beta.host.name);
    "beta".clone_into(&mut beta.host.addr);
    (alpha, beta)
}

const RESUME_MANIFEST: &str = r#"
[manifest]
name = "resume-gap"
on = "alpha,beta"

[matrix]
seed = [0, 1]

[job]
command = ["true"]
tag = "s{seed}"
"#;

/// Places matrix point `seed` of [`RESUME_MANIFEST`] on `host` and waits for it.
async fn place_point(
    client: &JobClient<'_>,
    host: &Host,
    seed: &str,
) -> spacedeck_core::job::JobId {
    let id = client
        .submit(
            host,
            &SubmitRequest {
                command: RenderedCommand::Argv(vec!["true".to_owned()]),
                manifest_id: Some("resume-gap".to_owned()),
                axes: std::iter::once(("seed".to_owned(), seed.to_owned())).collect(),
                log_cap_bytes: 0,
                ..SubmitRequest::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        await_terminal(client, host, &id).await,
        JobStatus::Exited(0)
    );
    id
}

/// A matrix point on a host that cannot be read is not a point left to place.
/// The lenient read counted it as remaining, and a resume would have
/// launched it again beside itself.
#[tokio::test]
async fn a_resume_refuses_while_a_host_holding_a_launched_point_is_unreachable() {
    use spacedeck_core::schedule::{find_resumption, ResumeError};

    let (alpha, beta) = named_pair("resume-unreachable");
    let hosts = vec![alpha.host.clone(), beta.host.clone()];
    {
        let transport = LocalTransport::new();
        let client = JobClient::new(&transport);
        client
            .store_manifest(&alpha.host, "resume-gap", RESUME_MANIFEST)
            .await
            .unwrap();
        place_point(&client, &beta.host, "0").await;
    }

    let transport = LocalTransport::new().with_unreachable("beta");
    let client = JobClient::new(&transport);
    let pool = hosts.clone();
    let result = find_resumption(
        &client,
        &hosts,
        "resume-gap",
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(pool.clone()),
        4,
        None,
    )
    .await;
    match result {
        Err(ResumeError::Unreachable { hosts, .. }) => assert_eq!(hosts, vec!["beta".to_owned()]),
        other => panic!("expected unreachable, got {other:?}"),
    }
}

/// Places a job that stays running, labelled with `manifest`, on `host`.
async fn place_running(
    client: &JobClient<'_>,
    host: &Host,
    manifest: &str,
) -> spacedeck_core::job::JobId {
    client
        .submit(
            host,
            &SubmitRequest {
                command: RenderedCommand::Argv(vec!["sleep".to_owned(), "30".to_owned()]),
                manifest_id: Some(manifest.to_owned()),
                log_cap_bytes: 0,
                ..SubmitRequest::default()
            },
        )
        .await
        .unwrap()
}

/// The only host running a manifest is down: nothing to target, and the host is
/// named rather than read as "nothing to cancel".
#[tokio::test]
async fn a_manifest_cancel_whose_only_host_is_unreachable_names_that_host() {
    use spacedeck_core::jobs::{resolve_cancel, CancelSelector};

    let (alpha, beta) = named_pair("cancel-only-host");
    let reachable = LocalTransport::new();
    let live = JobClient::new(&reachable);
    let id = place_running(&live, &alpha.host, "sweep").await;

    let hosts = vec![alpha.host.clone(), beta.host.clone()];
    let transport = LocalTransport::new().with_unreachable("alpha");
    let client = JobClient::new(&transport);
    let resolution = resolve_cancel(
        &client,
        &hosts,
        &CancelSelector::Manifest("sweep".to_owned()),
        4,
    )
    .await;
    assert!(resolution.targets.is_empty(), "{resolution:?}");
    assert!(resolution.is_incomplete());
    assert_eq!(resolution.unreachable_hosts(), vec!["alpha".to_owned()]);
    assert!(matches!(
        resolution.unreachable[0].1,
        JobClientError::Transport(_)
    ));

    live.cancel(&alpha.host, &id, 3).await.unwrap();
}

/// One host of two is down: what answered is targeted, and the other is named.
#[tokio::test]
async fn a_cancel_over_two_hosts_targets_what_answered_and_names_the_rest() {
    use spacedeck_core::jobs::{resolve_cancel, CancelSelector};

    let (alpha, beta) = named_pair("cancel-two-hosts");
    let reachable = LocalTransport::new();
    let live = JobClient::new(&reachable);
    let on_alpha = place_running(&live, &alpha.host, "sweep").await;
    let on_beta = place_running(&live, &beta.host, "sweep").await;

    // Given out of order, answered in order.
    let hosts = vec![beta.host.clone(), alpha.host.clone()];
    let transport = LocalTransport::new().with_unreachable("beta");
    let client = JobClient::new(&transport);
    let resolution = resolve_cancel(
        &client,
        &hosts,
        &CancelSelector::Manifest("sweep".to_owned()),
        4,
    )
    .await;
    let targets: Vec<(String, _)> = resolution
        .targets
        .iter()
        .map(|(host, id)| (host.name.clone(), id.clone()))
        .collect();
    assert_eq!(targets, vec![("alpha".to_owned(), on_alpha.clone())]);
    assert_eq!(resolution.unreachable_hosts(), vec!["beta".to_owned()]);

    live.cancel(&alpha.host, &on_alpha, 3).await.unwrap();
    live.cancel(&beta.host, &on_beta, 3).await.unwrap();
}

/// A job id found on a host that answered is the whole answer; one found
/// nowhere, with a host down, names the host that might have it.
#[tokio::test]
async fn a_job_id_cancel_is_found_past_an_unreachable_host_or_names_it() {
    use spacedeck_core::jobs::{resolve_cancel, CancelSelector};

    let (alpha, beta) = named_pair("cancel-job-id");
    let reachable = LocalTransport::new();
    let live = JobClient::new(&reachable);
    let id = place_point(&live, &alpha.host, "0").await;

    let hosts = vec![alpha.host.clone(), beta.host.clone()];
    let transport = LocalTransport::new().with_unreachable("beta");
    let client = JobClient::new(&transport);

    let found = resolve_cancel(&client, &hosts, &CancelSelector::Job(id.clone()), 4).await;
    assert_eq!(found.targets.len(), 1, "{found:?}");
    assert_eq!(found.targets[0].0.name, "alpha");
    assert_eq!(found.targets[0].1, id);
    assert!(!found.is_incomplete(), "{found:?}");

    let elsewhere = spacedeck_core::job::JobId::mint();
    let missing = resolve_cancel(&client, &hosts, &CancelSelector::Job(elsewhere), 4).await;
    assert!(missing.targets.is_empty(), "{missing:?}");
    assert_eq!(missing.unreachable_hosts(), vec!["beta".to_owned()]);
}

/// A stored manifest that is only on a host that did not answer is not "not
/// stored": the fleet was not fully asked.
#[tokio::test]
async fn a_resume_whose_manifest_is_only_on_an_unreachable_host_is_unreachable() {
    use spacedeck_core::contract::ErrorCode;
    use spacedeck_core::schedule::{find_resumption, ResumeError};

    let (alpha, beta) = named_pair("resume-manifest-away");
    let hosts = vec![alpha.host.clone(), beta.host.clone()];
    {
        let transport = LocalTransport::new();
        let client = JobClient::new(&transport);
        client
            .store_manifest(&beta.host, "resume-gap", RESUME_MANIFEST)
            .await
            .unwrap();
    }

    let transport = LocalTransport::new().with_unreachable("beta");
    let client = JobClient::new(&transport);
    let pool = hosts.clone();
    let error = find_resumption(
        &client,
        &hosts,
        "resume-gap",
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(pool.clone()),
        4,
        None,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&error, ResumeError::Unreachable { hosts, .. } if hosts == &["beta".to_owned()]),
        "{error:?}"
    );
    assert_eq!(ErrorCode::from(&error), ErrorCode::Unreachable);
    assert_eq!(error.host(), Some("beta"));
    assert_eq!(error.retryable(), Some(true));
}

/// Delegates to [`LocalTransport`], removing one job's directory just before
/// its `meta.json` is read — the retention sweep landing between a poll and
/// the read that follows it.
struct PruneOnMetaRead {
    inner: LocalTransport,
    job_dir: PathBuf,
    marker: String,
}

impl spacedeck_core::transport::Transport for PruneOnMetaRead {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> spacedeck_core::transport::BoxFuture<
        'a,
        Result<spacedeck_core::transport::ExecOutcome, spacedeck_core::transport::TransportError>,
    > {
        // The wire carries the script base64-encoded in an environment
        // assignment, so the script is decoded to see what is being read.
        let reads_meta = command
            .split_whitespace()
            .filter_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
            .any(|encoded| {
                use base64::Engine as _;
                base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .ok()
                    .and_then(|bytes| String::from_utf8(bytes).ok())
                    .is_some_and(|script| script.contains(&format!("{}/meta.json", self.marker)))
            });
        if reads_meta {
            let _ = std::fs::remove_dir_all(&self.job_dir);
        }
        self.inner.exec(host, command, stdin)
    }
}

/// A job directory the retention sweep removed between the poll and its
/// metadata read is definitively gone, and does not block a resume.
#[tokio::test]
async fn a_job_pruned_mid_read_does_not_block_resume() {
    use spacedeck_core::schedule::find_resumption;

    let (alpha, beta) = named_pair("resume-pruned");
    let hosts = vec![alpha.host.clone(), beta.host.clone()];
    let reachable = LocalTransport::new();
    let live = JobClient::new(&reachable);
    live.store_manifest(&alpha.host, "resume-gap", RESUME_MANIFEST)
        .await
        .unwrap();
    let kept = place_point(&live, &alpha.host, "0").await;
    let pruned = place_point(&live, &beta.host, "1").await;
    let limits = spacedeck_core::inventory::Limits::default();
    let pool = hosts.clone();

    // Gone between the poll and the read: skipped, and its point is left.
    let transport = PruneOnMetaRead {
        inner: LocalTransport::new(),
        job_dir: beta.job_dir(&pruned),
        marker: pruned.to_string(),
    };
    let client = JobClient::new(&transport);
    let found = find_resumption(
        &client,
        &hosts,
        "resume-gap",
        None,
        &limits,
        &|_| Ok(pool.clone()),
        4,
        None,
    )
    .await
    .unwrap();
    assert!(!beta.job_dir_exists(&pruned), "the prune did not run");
    let existing: Vec<_> = found
        .existing
        .iter()
        .map(|(_, meta, _)| meta.job_id.clone())
        .collect();
    assert_eq!(existing, vec![kept]);
    assert_eq!(found.remaining.len(), 1);
    assert_eq!(found.remaining[0].axes["seed"], "1");
}

/// Makes a launched job's directory look like a launch interrupted before its
/// metadata was published: no `meta.json`, and so no `manifest` file either,
/// which the recipe writes after it.
fn strip_to_half_launched(fixture: &Fixture, id: &spacedeck_core::job::JobId) -> Vec<u8> {
    let dir = fixture.job_dir(id);
    let record = std::fs::read(dir.join("meta.json")).unwrap();
    std::fs::remove_file(dir.join("meta.json")).unwrap();
    std::fs::remove_file(dir.join("manifest")).unwrap();
    record
}

/// A directory still there without its metadata, whose manifest is unknown,
/// may be a point of this manifest that is running: the resume refuses. The
/// host answered, though, so the refusal is an unreadable record naming the
/// directory, not `unreachable`.
#[tokio::test]
async fn a_half_launched_record_of_unknown_manifest_is_unreadable_not_unreachable() {
    use spacedeck_core::contract::ErrorCode;
    use spacedeck_core::schedule::{find_resumption, ResumeError};

    let (alpha, beta) = named_pair("resume-half-launched");
    let hosts = vec![alpha.host.clone(), beta.host.clone()];
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    client
        .store_manifest(&alpha.host, "resume-gap", RESUME_MANIFEST)
        .await
        .unwrap();
    let running = place_running(&client, &beta.host, "resume-gap").await;
    let record = strip_to_half_launched(&beta, &running);

    let pool = hosts.clone();
    let error = find_resumption(
        &client,
        &hosts,
        "resume-gap",
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(pool.clone()),
        4,
        None,
    )
    .await
    .unwrap_err();
    match &error {
        ResumeError::UnreadableRecord { records, .. } => {
            assert_eq!(records.len(), 1, "{records:?}");
            assert_eq!(records[0].host, "beta");
            assert_eq!(records[0].job_id, running);
            assert!(
                matches!(records[0].error, JobClientError::NoSuchJob { .. }),
                "{:?}",
                records[0].error
            );
            assert_eq!(
                PathBuf::from(&records[0].path),
                beta.job_dir(&running),
                "the path an operator is sent to"
            );
        }
        other => panic!("expected an unreadable record, got {other:?}"),
    }
    assert_eq!(ErrorCode::from(&error), ErrorCode::Internal);
    assert_eq!(error.retryable(), Some(false));
    assert_eq!(error.host(), Some("beta"));
    let message = error.to_string();
    assert!(
        message.contains(&records_path(&beta, &running)),
        "{message}"
    );
    assert!(message.contains("meta.json"), "{message}");
    assert!(!message.contains("could not be read: "), "{message}");

    let dir = beta.job_dir(&running);
    std::fs::write(dir.join("meta.json"), record).unwrap();
    client.cancel(&beta.host, &running, 3).await.unwrap();
}

fn records_path(fixture: &Fixture, id: &spacedeck_core::job::JobId) -> String {
    fixture.job_dir(id).to_string_lossy().into_owned()
}

/// A manifest name is not validated, but the poll line carries it stripped of
/// tabs and line breaks and trimmed. A resume that compared that label with
/// the raw name read a launched point of `"resume-gap "` as another
/// manifest's job, counted it as remaining and placed it a second time.
#[tokio::test]
async fn a_manifest_name_the_poll_line_normalizes_still_finds_its_launched_points() {
    use spacedeck_core::schedule::find_resumption;

    for (prefix, name) in [
        ("resume-name-space", "resume-gap "),
        ("resume-name-tab", "resume-gap\t"),
    ] {
        let (alpha, beta) = named_pair(prefix);
        let hosts = vec![alpha.host.clone(), beta.host.clone()];
        let transport = LocalTransport::new();
        let client = JobClient::new(&transport);
        let text = RESUME_MANIFEST.replace(
            "name = \"resume-gap\"",
            &format!("name = {}", toml_string(name)),
        );
        client
            .store_manifest(&alpha.host, name, &text)
            .await
            .unwrap();
        let running = client
            .submit(
                &beta.host,
                &SubmitRequest {
                    command: RenderedCommand::Argv(vec!["sleep".to_owned(), "30".to_owned()]),
                    manifest_id: Some(name.to_owned()),
                    axes: std::iter::once(("seed".to_owned(), "0".to_owned())).collect(),
                    log_cap_bytes: 0,
                    ..SubmitRequest::default()
                },
            )
            .await
            .unwrap();
        // A job of the manifest whose name the label collides with is still
        // another manifest's job, and stays out of the answer.
        let other = place_running(&client, &beta.host, "resume-gap").await;

        let read = client.jobs_of_manifest_counted(&hosts, name, 4).await;
        assert!(read.unreachable.is_empty(), "{:?}", read.unreachable);
        assert!(read.unreadable.is_empty(), "{:?}", read.unreadable);
        let ids: Vec<_> = read
            .jobs
            .iter()
            .map(|(_, meta, _)| meta.job_id.clone())
            .collect();
        assert_eq!(ids, vec![running.clone()], "{name:?}");

        let pool = hosts.clone();
        let found = find_resumption(
            &client,
            &hosts,
            name,
            None,
            &spacedeck_core::inventory::Limits::default(),
            &|_| Ok(pool.clone()),
            4,
            None,
        )
        .await
        .unwrap();
        assert_eq!(found.existing.len(), 1, "{name:?}: {:?}", found.existing);
        assert_eq!(found.existing[0].1.job_id, running);
        assert_eq!(
            found.remaining.len(),
            1,
            "{name:?}: the running point is not remaining"
        );
        assert_eq!(found.remaining[0].axes["seed"], "1");

        client.cancel(&beta.host, &running, 3).await.unwrap();
        client.cancel(&beta.host, &other, 3).await.unwrap();
    }
}

fn toml_string(value: &str) -> String {
    format!("\"{}\"", value.replace('\\', "\\\\").replace('\t', "\\t"))
}

/// A terminal record without metadata is a launch that failed before handoff:
/// the recipe publishes `meta.json` before it spawns the supervisor, and the
/// pre-launch cleanup marks the failure `lost`. Nothing of it ran, so it does
/// not block the resume, and it is not counted as a placed point.
#[tokio::test]
async fn a_terminal_record_without_metadata_does_not_block_resume() {
    use spacedeck_core::schedule::find_resumption;

    let (alpha, beta) = named_pair("resume-failed-launch");
    let hosts = vec![alpha.host.clone(), beta.host.clone()];
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    client
        .store_manifest(&alpha.host, "resume-gap", RESUME_MANIFEST)
        .await
        .unwrap();
    let failed = place_point(&client, &beta.host, "1").await;
    strip_to_half_launched(&beta, &failed);
    std::fs::write(beta.job_dir(&failed).join("status"), "lost\n").unwrap();

    let pool = hosts.clone();
    let found = find_resumption(
        &client,
        &hosts,
        "resume-gap",
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(pool.clone()),
        4,
        None,
    )
    .await
    .unwrap();
    assert!(found.existing.is_empty(), "{:?}", found.existing);
    assert_eq!(found.remaining.len(), 2);
}

/// Only `lost` marks a launch that failed before handoff, because it is the
/// only status the pre-launch cleanup writes before `meta.json` exists. Any
/// other terminal status without metadata, on a job still in the active
/// index, is a record resume cannot account for, and it refuses.
#[tokio::test]
async fn a_non_lost_terminal_record_without_metadata_still_blocks_resume() {
    use spacedeck_core::schedule::{find_resumption, ResumeError};

    let (alpha, beta) = named_pair("resume-terminal-unknown");
    let hosts = vec![alpha.host.clone(), beta.host.clone()];
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    client
        .store_manifest(&alpha.host, "resume-gap", RESUME_MANIFEST)
        .await
        .unwrap();
    let running = place_running(&client, &beta.host, "resume-gap").await;
    let record = strip_to_half_launched(&beta, &running);
    let dir = beta.job_dir(&running);
    let status = std::fs::read(dir.join("status")).unwrap();
    std::fs::write(dir.join("status"), "exited:0\n").unwrap();

    let pool = hosts.clone();
    let error = find_resumption(
        &client,
        &hosts,
        "resume-gap",
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(pool.clone()),
        4,
        None,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&error, ResumeError::UnreadableRecord { records, .. } if records.len() == 1 && records[0].job_id == running),
        "{error:?}"
    );

    std::fs::write(dir.join("status"), status).unwrap();
    std::fs::write(dir.join("meta.json"), record).unwrap();
    client.cancel(&beta.host, &running, 3).await.unwrap();
}

/// Reading is harmless, so a job whose own `on` no longer resolves — its host
/// left the inventory, or became `no-exec` — does not fail the resume: its
/// read falls back to the manifest's hosts and the search hosts. Every point
/// finished there, so nothing is left to place and nothing needs that `on`.
#[tokio::test]
async fn a_finished_job_whose_own_host_set_no_longer_resolves_does_not_fail_resume() {
    use spacedeck_core::schedule::find_resumption;

    let (alpha, beta) = named_pair("resume-gone-on");
    let hosts = vec![alpha.host.clone(), beta.host.clone()];
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    let text = RESUME_MANIFEST
        .replace("seed = [0, 1]", "seed = [0]")
        .replace("[job]\n", "[job]\non = \"gamma\"\n");
    client
        .store_manifest(&alpha.host, "resume-gap", &text)
        .await
        .unwrap();
    let placed = place_point(&client, &beta.host, "0").await;

    let pool = hosts.clone();
    let found = find_resumption(
        &client,
        &hosts,
        "resume-gap",
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|expression: &str| {
            if expression.contains("gamma") {
                Err(format!("unknown host {expression:?}"))
            } else {
                Ok(pool.clone())
            }
        },
        4,
        None,
    )
    .await
    .unwrap();
    assert_eq!(found.existing.len(), 1, "{:?}", found.existing);
    assert_eq!(found.existing[0].1.job_id, placed);
    assert!(found.remaining.is_empty(), "{:?}", found.remaining);
}

/// With a token authority the stored manifest is looked for on one host, but
/// the points it produced were placed across the manifest's whole host set. A
/// resume that read retained jobs only where it searched for the manifest
/// counted a point already finished on a worker as remaining, and launched it
/// a second time.
#[tokio::test]
async fn a_resume_reads_retained_jobs_on_every_placement_host_not_only_the_search_hosts() {
    use spacedeck_core::schedule::find_resumption;

    let (alpha, beta) = named_pair("resume-authority");
    let reachable = LocalTransport::new();
    let client = JobClient::new(&reachable);
    client
        .store_manifest(&alpha.host, "resume-gap", RESUME_MANIFEST)
        .await
        .unwrap();
    let placed = place_point(&client, &beta.host, "0").await;

    // Searched on the authority alone; placed among both.
    let search = vec![alpha.host.clone()];
    let pool = vec![alpha.host.clone(), beta.host.clone()];
    let found = find_resumption(
        &client,
        &search,
        "resume-gap",
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(pool.clone()),
        4,
        None,
    )
    .await
    .unwrap();
    let existing: Vec<_> = found
        .existing
        .iter()
        .map(|(host, meta, _)| (host.clone(), meta.job_id.clone()))
        .collect();
    assert_eq!(existing, vec![("beta".to_owned(), placed)]);
    assert_eq!(found.remaining.len(), 1, "{:?}", found.remaining);
    assert_eq!(found.remaining[0].axes["seed"], "1");
}

/// Three named hosts, `alpha`, `beta` and `gamma`, for the narrowing tests: a
/// manifest confined to the first two, and a third the search can still reach.
fn named_trio(prefix: &str) -> (Fixture, Fixture, Fixture) {
    let (alpha, beta) = named_pair(prefix);
    let mut gamma = Fixture::new(&format!("{prefix}-gamma"), 4);
    "gamma".clone_into(&mut gamma.host.name);
    "gamma".clone_into(&mut gamma.host.addr);
    (alpha, beta, gamma)
}

/// A resolver over `pool` that understands `@all` and comma-separated names,
/// which is all these tests need of the real host-set grammar.
fn names_resolver(pool: Vec<Host>) -> impl Fn(&str) -> Result<Vec<Host>, String> + Sync {
    move |expression: &str| {
        if expression == "@all" {
            return Ok(pool.clone());
        }
        let hosts: Vec<Host> = expression
            .split(',')
            .map(|name| {
                pool.iter()
                    .find(|host| host.name == name.trim())
                    .cloned()
                    .ok_or_else(|| format!("unknown host {name:?}"))
            })
            .collect::<Result<_, _>>()?;
        Ok(hosts)
    }
}

/// Places a matrix point of [`RESUME_MANIFEST`] that stays running.
async fn place_running_point(
    client: &JobClient<'_>,
    host: &Host,
    seed: &str,
) -> spacedeck_core::job::JobId {
    client
        .submit(
            host,
            &SubmitRequest {
                command: RenderedCommand::Argv(vec!["sleep".to_owned(), "30".to_owned()]),
                manifest_id: Some("resume-gap".to_owned()),
                axes: std::iter::once(("seed".to_owned(), seed.to_owned())).collect(),
                log_cap_bytes: 0,
                ..SubmitRequest::default()
            },
        )
        .await
        .unwrap()
}

fn host_names(hosts: &[Host]) -> Vec<String> {
    hosts.iter().map(|host| host.name.clone()).collect()
}

/// A resume with no narrowing places only inside the stored manifest's `on`,
/// however wide the search was. The CLI's `resume --on` defaulted to `@all`
/// and replaced the stored `on` with it, so a plain `spacedeck resume` of an
/// `on = "alpha,beta"` sweep placed on every exec host. `@all` passed
/// explicitly is a narrowing now, and an intersection cannot widen either.
#[tokio::test]
async fn a_resume_never_places_outside_the_stored_on_however_wide_the_search() {
    use spacedeck_core::schedule::find_resumption;

    let (alpha, beta, gamma) = named_trio("resume-no-widen");
    let everything = vec![alpha.host.clone(), beta.host.clone(), gamma.host.clone()];
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    client
        .store_manifest(&alpha.host, "resume-gap", RESUME_MANIFEST)
        .await
        .unwrap();
    let resolve = names_resolver(everything.clone());

    for narrowing in [None, Some("@all")] {
        let found = find_resumption(
            &client,
            &everything,
            "resume-gap",
            None,
            &spacedeck_core::inventory::Limits::default(),
            &resolve,
            4,
            narrowing,
        )
        .await
        .unwrap();
        assert_eq!(found.remaining.len(), 2, "{narrowing:?}");
        assert_eq!(
            host_names(&found.hosts),
            vec!["alpha".to_owned(), "beta".to_owned()],
            "{narrowing:?}"
        );
        for (on, names) in &found.host_sets {
            assert!(!names.contains("gamma"), "{narrowing:?}: {on} -> {names:?}");
        }
        assert!(found.unread_excluded.is_empty());
    }
}

/// A narrowing outside the stored `on` leaves the remaining jobs no host, and
/// is refused rather than obeyed: `hosts = "gamma"` used to place the whole
/// rest of an `on = "alpha,beta"` sweep on gamma.
#[tokio::test]
async fn a_resume_narrowed_outside_the_stored_on_is_refused() {
    use spacedeck_core::contract::ErrorCode;
    use spacedeck_core::schedule::{find_resumption, ResumeError};

    let (alpha, beta, gamma) = named_trio("resume-narrow-outside");
    let everything = vec![alpha.host.clone(), beta.host.clone(), gamma.host.clone()];
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    client
        .store_manifest(&alpha.host, "resume-gap", RESUME_MANIFEST)
        .await
        .unwrap();

    let error = find_resumption(
        &client,
        &everything,
        "resume-gap",
        None,
        &spacedeck_core::inventory::Limits::default(),
        &names_resolver(everything.clone()),
        4,
        Some("gamma"),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            &error,
            ResumeError::NarrowedAway { on, narrowing, .. }
                if on == "alpha,beta" && narrowing == "gamma"
        ),
        "{error:?}"
    );
    assert_eq!(ErrorCode::from(&error), ErrorCode::MatchedNothing);
    assert_eq!(error.retryable(), None);
    assert!(error.to_string().contains("gamma"), "{error}");
}

/// [`RESUME_MANIFEST`] with the job confined to its own `on`, which differs
/// from the manifest's: the manifest names alpha and beta, every point may go
/// only to beta or gamma.
const RESUME_MANIFEST_OWN_ON: &str = r#"
[manifest]
name = "resume-gap"
on = "alpha,beta"

[matrix]
seed = [0, 1]

[job]
command = ["true"]
on = "beta,gamma"
tag = "s{seed}"
"#;

/// A narrowing intersects each job's *own* `on`, not the manifest's: with the
/// points confined to beta and gamma, `alpha,beta` leaves them beta alone, and
/// `alpha` — inside the manifest's `on` but outside the job's — is refused
/// naming the job's set rather than placing a point on alpha.
#[tokio::test]
async fn a_narrowing_intersects_a_job_s_own_on_and_refuses_when_only_that_set_empties() {
    use spacedeck_core::schedule::{find_resumption, ResumeError};

    let (alpha, beta, gamma) = named_trio("resume-narrow-own-on");
    let everything = vec![alpha.host.clone(), beta.host.clone(), gamma.host.clone()];
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    client
        .store_manifest(&alpha.host, "resume-gap", RESUME_MANIFEST_OWN_ON)
        .await
        .unwrap();
    let limits = spacedeck_core::inventory::Limits::default();
    let resolve = names_resolver(everything.clone());

    let found = find_resumption(
        &client,
        &everything,
        "resume-gap",
        None,
        &limits,
        &resolve,
        4,
        Some("alpha,beta"),
    )
    .await
    .unwrap();
    assert_eq!(found.remaining.len(), 2);
    assert_eq!(
        found.host_sets.get("beta,gamma"),
        Some(&std::iter::once("beta".to_owned()).collect()),
        "{:?}",
        found.host_sets
    );
    assert!(!host_names(&found.hosts).contains(&"gamma".to_owned()));

    let error = find_resumption(
        &client,
        &everything,
        "resume-gap",
        None,
        &limits,
        &resolve,
        4,
        Some("alpha"),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            &error,
            ResumeError::NarrowedAway { on, narrowing, .. }
                if on == "beta,gamma" && narrowing == "alpha"
        ),
        "{error:?}"
    );
}

/// Narrowing to one host of the stored set still reads the other: a point
/// running on a healthy host the narrowing leaves out is counted, and is not
/// placed again inside the narrowing. The replacing narrowing read only the
/// narrowed host, so beta's running point was relaunched on alpha.
#[tokio::test]
async fn a_narrowed_resume_still_counts_a_point_running_on_an_excluded_host() {
    use spacedeck_core::schedule::find_resumption;

    let (alpha, beta, _gamma) = named_trio("resume-narrow-counts");
    let pool = vec![alpha.host.clone(), beta.host.clone()];
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    client
        .store_manifest(&alpha.host, "resume-gap", RESUME_MANIFEST)
        .await
        .unwrap();
    let running = place_running_point(&client, &beta.host, "0").await;

    // The CLI searches where `--on` says.
    let search = vec![alpha.host.clone()];
    let found = find_resumption(
        &client,
        &search,
        "resume-gap",
        None,
        &spacedeck_core::inventory::Limits::default(),
        &names_resolver(pool),
        4,
        Some("alpha"),
    )
    .await
    .unwrap();
    let existing: Vec<_> = found
        .existing
        .iter()
        .map(|(host, meta, _)| (host.clone(), meta.job_id.clone()))
        .collect();
    assert_eq!(existing, vec![("beta".to_owned(), running.clone())]);
    assert_eq!(found.remaining.len(), 1, "{:?}", found.remaining);
    assert_eq!(found.remaining[0].axes["seed"], "1");
    assert_eq!(host_names(&found.hosts), vec!["alpha".to_owned()]);
    assert!(found.unread_excluded.is_empty());

    client.cancel(&beta.host, &running, 3).await.unwrap();
}

/// A host of the stored set that does not answer is tolerated only when an
/// explicit narrowing leaves it out, and is then named; without a narrowing,
/// or inside one, it still refuses as `unreachable`.
#[tokio::test]
async fn a_narrowing_proceeds_past_an_excluded_dead_host_and_names_it() {
    use spacedeck_core::schedule::{find_resumption, ResumeError};

    let (alpha, beta, _gamma) = named_trio("resume-narrow-dead");
    let pool = vec![alpha.host.clone(), beta.host.clone()];
    {
        let transport = LocalTransport::new();
        let client = JobClient::new(&transport);
        client
            .store_manifest(&alpha.host, "resume-gap", RESUME_MANIFEST)
            .await
            .unwrap();
    }
    let transport = LocalTransport::new().with_unreachable("beta");
    let client = JobClient::new(&transport);
    // Both hosts are search hosts: alpha answers with the manifest while beta
    // remains unanswered. Finding a copy on one host must still let an
    // explicit narrowing exclude beta and name it in `unread_excluded`.
    let search = vec![alpha.host.clone(), beta.host.clone()];
    let limits = spacedeck_core::inventory::Limits::default();
    let resolve = names_resolver(pool);

    let found = find_resumption(
        &client,
        &search,
        "resume-gap",
        None,
        &limits,
        &resolve,
        4,
        Some("alpha"),
    )
    .await
    .unwrap();
    assert_eq!(found.unread_excluded, vec!["beta".to_owned()]);
    assert_eq!(host_names(&found.hosts), vec!["alpha".to_owned()]);
    assert_eq!(found.remaining.len(), 2);

    for narrowing in [None, Some("alpha,beta")] {
        let error = find_resumption(
            &client,
            &search,
            "resume-gap",
            None,
            &limits,
            &resolve,
            4,
            narrowing,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&error, ResumeError::Unreachable { hosts, .. } if hosts == &["beta".to_owned()]),
            "{narrowing:?}: {error:?}"
        );
    }
}

/// A host that rebooted under a launch leaves a record still `launching`,
/// without `meta.json`, whose start key names the old boot. Nothing of it can
/// be running, so it does not block the resume; the same record from the
/// current boot still does.
#[tokio::test]
async fn a_launch_interrupted_by_a_reboot_does_not_block_resume() {
    use spacedeck_core::schedule::{find_resumption, ResumeError};

    let (alpha, beta) = named_pair("resume-stale-boot");
    let hosts = vec![alpha.host.clone(), beta.host.clone()];
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    client
        .store_manifest(&alpha.host, "resume-gap", RESUME_MANIFEST)
        .await
        .unwrap();
    let running = place_running(&client, &beta.host, "resume-gap").await;
    let record = strip_to_half_launched(&beta, &running);
    let dir = beta.job_dir(&running);
    let status = std::fs::read(dir.join("status")).unwrap();
    // Wait for the supervisor's start key, so the rewrite below is not raced.
    let deadline = Instant::now() + Duration::from_secs(10);
    while !dir.join("start_key").exists() {
        assert!(Instant::now() < deadline, "no start_key was written");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let start_key = std::fs::read(dir.join("start_key")).unwrap();
    std::fs::write(dir.join("status"), "launching\n").unwrap();
    let limits = spacedeck_core::inventory::Limits::default();
    let pool = hosts.clone();

    // Same boot: a launch that may still be in progress, refused.
    let error = find_resumption(
        &client,
        &hosts,
        "resume-gap",
        None,
        &limits,
        &|_| Ok(pool.clone()),
        4,
        None,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&error, ResumeError::UnreadableRecord { records, .. } if records[0].job_id == running),
        "{error:?}"
    );

    // Another boot, but its process group is still alive: live evidence
    // outweighs the boot rule, so it is still refused.
    std::fs::write(dir.join("start_key"), "stale-boot-id 1234\n").unwrap();
    let live = find_resumption(
        &client,
        &hosts,
        "resume-gap",
        None,
        &limits,
        &|_| Ok(pool.clone()),
        4,
        None,
    )
    .await;
    std::fs::write(dir.join("start_key"), &start_key).unwrap();
    std::fs::write(dir.join("status"), &status).unwrap();
    std::fs::write(dir.join("meta.json"), &record).unwrap();
    std::fs::write(dir.join("manifest"), "resume-gap\n").unwrap();
    client.cancel(&beta.host, &running, 3).await.unwrap();
    let error = live.unwrap_err();
    assert!(
        matches!(&error, ResumeError::UnreadableRecord { records, .. } if records[0].job_id == running),
        "{error:?}"
    );

    // Another boot and nothing left of its group: it cannot be running, skipped.
    strip_to_half_launched(&beta, &running);
    std::fs::write(dir.join("status"), "launching\n").unwrap();
    std::fs::write(dir.join("start_key"), "stale-boot-id 1234\n").unwrap();
    let found = find_resumption(
        &client,
        &hosts,
        "resume-gap",
        None,
        &limits,
        &|_| Ok(pool.clone()),
        4,
        None,
    )
    .await
    .unwrap();
    assert!(found.existing.is_empty(), "{:?}", found.existing);
    assert_eq!(found.remaining.len(), 2);
}

/// A broken retained record belongs to whatever manifest its poll line names.
/// One from an unrelated manifest used to be read anyway, and its failure made
/// every resume on the host refuse as `unreachable`.
#[tokio::test]
async fn a_broken_record_of_another_manifest_does_not_block_resume() {
    use spacedeck_core::schedule::find_resumption;

    let (alpha, beta) = named_pair("resume-other-broken");
    let hosts = vec![alpha.host.clone(), beta.host.clone()];
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    client
        .store_manifest(&alpha.host, "resume-gap", RESUME_MANIFEST)
        .await
        .unwrap();
    let other = client
        .submit(
            &beta.host,
            &SubmitRequest {
                command: RenderedCommand::Argv(vec!["true".to_owned()]),
                manifest_id: Some("unrelated".to_owned()),
                log_cap_bytes: 0,
                ..SubmitRequest::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        await_terminal(&client, &beta.host, &other).await,
        JobStatus::Exited(0)
    );
    std::fs::write(beta.job_dir(&other).join("meta.json"), "{ not json").unwrap();

    let pool = hosts.clone();
    let found = find_resumption(
        &client,
        &hosts,
        "resume-gap",
        None,
        &spacedeck_core::inventory::Limits::default(),
        &|_| Ok(pool.clone()),
        4,
        None,
    )
    .await
    .unwrap();
    assert!(found.existing.is_empty(), "{:?}", found.existing);
    assert_eq!(found.remaining.len(), 2);
}

/// A gang watch whose every rank host stops answering has not watched its gang
/// disappear. The lenient read made that an empty membership, which ended
/// supervision with `not_found` while the ranks kept running; it is a polling
/// error, retried, and the watch is still attached when it is detached.
#[tokio::test]
async fn a_gang_watch_over_an_unreachable_fleet_retries_instead_of_calling_the_gang_empty() {
    use spacedeck_core::ops::{
        run_gang_watch, GangWatchMember, GangWatchSnapshot, WatchLifecycle, WatchPolicy,
    };

    let (alpha, _beta) = named_pair("gang-watch-unreachable");
    let transport = LocalTransport::new().with_unreachable("alpha");
    let client = JobClient::new(&transport);
    let snapshot = GangWatchSnapshot {
        manifest_id: "llm".to_owned(),
        found_on: "alpha".to_owned(),
        members: vec![GangWatchMember {
            job_id: spacedeck_core::job::JobId::mint().to_string(),
            host: "alpha".to_owned(),
            rank: Some(0),
        }],
        policy: WatchPolicy::Kill,
        grace_secs: 1,
    };
    let (detach, mut cancel) = tokio::sync::watch::channel(false);
    let mut kinds = Vec::new();
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        run_gang_watch(
            &client,
            vec![alpha.host.clone()],
            snapshot,
            Duration::from_secs(1),
            &mut cancel,
            |event| {
                if event.kind == "polling_error" {
                    let _ = detach.send(true);
                }
                kinds.push(event.kind);
                Ok(())
            },
        ),
    )
    .await
    .expect("the watch neither retried nor ended");
    let result = result.unwrap_or_else(|error| panic!("watch ended with {error:?}"));
    assert_eq!(result.lifecycle, WatchLifecycle::Detached);
    assert!(
        kinds.iter().any(|kind| kind == "polling_error"),
        "{kinds:?}"
    );
}
