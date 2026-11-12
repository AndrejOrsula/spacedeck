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
        let root = spacedeck_test_support::scratch_root()
            .join(format!("spacedeck-client-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        Self::at_root(root, slots)
    }

    fn at_root(root: PathBuf, slots: u32) -> Self {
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
    // The supervisor publishes the status before it releases the lease, so a
    // loaded machine can show the job ended with its slot still held for a
    // moment; the release is what is asserted, not its timing.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut free = client.occupancy(&fixture.host).await.unwrap().free();
    while free != 2 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
        free = client.occupancy(&fixture.host).await.unwrap().free();
    }
    assert_eq!(free, 2, "the supervisor did not release the lease");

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
    use spacedeck_core::listing::{Retention, UnreachableHost, list_jobs};

    let fixture = Fixture::new("listing", 4);
    let transport = LocalTransport::new().with_unreachable("gone");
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
    assert!(active.unreachable.is_empty(), "{:?}", active.unreachable);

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

    // An unreachable host is named rather than silently dropped, or a fleet
    // with nine machines down answers with a short list that looks complete.
    // The transport refuses it: a missing state root alone is a host with no
    // jobs yet, which answers.
    let mut absent = fixture.host.clone();
    absent.name = "gone".to_owned();
    let mixed = list_jobs(
        &client,
        &[fixture.host.clone(), absent],
        PollScope::Active,
        4,
        Retention::Skip,
    )
    .await;
    assert!(mixed.rows.iter().any(|r| r.job_id == long), "{mixed:?}");
    assert!(mixed.rows.iter().all(|r| r.host == "sandbox"));
    assert_eq!(
        mixed.unreachable,
        [UnreachableHost {
            host: "gone".to_owned(),
            error: "could not reach gone: simulated unreachable host".to_owned(),
            retryable: true,
        }],
        "{mixed:?}"
    );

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

    // A record whose damaged content happens to be the read script's own
    // absence marker. Absence used to be that line on stdout with exit 0, so
    // `cat` of this file was indistinguishable from "no meta.json" and a job
    // that is there was reported gone. Absence is now an exit status that
    // file contents cannot produce.
    std::fs::write(&meta_path, "spacedeck-meta=absent\n").unwrap();
    match client.meta(&fixture.host, &id).await {
        Err(JobClientError::CorruptMetadata { id: reported, .. }) => {
            assert_eq!(reported, id.to_string());
        }
        other => {
            panic!("a record that reads as the absence marker is not a missing job: {other:?}")
        }
    }

    // And nothing there is still nothing there.
    std::fs::remove_file(&meta_path).unwrap();
    assert!(matches!(
        client.meta(&fixture.host, &id).await,
        Err(JobClientError::NoSuchJob { .. })
    ));
}

#[tokio::test]
async fn an_unreadable_record_is_not_a_missing_job() {
    // `cat` of a record it may not read writes nothing to stdout and exits 1,
    // and an empty answer used to be all `meta` needed to say "no such job".
    // Absence has to be affirmative: a record that is there and cannot be read
    // -- the file itself, or the directory holding it -- is a job that may be
    // running.
    use std::os::unix::fs::PermissionsExt as _;

    let fixture = Fixture::new("unreadable-meta", 1);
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
    let job_dir = fixture.job_dir(&id);
    let meta_path = job_dir.join("meta.json");
    let mode = |path: &std::path::Path, bits: u32| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(bits)).unwrap();
    };

    mode(&meta_path, 0o000);
    match client.meta(&fixture.host, &id).await {
        Err(JobClientError::CorruptMetadata { id: reported, .. }) => {
            assert_eq!(reported, id.to_string());
        }
        other => panic!("an unreadable meta.json is not a missing job: {other:?}"),
    }
    let reclaim = client.reclaim_lost(&fixture.host, &id).await;
    assert!(
        matches!(reclaim, Err(JobClientError::CorruptMetadata { .. })),
        "an unreadable record became a successful zero-reclaim: {reclaim:?}"
    );
    mode(&meta_path, 0o600);

    // The directory that holds it, unsearchable, hides the file from `[ -e ]`
    // as completely as deleting it would.
    mode(&job_dir, 0o600);
    let hidden = client.meta(&fixture.host, &id).await;
    mode(&job_dir, 0o700);
    assert!(
        matches!(hidden, Err(JobClientError::CorruptMetadata { .. })),
        "a record behind an unsearchable directory is not a missing job: {hidden:?}"
    );

    // So does a directory above the state root: the configured base here.
    // The walk starts at `/`, not at the state root, so this is a record that
    // cannot be reached rather than a job that never existed, and a lost-job
    // reclaim must not take it as nothing to do.
    mode(&fixture.root, 0o600);
    let root_user = std::fs::metadata(&meta_path).is_ok();
    let above = client.meta(&fixture.host, &id).await;
    let reclaim = client.reclaim_lost(&fixture.host, &id).await;
    mode(&fixture.root, 0o700);
    if !root_user {
        assert!(
            matches!(above, Err(JobClientError::CorruptMetadata { .. })),
            "a record behind an unsearchable ancestor is not a missing job: {above:?}"
        );
        assert!(
            matches!(reclaim, Err(JobClientError::CorruptMetadata { .. })),
            "an unsearchable ancestor became a successful zero-reclaim: {reclaim:?}"
        );
    }

    assert!(client.meta(&fixture.host, &id).await.is_ok());

    // A job directory replaced by a regular file hides the record the same
    // way; a path component that exists and is not a directory is damage to
    // report, not absence.
    let moved = job_dir.with_extension("moved");
    std::fs::rename(&job_dir, &moved).unwrap();
    std::fs::write(&job_dir, b"not a directory").unwrap();
    let blocked = client.meta(&fixture.host, &id).await;
    std::fs::remove_file(&job_dir).unwrap();
    std::fs::rename(&moved, &job_dir).unwrap();
    assert!(
        matches!(blocked, Err(JobClientError::CorruptMetadata { .. })),
        "a record behind a non-directory path component is not a missing job: {blocked:?}"
    );

    assert!(client.meta(&fixture.host, &id).await.is_ok());
    std::fs::remove_file(&meta_path).unwrap();
    assert!(matches!(
        client.meta(&fixture.host, &id).await,
        Err(JobClientError::NoSuchJob { .. })
    ));
    // A record that is affirmatively gone is still nothing to reclaim.
    assert_eq!(client.reclaim_lost(&fixture.host, &id).await.unwrap(), 0);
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
    use spacedeck_core::listing::{Retention, list_jobs};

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

/// Delegates to [`LocalTransport`] and counts every command it carries.
struct CountingLocal {
    inner: LocalTransport,
    calls: std::sync::atomic::AtomicUsize,
}

impl spacedeck_core::transport::Transport for CountingLocal {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> spacedeck_core::transport::BoxFuture<
        'a,
        Result<spacedeck_core::transport::ExecOutcome, spacedeck_core::transport::TransportError>,
    > {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.exec(host, command, stdin)
    }
}

/// Legacy prune checks every candidate's whole `meta.json` on the client
/// before it deletes anything, and used to pay one round trip per candidate
/// for it: a host with a thousand expired jobs cost a thousand execs. The
/// records now come back in one framed read per bounded batch, so the cost is
/// the probe, the candidate scan, one metadata read and one removal batch
/// whatever the candidate count -- and the same jobs are removed.
#[tokio::test]
async fn legacy_prune_reads_candidate_metadata_in_one_batch() {
    const JOBS: usize = 5;
    let fixture = Fixture::new("prune-batched-meta", 5);
    let setup = LocalTransport::new();
    let submitter = JobClient::new(&setup);
    let mut ids = Vec::new();
    for _ in 0..JOBS {
        let id = submitter
            .submit(&fixture.host, &request(&["sh", "-c", "exit 0"]))
            .await
            .unwrap();
        ids.push(id);
    }
    for id in &ids {
        assert_eq!(
            await_terminal(&submitter, &fixture.host, id).await,
            JobStatus::Exited(0)
        );
        let aged = std::process::Command::new("touch")
            .arg("-d")
            .arg("10 days ago")
            .arg(fixture.job_dir(id).join("ended"))
            .status()
            .unwrap();
        assert!(aged.success(), "the fixture could not age the ended marker");
    }

    let transport = CountingLocal {
        inner: LocalTransport::new(),
        calls: std::sync::atomic::AtomicUsize::new(0),
    };
    let client = JobClient::new(&transport);
    let removed = client.prune(&fixture.host, 1).await.unwrap();
    assert_eq!(removed, JOBS);
    for id in &ids {
        assert!(!fixture.job_dir_exists(id), "{id} survived the sweep");
    }
    // Probe, candidate scan, one metadata batch, one removal batch.
    assert_eq!(
        transport.calls.load(std::sync::atomic::Ordering::SeqCst),
        4,
        "legacy prune read candidate metadata one exec at a time"
    );
}

/// Resume reads every launched point's `meta.json` to learn which manifest it
/// came from, and used to pay one exec per point: a sweep of hundreds of
/// points was as many round trips per host before anything was placed. The
/// records now come back in one framed read per bounded batch, so five points
/// cost the probe, the poll and one metadata read -- and every point is still
/// found.
#[tokio::test]
async fn resume_reads_launched_point_metadata_in_one_batch() {
    const JOBS: usize = 5;
    let fixture = Fixture::new("resume-batched-meta", 5);
    let setup = LocalTransport::new();
    let submitter = JobClient::new(&setup);
    let mut ids = Vec::new();
    for _ in 0..JOBS {
        let id = submitter
            .submit(
                &fixture.host,
                &SubmitRequest {
                    command: RenderedCommand::Argv(vec![
                        "sh".to_owned(),
                        "-c".to_owned(),
                        "exit 0".to_owned(),
                    ]),
                    manifest_id: Some("resume-batched".to_owned()),
                    log_cap_bytes: 0,
                    ..SubmitRequest::default()
                },
            )
            .await
            .unwrap();
        ids.push(id);
    }
    for id in &ids {
        assert_eq!(
            await_terminal(&submitter, &fixture.host, id).await,
            JobStatus::Exited(0)
        );
    }

    let transport = CountingLocal {
        inner: LocalTransport::new(),
        calls: std::sync::atomic::AtomicUsize::new(0),
    };
    let client = JobClient::new(&transport);
    let read = client
        .jobs_of_manifest_counted(std::slice::from_ref(&fixture.host), "resume-batched", 1)
        .await;
    assert!(read.unreachable.is_empty(), "{:?}", read.unreachable);
    assert!(read.unreadable.is_empty(), "{:?}", read.unreadable);
    let mut found: Vec<String> = read
        .jobs
        .iter()
        .map(|(_, meta, _)| meta.job_id.to_string())
        .collect();
    let mut expected: Vec<String> = ids.iter().map(ToString::to_string).collect();
    found.sort();
    expected.sort();
    assert_eq!(found, expected);
    // Probe, poll, one metadata batch.
    assert_eq!(
        transport.calls.load(std::sync::atomic::Ordering::SeqCst),
        3,
        "resume read launched-point metadata one exec at a time"
    );
}

/// The run-authority sweep checks legacy candidates the same way, and paid
/// the same round trip per candidate until it shared the batched read.
#[tokio::test]
async fn run_authority_prune_reads_legacy_metadata_in_one_batch() {
    const JOBS: usize = 5;
    let fixture = Fixture::new("prune-authority-batched-meta", 5);
    let setup = LocalTransport::new();
    let submitter = JobClient::new(&setup);
    let mut ids = Vec::new();
    for _ in 0..JOBS {
        let id = submitter
            .submit(&fixture.host, &request(&["sh", "-c", "exit 0"]))
            .await
            .unwrap();
        ids.push(id);
    }
    for id in &ids {
        assert_eq!(
            await_terminal(&submitter, &fixture.host, id).await,
            JobStatus::Exited(0)
        );
        let aged = std::process::Command::new("touch")
            .arg("-d")
            .arg("10 days ago")
            .arg(fixture.job_dir(id).join("ended"))
            .status()
            .unwrap();
        assert!(aged.success(), "the fixture could not age the ended marker");
    }

    let transport = CountingLocal {
        inner: LocalTransport::new(),
        calls: std::sync::atomic::AtomicUsize::new(0),
    };
    let client = JobClient::new(&transport);
    let hosts = [fixture.host.clone()];
    let removed = client
        .prune_with_run_authority(&fixture.host, 1, None, &hosts)
        .await
        .unwrap();
    assert_eq!(removed, JOBS);
    for id in &ids {
        assert!(!fixture.job_dir_exists(id), "{id} survived the sweep");
    }
    // Probe, candidate scan, one metadata batch, one removal batch.
    assert_eq!(
        transport.calls.load(std::sync::atomic::Ordering::SeqCst),
        4,
        "the run-authority sweep read legacy metadata one exec at a time"
    );
}

/// A quiescent v2 job stays readable while its coordinated permit is held;
/// low-level prune has no authority to discard that evidence.
#[tokio::test]
async fn prune_preserves_a_quiescent_coordinated_job_with_a_held_permit() {
    use spacedeck_core::run::RunPermitState;

    let mut fixture_owner = ResumeCapFixture::new("prune-held-run", 1);
    fixture_owner.fixture_mut().host.local = true;
    let fixture = fixture_owner.fixture();
    let env_root = fixture.root.join("isolated-environment");
    create_prune_environment(&env_root);

    let transport = IsolatedPruneLocal {
        inner: std::sync::Arc::new(explicit_local_host_transport()),
        root: env_root,
        authority_locator: fixture.host.name.clone(),
        authority_contacts: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };
    let client = JobClient::new(&transport);
    let hosts = vec![fixture.host.clone()];
    let authority = explicit_run_authority(&client, &fixture.host, "prune-held-run-test").await;
    let (run_id, job_id) = submit_quiescent_prune_job(&client, fixture, &authority, &hosts).await;
    let job_dir = fixture.job_dir(&job_id);
    let machine_dir = job_dir
        .parent()
        .and_then(std::path::Path::parent)
        .expect("job directory has no machine directory");
    assert!(
        !machine_dir
            .join(spacedeck_core::job::ACTIVE_DIR)
            .join(job_id.to_string())
            .exists(),
        "terminal job remained in the active index"
    );
    let meta_path = job_dir.join("meta.json");
    let metadata_before = std::fs::read(&meta_path).expect("coordinated job metadata missing");
    let meta = client.meta(&fixture.host, &job_id).await.unwrap();
    assert_eq!(meta.run_id.as_ref(), Some(&run_id));

    let record_before = client
        .read_run_with_authority(Some(&authority), &hosts, "prune-held-run", &run_id)
        .await
        .unwrap();
    let permit_before = record_before
        .record
        .permits
        .iter()
        .find(|permit| permit.job_id == job_id.to_string())
        .expect("coordinated job has no durable permit");
    assert_eq!(permit_before.host, fixture.host.name);
    assert_eq!(permit_before.state, RunPermitState::Submitted);

    let age = std::process::Command::new("touch")
        .arg("-d")
        .arg("10 days ago")
        .arg(job_dir.join("ended"))
        .status()
        .unwrap();
    assert!(age.success(), "the fixture could not age the ended marker");

    // This client uses the ordinary low-level prune API. Its result may be a
    // typed retention failure, but it must never make held run evidence vanish.
    let prune_outcome = client.prune(&fixture.host, 1).await;
    assert!(
        matches!(
            &prune_outcome,
            Err(JobClientError::RemoteFailed { operation, stderr, .. })
                if operation == "prune retention protocol"
                    && stderr.contains("coordinated")
        ),
        "plain prune must refuse coordinated records: {prune_outcome:?}"
    );
    assert!(
        job_dir.is_dir(),
        "low-level prune removed a held coordinated job: {prune_outcome:?}"
    );
    assert_eq!(
        std::fs::read(&meta_path).expect("prune removed coordinated metadata"),
        metadata_before,
        "prune changed the held job evidence"
    );
    let retained = client.meta(&fixture.host, &job_id).await.unwrap();
    assert_eq!(retained.run_id.as_ref(), Some(&run_id));
    let record_after = client
        .read_run_with_authority(Some(&authority), &hosts, "prune-held-run", &run_id)
        .await
        .unwrap();
    let permit_after = record_after
        .record
        .permits
        .iter()
        .find(|permit| permit.job_id == job_id.to_string())
        .expect("prune removed the held run permit");
    assert_eq!(permit_after.host, fixture.host.name);
    assert_eq!(permit_after.state, RunPermitState::Submitted);

    let root = fixture.root.clone();
    fixture_owner.cleanup_proven();
    drop(fixture_owner);
    assert!(
        !root.exists(),
        "prune fixture remained after proven cleanup"
    );
}

async fn submit_quiescent_prune_job(
    client: &JobClient<'_>,
    fixture: &Fixture,
    authority: &spacedeck_core::token::TokenAuthority,
    hosts: &[Host],
) -> (spacedeck_core::run::RunId, spacedeck_core::job::JobId) {
    use spacedeck_core::schedule::{
        SubmittedSubmission, prepare_submission, submit_prepared_with_run_authority,
    };

    let manifest_text = r#"
[manifest]
name = "prune-held-run"
on = "sandbox"
max_parallel = 1

[matrix]
seed = ["only"]

[job]
command = ["sh", "-c", "sleep 2; exit 0"]
"#;
    let resolve = |_: &str| Ok(hosts.to_vec());
    let limits = spacedeck_core::inventory::Limits::default();
    let prepared = prepare_submission(manifest_text, None, None, &limits, &resolve).unwrap();
    let submitted = submit_prepared_with_run_authority(
        client,
        &prepared,
        &spacedeck_core::schedule::SubmitOptions::default(),
        authority,
        hosts,
        &spacedeck_core::schedule::SilentObserver,
    )
    .await
    .unwrap();
    let run_id = submitted.run_id;
    let job_id = match submitted.outcome {
        SubmittedSubmission::Matrix(report) => report
            .report
            .running
            .first()
            .expect("nonwaiting coordinated submit did not leave its point running")
            .id
            .clone(),
        other => panic!("expected a coordinated matrix submission, got {other:?}"),
    };
    assert_eq!(
        await_resume_cap_settled(client, &fixture.host, &job_id).await,
        JobStatus::Exited(0)
    );
    (run_id, job_id)
}

async fn submit_successful_selector_run(
    client: &JobClient<'_>,
    prepared: &spacedeck_core::schedule::PreparedSubmission,
    options: &spacedeck_core::schedule::SubmitOptions,
    authority: &spacedeck_core::token::TokenAuthority,
    hosts: &[Host],
) -> spacedeck_core::run::RunId {
    use spacedeck_core::schedule::{SubmittedSubmission, submit_prepared_with_run_authority};

    let submitted = submit_prepared_with_run_authority(
        client,
        prepared,
        options,
        authority,
        hosts,
        &spacedeck_core::schedule::SilentObserver,
    )
    .await
    .unwrap();
    assert!(matches!(
        submitted.outcome,
        SubmittedSubmission::Matrix(ref report) if report.report.succeeded() == 1
    ));
    submitted.run_id
}

#[allow(
    clippy::too_many_lines,
    reason = "keep two-run prune refusal, skip-listing, and authorized retention assertions together"
)]
#[tokio::test]
async fn coordinated_prune_requires_authority_then_releases_only_its_exact_members() {
    use spacedeck_core::launch::PollScope;
    use spacedeck_core::listing::{Retention, list_jobs_with_run_authority};
    use spacedeck_core::run::RunPermitState;

    let mut alpha_owner = ResumeCapFixture::new("prune-authority-alpha", 2);
    let mut beta_owner = ResumeCapFixture::new("prune-authority-beta", 2);
    let alpha = alpha_owner.fixture_mut();
    alpha.host.name = "alpha".to_owned();
    alpha.host.addr = "alpha".to_owned();
    alpha.host.local = true;
    let beta = beta_owner.fixture_mut();
    beta.host.name = "beta".to_owned();
    beta.host.addr = "beta".to_owned();
    beta.host.local = true;
    let env_root = alpha.root.join("isolated-environment");
    create_prune_environment(&env_root);

    let (alpha_poll_tx, _alpha_poll_rx) = tokio::sync::mpsc::unbounded_channel();
    let poll_transport = std::sync::Arc::new(ResumeCapPollTrace {
        inner: explicit_local_host_transport(),
        alpha_unavailable: std::sync::atomic::AtomicBool::new(false),
        gated_alpha_polls: std::sync::atomic::AtomicUsize::new(0),
        alpha_poll: alpha_poll_tx,
        continue_poll: std::sync::Arc::new(tokio::sync::Semaphore::new(0)),
    });
    let authority_contacts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let transport = IsolatedPruneLocal {
        inner: poll_transport.clone(),
        root: env_root,
        authority_locator: beta.host.name.clone(),
        authority_contacts: authority_contacts.clone(),
    };
    let client = JobClient::new(&transport);
    let hosts = vec![alpha.host.clone(), beta.host.clone()];
    let authority = explicit_run_authority(&client, &beta.host, "prune-authority-test").await;

    let (first_run, first_job) =
        submit_held_prune_member(&client, &authority, &hosts, &alpha.host, "prune-first").await;
    let (second_run, second_job) =
        submit_held_prune_member(&client, &authority, &hosts, &alpha.host, "prune-second").await;
    let first_dir = alpha.job_dir(&first_job);
    let second_dir = alpha.job_dir(&second_job);
    assert_ne!(first_run, second_run);
    age_prune_job(&first_dir);
    age_prune_job(&second_dir);

    let held_before = [
        ("prune-first", &first_run, &first_job),
        ("prune-second", &second_run, &second_job),
    ];
    for (manifest_id, run_id, job_id) in held_before {
        assert_eq!(
            read_prune_permit(&client, &authority, &hosts, manifest_id, run_id, job_id).await,
            RunPermitState::Submitted
        );
    }

    let missing_authority = client
        .prune_with_run_authority(&alpha.host, 1, None, &hosts)
        .await;
    assert!(
        matches!(
            &missing_authority,
            Err(JobClientError::RemoteFailed { operation, stderr, .. })
                if operation == "prune retention protocol" && stderr.contains("authority required")
        ),
        "prune without authority did not refuse coordinated candidates: {missing_authority:?}"
    );
    assert_held_prune_evidence(
        &client,
        &authority,
        &hosts,
        alpha,
        &[
            ("prune-first", &first_run, &first_job, &first_dir),
            ("prune-second", &second_run, &second_job, &second_dir),
        ],
        RunPermitState::Submitted,
    )
    .await;

    let mut changed_authority = authority.clone();
    changed_authority.machine_id = "different-machine".to_owned();
    let changed = client
        .prune_with_run_authority(&alpha.host, 1, Some(&changed_authority), &hosts)
        .await;
    assert!(
        matches!(&changed, Err(JobClientError::RunSidecarUnavailable { .. })),
        "prune accepted an authority pinned to another machine: {changed:?}"
    );
    assert_held_prune_evidence(
        &client,
        &authority,
        &hosts,
        alpha,
        &[
            ("prune-first", &first_run, &first_job, &first_dir),
            ("prune-second", &second_run, &second_job, &second_dir),
        ],
        RunPermitState::Submitted,
    )
    .await;

    // Retention::Skip lists both rows without consulting even a malformed
    // authority or issuing any run-sidecar command.
    authority_contacts.store(0, std::sync::atomic::Ordering::Release);
    for supplied_authority in [None, Some(&changed_authority)] {
        let listing = list_jobs_with_run_authority(
            &client,
            std::slice::from_ref(&alpha.host),
            PollScope::All,
            2,
            Retention::Skip,
            supplied_authority,
            &hosts,
        )
        .await;
        let row_ids: Vec<_> = listing.rows.iter().map(|row| row.job_id.clone()).collect();
        assert!(
            row_ids.contains(&first_job),
            "first run row missing: {row_ids:?}"
        );
        assert!(
            row_ids.contains(&second_job),
            "second run row missing: {row_ids:?}"
        );
        assert!(listing.prune_failed.is_empty(), "{listing:?}");
        assert_eq!(
            authority_contacts.load(std::sync::atomic::Ordering::Acquire),
            0,
            "Retention::Skip contacted run authority"
        );
    }

    // The injected poll fault affects alpha's liveness observation only; beta
    // remains available as the configured sidecar authority.
    poll_transport
        .alpha_unavailable
        .store(true, std::sync::atomic::Ordering::Release);
    let uncertain = client
        .prune_with_run_authority(&alpha.host, 1, Some(&authority), &hosts)
        .await;
    assert!(
        uncertain
            .as_ref()
            .is_err_and(|error| error.to_string().contains("simulated excluded-host outage")),
        "uncertain liveness did not fail closed: {uncertain:?}"
    );
    poll_transport
        .alpha_unavailable
        .store(false, std::sync::atomic::Ordering::Release);
    assert_held_prune_evidence(
        &client,
        &authority,
        &hosts,
        alpha,
        &[
            ("prune-first", &first_run, &first_job, &first_dir),
            ("prune-second", &second_run, &second_job, &second_dir),
        ],
        RunPermitState::Submitted,
    )
    .await;

    let removed = client
        .prune_with_run_authority(&alpha.host, 1, Some(&authority), &hosts)
        .await
        .unwrap();
    assert_eq!(removed, 2);
    assert!(!first_dir.exists(), "first eligible run job was retained");
    assert!(!second_dir.exists(), "second eligible run job was retained");
    for (manifest_id, run_id, job_id) in [
        ("prune-first", &first_run, &first_job),
        ("prune-second", &second_run, &second_job),
    ] {
        let stored = client
            .read_run_with_authority(Some(&authority), &hosts, manifest_id, run_id)
            .await
            .unwrap();
        let permit = stored
            .record
            .permits
            .iter()
            .find(|permit| permit.job_id == job_id.to_string())
            .expect("authorized prune removed the exact permit tombstone");
        assert_eq!(permit.host, "alpha");
        assert_eq!(permit.job_id, job_id.to_string());
        assert_eq!(permit.state, RunPermitState::Released);
        let runs = client
            .list_runs_with_authority(Some(&authority), &hosts, manifest_id)
            .await
            .unwrap();
        assert_eq!(runs.len(), 1, "unrelated run catalog entry changed");
        assert_eq!(runs[0].run_id.as_str(), run_id.as_str());
    }

    let alpha_root = alpha.root.clone();
    let beta_root = beta.root.clone();
    alpha_owner.cleanup_proven();
    beta_owner.cleanup_proven();
    drop(alpha_owner);
    drop(beta_owner);
    assert!(!alpha_root.exists(), "alpha prune fixture remained");
    assert!(!beta_root.exists(), "beta prune fixture remained");
}

#[tokio::test]
async fn coordinated_prune_still_requires_fresh_diagnostics_for_released_permits() {
    let mut fixture_owner = ResumeCapFixture::new("prune-released-diagnostics", 1);
    fixture_owner.fixture_mut().host.name = "alpha".to_owned();
    fixture_owner.fixture_mut().host.addr = "alpha".to_owned();
    fixture_owner.fixture_mut().host.local = true;
    let fixture = fixture_owner.fixture();
    let env_root = fixture.root.join("isolated-environment");
    create_prune_environment(&env_root);
    let (alpha_poll_tx, _alpha_poll_rx) = tokio::sync::mpsc::unbounded_channel();
    let poll_transport = std::sync::Arc::new(ResumeCapPollTrace {
        inner: explicit_local_host_transport(),
        alpha_unavailable: std::sync::atomic::AtomicBool::new(false),
        gated_alpha_polls: std::sync::atomic::AtomicUsize::new(0),
        alpha_poll: alpha_poll_tx,
        continue_poll: std::sync::Arc::new(tokio::sync::Semaphore::new(0)),
    });
    let transport = IsolatedPruneLocal {
        inner: poll_transport.clone(),
        root: env_root,
        authority_locator: fixture.host.name.clone(),
        authority_contacts: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };
    let client = JobClient::new(&transport);
    let hosts = vec![fixture.host.clone()];
    let authority = explicit_run_authority(&client, &fixture.host, "prune-released-test").await;
    let (run_id, job_id) =
        submit_held_prune_member(&client, &authority, &hosts, &fixture.host, "prune-released")
            .await;
    let job_dir = fixture.job_dir(&job_id);
    release_prune_member(
        &client,
        &authority,
        &hosts,
        "prune-released",
        &run_id,
        &job_id,
    )
    .await;
    assert_eq!(
        read_prune_permit(
            &client,
            &authority,
            &hosts,
            "prune-released",
            &run_id,
            &job_id
        )
        .await,
        spacedeck_core::run::RunPermitState::Released
    );
    age_prune_job(&job_dir);

    poll_transport
        .alpha_unavailable
        .store(true, std::sync::atomic::Ordering::Release);
    let uncertain = client
        .prune_with_run_authority(&fixture.host, 1, Some(&authority), &hosts)
        .await;
    assert!(
        uncertain
            .as_ref()
            .is_err_and(|error| error.to_string().contains("simulated excluded-host outage")),
        "released permit bypassed fresh liveness diagnostics: {uncertain:?}"
    );
    poll_transport
        .alpha_unavailable
        .store(false, std::sync::atomic::Ordering::Release);
    assert!(job_dir.is_dir(), "uncertain poll deleted the released job");
    assert_eq!(
        read_prune_permit(
            &client,
            &authority,
            &hosts,
            "prune-released",
            &run_id,
            &job_id
        )
        .await,
        spacedeck_core::run::RunPermitState::Released
    );

    assert_eq!(
        client
            .prune_with_run_authority(&fixture.host, 1, Some(&authority), &hosts)
            .await
            .unwrap(),
        1
    );
    assert!(!job_dir.exists(), "proven released job was not pruned");
    let root = fixture.root.clone();
    fixture_owner.cleanup_proven();
    drop(fixture_owner);
    assert!(!root.exists(), "released-prune fixture remained");
}

/// Adds a field to the approval identity on demand, the way an operator's
/// `connect_timeout` edit changes an SSH transport's, so the authority pin
/// changes while the authority store stays the same.
struct ApprovalPolicyFlip {
    inner: std::sync::Arc<dyn spacedeck_core::transport::Transport>,
    changed: std::sync::atomic::AtomicBool,
}

impl spacedeck_core::transport::Transport for ApprovalPolicyFlip {
    fn approval_identity(
        &self,
        host: &Host,
    ) -> Result<serde_json::Value, spacedeck_core::transport::TransportError> {
        let mut identity =
            spacedeck_core::transport::Transport::approval_identity(self.inner.as_ref(), host)?;
        if self.changed.load(std::sync::atomic::Ordering::SeqCst)
            && let Some(object) = identity.as_object_mut()
        {
            object.insert("fixture_policy".to_owned(), serde_json::json!("changed"));
        }
        Ok(identity)
    }

    fn wire_command_for<'a>(
        &'a self,
        host: &'a Host,
        wire: &'a spacedeck_core::render::WireCommand,
    ) -> spacedeck_core::transport::BoxFuture<
        'a,
        Result<spacedeck_core::render::WireCommand, spacedeck_core::transport::TransportError>,
    > {
        spacedeck_core::transport::Transport::wire_command_for(self.inner.as_ref(), host, wire)
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> spacedeck_core::transport::BoxFuture<
        'a,
        Result<spacedeck_core::transport::ExecOutcome, spacedeck_core::transport::TransportError>,
    > {
        spacedeck_core::transport::Transport::exec(self.inner.as_ref(), host, command, stdin)
    }
}

/// Retention read every candidate's run through the exact pin check, so
/// after an operator's transport edit no job directory of an earlier run ever
/// aged out. A released member of such a run is pruned; a member that still
/// needs a release is released by the CAS that re-pins its run to the changed
/// transport, which then fences the earlier one.
#[allow(
    clippy::too_many_lines,
    reason = "the fixture orders the released prune, the re-pinning release, and the fenced earlier transport"
)]
#[tokio::test]
async fn coordinated_prune_ages_out_released_members_of_a_run_pinned_to_an_earlier_transport() {
    let mut fixture_owner = ResumeCapFixture::new("prune-earlier-transport", 2);
    fixture_owner.fixture_mut().host.name = "alpha".to_owned();
    fixture_owner.fixture_mut().host.addr = "alpha".to_owned();
    fixture_owner.fixture_mut().host.local = true;
    let fixture = fixture_owner.fixture();
    let env_root = fixture.root.join("isolated-environment");
    create_prune_environment(&env_root);
    let (alpha_poll_tx, _alpha_poll_rx) = tokio::sync::mpsc::unbounded_channel();
    let poll_transport = std::sync::Arc::new(ResumeCapPollTrace {
        inner: explicit_local_host_transport(),
        alpha_unavailable: std::sync::atomic::AtomicBool::new(false),
        gated_alpha_polls: std::sync::atomic::AtomicUsize::new(0),
        alpha_poll: alpha_poll_tx,
        continue_poll: std::sync::Arc::new(tokio::sync::Semaphore::new(0)),
    });
    let flip = std::sync::Arc::new(ApprovalPolicyFlip {
        inner: poll_transport,
        changed: std::sync::atomic::AtomicBool::new(false),
    });
    let transport = IsolatedPruneLocal {
        inner: flip.clone(),
        root: env_root,
        authority_locator: fixture.host.name.clone(),
        authority_contacts: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };
    let client = JobClient::new(&transport);
    let hosts = vec![fixture.host.clone()];
    let authority = explicit_run_authority(&client, &fixture.host, "prune-transport-test").await;
    let (released_run, released_job) =
        submit_held_prune_member(&client, &authority, &hosts, &fixture.host, "prune-released")
            .await;
    let (held_run, held_job) =
        submit_held_prune_member(&client, &authority, &hosts, &fixture.host, "prune-held").await;
    release_prune_member(
        &client,
        &authority,
        &hosts,
        "prune-released",
        &released_run,
        &released_job,
    )
    .await;
    let released_dir = fixture.job_dir(&released_job);
    let held_dir = fixture.job_dir(&held_job);
    age_prune_job(&released_dir);

    flip.changed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let fenced = client
        .read_run_with_authority(Some(&authority), &hosts, "prune-released", &released_run)
        .await;
    assert!(
        matches!(&fenced, Err(JobClientError::RunSidecarUnavailable { message, .. })
            if message.contains("transport changed")),
        "the fixture did not change the authority pin: {fenced:?}"
    );
    assert_eq!(
        client
            .prune_with_run_authority(&fixture.host, 1, Some(&authority), &hosts)
            .await
            .expect("a released member of an earlier-transport run was not pruned"),
        1
    );
    assert!(
        !released_dir.exists(),
        "released earlier-transport job was retained"
    );
    assert!(held_dir.is_dir(), "the unaged held job was pruned");

    age_prune_job(&held_dir);
    assert_eq!(
        client
            .prune_with_run_authority(&fixture.host, 1, Some(&authority), &hosts)
            .await
            .expect("a release under the changed transport re-pins the held member's run"),
        1
    );
    assert!(!held_dir.exists(), "proven held job was not pruned");
    assert_eq!(
        read_prune_permit(
            &client,
            &authority,
            &hosts,
            "prune-held",
            &held_run,
            &held_job
        )
        .await,
        spacedeck_core::run::RunPermitState::Released,
        "the re-pinned run does not read under the changed transport"
    );

    flip.changed
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let earlier = client
        .read_run_with_authority(Some(&authority), &hosts, "prune-held", &held_run)
        .await;
    assert!(
        refused_for_changed_transport(&earlier),
        "the earlier transport still reads the re-pinned run: {earlier:?}"
    );
    let root = fixture.root.clone();
    fixture_owner.cleanup_proven();
    drop(fixture_owner);
    assert!(!root.exists(), "earlier-transport prune fixture remained");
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
async fn a_finite_zero_byte_log_read_returns_an_empty_slice() {
    let fixture = Fixture::new("empty-log-read", 1);
    let transport = LocalTransport::new();
    let client = JobClient::new(&transport);
    let id = client
        .submit(&fixture.host, &request(&["sh", "-c", "printf hello"]))
        .await
        .unwrap();
    assert_eq!(
        await_terminal(&client, &fixture.host, &id).await,
        JobStatus::Exited(0)
    );

    let slice = client.log(&fixture.host, &id, false, 0, 0).await.unwrap();
    assert!(slice.data.is_empty());
    assert_eq!(slice.next_offset, 0);
    assert_eq!(slice.size, 5);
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
    use spacedeck_core::schedule::{DrainOptions, drain};

    let mut fixture_owner = ResumeCapFixture::new("drain", 2);
    let fixture = fixture_owner.fixture();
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

    let mut placed = recorder.placed.lock().unwrap().clone();
    placed.sort();

    let mut cleanup_proven =
        report.finished.len() == 4 && report.running.is_empty() && report.unplaced.is_empty();
    for outcome in &report.finished {
        let settled = await_resume_cap_settled(&client, &fixture.host, &outcome.id).await;
        cleanup_proven &= outcome.status.is_terminal() && settled == outcome.status;
    }
    // Capture occupancy after every reported job is proven quiescent and before
    // dropping the private fixture that owns its target state.
    let final_free = client.occupancy(&fixture.host).await.unwrap().free();
    let fixture_root = fixture.root.clone();
    if cleanup_proven {
        fixture_owner.cleanup_proven();
    }
    drop(fixture_owner);
    assert!(
        cleanup_proven,
        "drain jobs did not all reach proven cleanup"
    );
    assert!(
        !fixture_root.exists(),
        "drain fixture remained after proven cleanup"
    );

    assert_eq!(report.finished.len(), 4, "{:?}", report.unplaced);
    assert_eq!(report.succeeded(), 4);
    assert!(report.running.is_empty());
    assert!(report.unplaced.is_empty(), "{:?}", report.unplaced);
    assert_eq!(placed, vec!["s0", "s1", "s2", "s3"]);
    assert_eq!(recorder.finished.lock().unwrap().len(), 4);
    // Every lease is back: the drain left the fleet as it found it.
    assert_eq!(final_free, 2);
}

#[tokio::test]
async fn every_drained_job_renders_its_own_id_and_not_a_placeholder() {
    use spacedeck_core::schedule::{DrainOptions, drain};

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

    // Held until released rather than for a fixed time: under a loaded host
    // the three submits took longer than a `sleep 5`, the first tenant ended,
    // and the third was admitted. The bound only stops a leak.
    let release = fixture.root.join("tenants.release");
    let tenant = || SubmitRequest {
        command: RenderedCommand::Argv(vec![
            "sh".to_owned(),
            "-c".to_owned(),
            "i=0; while [ ! -e \"$1\" ] && [ \"$i\" -lt 3000 ]; do sleep 0.02; i=$((i + 1)); done"
                .to_owned(),
            "sh".to_owned(),
            release.display().to_string(),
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
    std::fs::write(&release, b"").unwrap();
}

#[tokio::test]
async fn a_drain_never_exceeds_a_host_s_capacity() {
    use spacedeck_core::schedule::{DrainOptions, SilentObserver, drain};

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
    use spacedeck_core::schedule::{DrainOptions, SilentObserver, drain};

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

struct ResumeCapRelease {
    path: PathBuf,
    released: bool,
}

impl ResumeCapRelease {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            released: false,
        }
    }

    fn release(&mut self) -> std::io::Result<()> {
        if !self.released {
            std::fs::write(&self.path, b"release")?;
            self.released = true;
        }
        Ok(())
    }
}

impl Drop for ResumeCapRelease {
    fn drop(&mut self) {
        let _ = self.release();
    }
}

struct ResumeCapFixture {
    fixture: Option<Fixture>,
    cleanup_proven: bool,
}

impl ResumeCapFixture {
    fn new(name: &str, slots: u32) -> Self {
        use std::os::unix::fs::DirBuilderExt as _;

        let id = spacedeck_core::job::JobId::mint();
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-client-{}-{name}-{}",
            std::process::id(),
            id.as_str()
        ));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&root)
            .unwrap_or_else(|error| {
                panic!(
                    "could not create unique resume fixture root {}: {error}",
                    root.display()
                )
            });
        Self {
            fixture: Some(Fixture::at_root(root, slots)),
            cleanup_proven: false,
        }
    }

    fn fixture(&self) -> &Fixture {
        self.fixture.as_ref().unwrap()
    }

    fn fixture_mut(&mut self) -> &mut Fixture {
        self.fixture.as_mut().unwrap()
    }

    fn cleanup_proven(&mut self) {
        self.cleanup_proven = true;
    }
}

impl Drop for ResumeCapFixture {
    fn drop(&mut self) {
        if !self.cleanup_proven
            && let Some(fixture) = self.fixture.take()
        {
            // Keep target records and process evidence for recovery when a
            // panic or uncertain poll prevents us from proving full cleanup.
            std::mem::forget(fixture);
        }
    }
}

async fn explicit_run_authority(
    client: &JobClient<'_>,
    host: &Host,
    namespace: &str,
) -> spacedeck_core::token::TokenAuthority {
    let capabilities = client.capabilities(host).await.unwrap();
    spacedeck_core::token::TokenAuthority::new(
        host.name.clone(),
        capabilities.machine_id.clone().unwrap(),
        namespace,
    )
    .unwrap()
}

/// Coordinated fixtures mark every target `local`, so `HostTransport` supplies
/// production local approval identity and execution without opening SSH.
fn explicit_local_host_transport() -> spacedeck_core::HostTransport {
    spacedeck_core::HostTransport::from_ssh(spacedeck_core::ssh::SshTransport::new(
        spacedeck_core::ssh::SshConfigFile::default(),
        "fixture-user".to_owned(),
    ))
}

struct IsolatedPruneLocal {
    inner: std::sync::Arc<dyn spacedeck_core::transport::Transport>,
    root: PathBuf,
    authority_locator: String,
    authority_contacts: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl IsolatedPruneLocal {
    fn scoped_command(&self, command: &str) -> String {
        let assignments = [
            ("HOME", "home"),
            ("XDG_CONFIG_HOME", "xdg-config"),
            ("XDG_CACHE_HOME", "xdg-cache"),
            ("XDG_DATA_HOME", "xdg-data"),
            ("XDG_CONFIG_DIRS", "xdg-config-dirs"),
            ("XDG_DATA_DIRS", "xdg-data-dirs"),
            ("XDG_STATE_HOME", "xdg-state"),
            ("XDG_RUNTIME_DIR", "xdg-runtime"),
            ("TMPDIR", "tmp"),
            ("TMP", "tmp"),
            ("TEMP", "tmp"),
        ];
        let mut scoped = String::new();
        for (key, directory) in assignments {
            let path = self.root.join(directory).to_string_lossy().into_owned();
            scoped.push_str(key);
            scoped.push_str("='");
            scoped.push_str(&path.replace('\'', "'\\''"));
            scoped.push_str("'; export ");
            scoped.push_str(key);
            scoped.push_str("; ");
        }
        scoped.push_str(command);
        scoped
    }
}

impl spacedeck_core::transport::Transport for IsolatedPruneLocal {
    fn approval_identity(
        &self,
        host: &Host,
    ) -> Result<serde_json::Value, spacedeck_core::transport::TransportError> {
        if host.name == self.authority_locator {
            self.authority_contacts
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        }
        spacedeck_core::transport::Transport::approval_identity(self.inner.as_ref(), host)
    }

    fn wire_command_for<'a>(
        &'a self,
        host: &'a Host,
        wire: &'a spacedeck_core::render::WireCommand,
    ) -> spacedeck_core::transport::BoxFuture<
        'a,
        Result<spacedeck_core::render::WireCommand, spacedeck_core::transport::TransportError>,
    > {
        spacedeck_core::transport::Transport::wire_command_for(self.inner.as_ref(), host, wire)
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> spacedeck_core::transport::BoxFuture<
        'a,
        Result<spacedeck_core::transport::ExecOutcome, spacedeck_core::transport::TransportError>,
    > {
        let is_run_sidecar = command
            .split_whitespace()
            .filter_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
            .any(|encoded| {
                use base64::Engine as _;
                base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .ok()
                    .and_then(|bytes| String::from_utf8(bytes).ok())
                    .is_some_and(|script| script.contains("SPACDECK_RUN_REGISTER_V1"))
            });
        if is_run_sidecar {
            self.authority_contacts
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        }
        let command = self.scoped_command(command);
        Box::pin(async move { self.inner.exec(host, &command, stdin).await })
    }
}

fn create_private_dir(path: &std::path::Path) {
    use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _};

    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(path)
        .unwrap_or_else(|error| panic!("private fixture directory {}: {error}", path.display()));
    assert_eq!(
        std::fs::metadata(path)
            .expect("private fixture directory metadata")
            .permissions()
            .mode()
            & 0o777,
        0o700,
        "{} must be owner-only",
        path.display()
    );
}

fn create_prune_environment(root: &std::path::Path) {
    create_private_dir(root);
    for name in [
        "home",
        "xdg-config",
        "xdg-cache",
        "xdg-data",
        "xdg-config-dirs",
        "xdg-data-dirs",
        "xdg-state",
        "xdg-runtime",
        "tmp",
    ] {
        create_private_dir(&root.join(name));
    }
}

async fn submit_held_prune_member(
    client: &JobClient<'_>,
    authority: &spacedeck_core::token::TokenAuthority,
    inventory: &[Host],
    target: &Host,
    manifest_id: &str,
) -> (spacedeck_core::run::RunId, spacedeck_core::job::JobId) {
    use spacedeck_core::schedule::{
        SubmittedSubmission, prepare_submission, submit_prepared_with_run_authority,
    };

    let manifest_text = format!(
        r#"
[manifest]
name = "{manifest_id}"
on = "{}"
max_parallel = 1

[matrix]
seed = ["only"]

[job]
command = ["sh", "-c", "sleep 2; exit 0"]
"#,
        target.name
    );
    let targets = vec![target.clone()];
    let resolve = |expression: &str| {
        if expression == target.name {
            Ok(targets.clone())
        } else {
            Err(format!(
                "unexpected prune fixture host expression {expression:?}"
            ))
        }
    };
    let limits = spacedeck_core::inventory::Limits::default();
    let prepared = prepare_submission(&manifest_text, None, None, &limits, &resolve).unwrap();
    let submitted = submit_prepared_with_run_authority(
        client,
        &prepared,
        &spacedeck_core::schedule::SubmitOptions::default(),
        authority,
        inventory,
        &spacedeck_core::schedule::SilentObserver,
    )
    .await
    .unwrap();
    let run_id = submitted.run_id;
    let job_id = match submitted.outcome {
        SubmittedSubmission::Matrix(report) => report
            .report
            .running
            .first()
            .expect("nonwaiting coordinated submit did not leave its point running")
            .id
            .clone(),
        other => panic!("expected coordinated matrix submission, got {other:?}"),
    };
    assert_eq!(
        await_resume_cap_settled(client, target, &job_id).await,
        JobStatus::Exited(0)
    );
    (run_id, job_id)
}

fn age_prune_job(job_dir: &std::path::Path) {
    let age = std::process::Command::new("touch")
        .arg("-d")
        .arg("10 days ago")
        .arg(job_dir.join("ended"))
        .status()
        .unwrap();
    assert!(
        age.success(),
        "could not age ended marker in {}",
        job_dir.display()
    );
}

async fn read_prune_permit(
    client: &JobClient<'_>,
    authority: &spacedeck_core::token::TokenAuthority,
    inventory: &[Host],
    manifest_id: &str,
    run_id: &spacedeck_core::run::RunId,
    job_id: &spacedeck_core::job::JobId,
) -> spacedeck_core::run::RunPermitState {
    client
        .read_run_with_authority(Some(authority), inventory, manifest_id, run_id)
        .await
        .unwrap()
        .record
        .permits
        .into_iter()
        .find(|permit| permit.job_id == job_id.to_string())
        .expect("coordinated job has no durable permit")
        .state
}

async fn release_prune_member(
    client: &JobClient<'_>,
    authority: &spacedeck_core::token::TokenAuthority,
    inventory: &[Host],
    manifest_id: &str,
    run_id: &spacedeck_core::run::RunId,
    job_id: &spacedeck_core::job::JobId,
) {
    let stored = client
        .read_run_with_authority(Some(authority), inventory, manifest_id, run_id)
        .await
        .unwrap();
    let permit = stored
        .record
        .permits
        .iter()
        .find(|permit| permit.job_id == job_id.to_string())
        .expect("coordinated job has no durable permit");
    let report = client
        .poll_scoped(
            inventory
                .iter()
                .find(|host| host.name == permit.host)
                .expect("permit host missing from inventory"),
            std::slice::from_ref(job_id),
            spacedeck_core::launch::PollScope::All,
        )
        .await
        .unwrap();
    let observation = report
        .jobs
        .iter()
        .find(|row| row.id == *job_id)
        .expect("fresh poll omitted coordinated job");
    let evidence = spacedeck_core::run::RunReleaseEvidence::from_observation(
        &stored.record,
        &permit.member_id,
        &permit.host,
        &report.boot_id,
        observation,
    )
    .unwrap();
    let mut next = stored.record.clone();
    next.release_member(evidence).unwrap();
    client
        .compare_exchange_run_with_authority(
            Some(authority),
            inventory,
            manifest_id,
            run_id,
            &stored.record,
            &next,
        )
        .await
        .unwrap();
}

async fn assert_held_prune_evidence(
    client: &JobClient<'_>,
    authority: &spacedeck_core::token::TokenAuthority,
    inventory: &[Host],
    target: &Fixture,
    members: &[(
        &str,
        &spacedeck_core::run::RunId,
        &spacedeck_core::job::JobId,
        &std::path::Path,
    )],
    expected_state: spacedeck_core::run::RunPermitState,
) {
    for &(manifest_id, run_id, job_id, directory) in members {
        assert!(directory.is_dir(), "prune removed held job {job_id}");
        assert_eq!(
            read_prune_permit(client, authority, inventory, manifest_id, run_id, job_id).await,
            expected_state
        );
        let meta = client.meta(&target.host, job_id).await.unwrap();
        assert_eq!(meta.run_id.as_ref(), Some(run_id));
    }
}

#[tokio::test]
async fn coordinated_resume_requires_a_unique_run_or_an_explicit_selector() {
    use spacedeck_core::run::RunId;
    use spacedeck_core::schedule::ResumeError;
    use spacedeck_core::schedule::{SubmitOptions, prepare_submission, select_coordinated_run};

    let mut fixture_owner = ResumeCapFixture::new("coordinated-selector", 2);
    fixture_owner.fixture_mut().host.local = true;
    let fixture = fixture_owner.fixture();
    let transport = explicit_local_host_transport();
    let client = JobClient::new(&transport);
    let hosts = vec![fixture.host.clone()];
    let resolve = |_: &str| Ok(hosts.clone());
    let limits = spacedeck_core::inventory::Limits::default();
    let authority =
        explicit_run_authority(&client, &fixture.host, "coordinated-selector-test").await;
    let manifest_text = r#"
[manifest]
name = "coordinated-selector"
on = "sandbox"

[matrix]
seed = ["only"]

[job]
command = ["true"]
"#;

    // Legacy name-path copies remain readable but cannot select a placement run.
    client
        .store_manifest(&fixture.host, "coordinated-selector", manifest_text)
        .await
        .unwrap();
    let legacy = select_coordinated_run(&client, &authority, &hosts, "coordinated-selector", None)
        .await
        .unwrap_err();
    assert!(
        matches!(&legacy, ResumeError::LegacyPlacementRefused { .. }),
        "expected refusal of a legacy manifest without coordinated run sidecars, got {legacy:?}"
    );

    let prepared = prepare_submission(manifest_text, None, None, &limits, &resolve).unwrap();
    let options = SubmitOptions {
        drain_to_completion: true,
        ..SubmitOptions::default()
    };
    let first_run_id =
        submit_successful_selector_run(&client, &prepared, &options, &authority, &hosts).await;
    let second_run_id =
        submit_successful_selector_run(&client, &prepared, &options, &authority, &hosts).await;
    assert_ne!(
        first_run_id, second_run_id,
        "independent submissions shared a run ID"
    );

    let ambiguous =
        select_coordinated_run(&client, &authority, &hosts, "coordinated-selector", None)
            .await
            .unwrap_err();
    assert!(matches!(
        &ambiguous,
        ResumeError::AmbiguousRuns { run_ids, .. }
            if run_ids.len() == 2 && run_ids.contains(&first_run_id) && run_ids.contains(&second_run_id)
    ));

    let selected = select_coordinated_run(
        &client,
        &authority,
        &hosts,
        "coordinated-selector",
        Some(&first_run_id),
    )
    .await
    .unwrap();
    assert_eq!(selected.record.run_id, first_run_id);
    assert_eq!(selected.snapshot, manifest_text.as_bytes());

    let unknown = RunId::parse("f".repeat(64)).unwrap();
    let error = select_coordinated_run(
        &client,
        &authority,
        &hosts,
        "coordinated-selector",
        Some(&unknown),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, ResumeError::UnknownRun { run_id, .. } if run_id == unknown));

    let root = fixture.root.clone();
    fixture_owner.cleanup_proven();
    drop(fixture_owner);
    assert!(
        !root.exists(),
        "coordinated selector fixture remained after clean jobs"
    );
}

async fn await_resume_cap_settled(
    client: &JobClient<'_>,
    host: &Host,
    id: &spacedeck_core::job::JobId,
) -> JobStatus {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut last = None;
    while Instant::now() < deadline {
        let report = client
            .poll_scoped(
                host,
                std::slice::from_ref(id),
                spacedeck_core::launch::PollScope::All,
            )
            .await
            .unwrap();
        if let Some(observation) = report.jobs.iter().find(|job| &job.id == id) {
            last = Some(observation.clone());
            if observation.status.is_terminal()
                && !observation.group_alive
                && !observation.supervisor_alive
                && observation.liveness_error.is_none()
            {
                return observation.status.clone();
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("job did not reach proven terminal cleanup: {last:?}");
}

#[allow(
    clippy::too_many_lines,
    reason = "the regression keeps launch, held-cap observation, release, and cleanup assertions together"
)]
#[tokio::test]
async fn resume_counts_existing_active_points_toward_max_parallel() {
    use spacedeck_core::schedule::{
        SubmitOptions, SubmittedSubmission, find_coordinated_resumption, prepare_submission,
        resume_coordinated_manifest, submit_prepared_with_run_authority,
    };

    let mut fixture_owner = ResumeCapFixture::new("resume-cap", 4);
    fixture_owner.fixture_mut().host.local = true;
    let fixture = fixture_owner.fixture();
    let transport = TerminalResumePollTrace::new();
    let client = JobClient::new(&transport);
    let release_path = fixture.root.join("resume.release");
    let first_started = fixture.root.join("first.started");
    let pending_started = fixture.root.join("pending.started");
    let mut release = ResumeCapRelease::new(release_path.clone());
    let barrier_ticks = (Duration::from_secs(30).as_millis() * 3).div_ceil(20);
    let manifest_text = format!(
        r#"
[manifest]
name = "resume-cap"
on = "sandbox"
max_parallel = 1

[matrix]
seed = ["first", "pending"]

[job]
command = ["sh", "-c", "touch \"$1\"; i=0; while [ ! -e \"$2\" ]; do [ \"$i\" -lt \"$3\" ] || exit 124; sleep 0.02; i=$((i + 1)); done", "sh", "{}/{{seed}}.started", "{}", "{}"]
tag = "s{{seed}}"
"#,
        fixture.root.display(),
        release_path.display(),
        barrier_ticks
    );
    let hosts = vec![fixture.host.clone()];
    let resolve = |_: &str| Ok(hosts.clone());
    let limits = spacedeck_core::inventory::Limits::default();
    let prepared = prepare_submission(&manifest_text, None, None, &limits, &resolve).unwrap();
    let authority = explicit_run_authority(&client, &fixture.host, "resume-cap-test").await;
    let submitted = submit_prepared_with_run_authority(
        &client,
        &prepared,
        &SubmitOptions::default(),
        &authority,
        &hosts,
        &spacedeck_core::schedule::SilentObserver,
    )
    .await
    .unwrap();
    let run_id = submitted.run_id;
    let first_id = match submitted.outcome {
        SubmittedSubmission::Matrix(report) => report
            .report
            .running
            .first()
            .expect("coordinated submit did not leave its first point running")
            .id
            .clone(),
        other => panic!("expected a coordinated matrix submission, got {other:?}"),
    };
    transport.set_target(first_id.to_string());

    let started_deadline = Instant::now() + Duration::from_secs(10);
    while !first_started.exists() && Instant::now() < started_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        first_started.exists(),
        "first point did not reach its barrier"
    );
    let first_status = client.status(&fixture.host, &first_id).await.unwrap();
    assert!(
        !first_status.is_terminal(),
        "first point ended before resume: {first_status:?}"
    );

    let occupancy = client.occupancy(&fixture.host).await.unwrap();
    assert_eq!(occupancy.free(), 3, "fixture must leave spare host slots");
    let resumption = find_coordinated_resumption(
        &client,
        &authority,
        &hosts,
        "resume-cap",
        Some(&run_id),
        None,
        &limits,
        &resolve,
        4,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        resumption.inner.existing.len(),
        1,
        "active point not discovered"
    );
    assert_eq!(
        resumption.inner.remaining.len(),
        1,
        "pending point not discovered"
    );
    assert_eq!(resumption.inner.max_parallel, 1);

    let first_resume = resume_coordinated_manifest(
        &client,
        &resumption,
        &SubmitOptions {
            run_id: Some(run_id.clone()),
            ..SubmitOptions::default()
        },
        &authority,
        &hosts,
        &spacedeck_core::schedule::SilentObserver,
    )
    .await
    .unwrap();
    let first_resume = first_resume.report;
    let placed_while_held: Vec<_> = first_resume
        .running
        .iter()
        .map(|job| job.id.clone())
        .collect();
    let report_has_no_placements =
        first_resume.finished.is_empty() && first_resume.running.is_empty();

    let pending_started_while_held = pending_started.exists();
    release.release().unwrap();
    assert_eq!(
        await_resume_cap_settled(&client, &fixture.host, &first_id).await,
        JobStatus::Exited(0)
    );
    for id in &placed_while_held {
        assert_eq!(
            await_resume_cap_settled(&client, &fixture.host, id).await,
            JobStatus::Exited(0),
            "premature resumed point did not clean up"
        );
    }

    let placed_nothing_while_held = report_has_no_placements && !pending_started_while_held;

    if placed_nothing_while_held {
        let after_terminal = find_coordinated_resumption(
            &client,
            &authority,
            &hosts,
            "resume-cap",
            Some(&run_id),
            None,
            &limits,
            &resolve,
            4,
            None,
        )
        .await
        .unwrap();
        assert_eq!(after_terminal.inner.remaining.len(), 1);
        let stored_before_resume = client
            .read_run_with_authority(Some(&authority), &hosts, "resume-cap", &run_id)
            .await
            .unwrap();
        let held_permit = stored_before_resume
            .record
            .permits
            .iter()
            .find(|permit| permit.job_id == first_id.to_string())
            .expect("terminal existing point lost its run permit before fresh resume evidence");
        assert_eq!(
            held_permit.state,
            spacedeck_core::run::RunPermitState::Submitted
        );
        transport.reset_quiescent_polls();
        let progress = resume_coordinated_manifest(
            &client,
            &after_terminal,
            &SubmitOptions {
                drain_to_completion: true,
                run_id: Some(run_id.clone()),
                ..SubmitOptions::default()
            },
            &authority,
            &hosts,
            &spacedeck_core::schedule::SilentObserver,
        )
        .await
        .unwrap();
        assert!(
            transport.quiescent_polls() > 0,
            "resume did not freshly observe terminal, group-dead, supervisor-dead evidence"
        );
        let stored_after_resume = client
            .read_run_with_authority(Some(&authority), &hosts, "resume-cap", &run_id)
            .await
            .unwrap();
        let released_permit = stored_after_resume
            .record
            .permits
            .iter()
            .find(|permit| permit.job_id == first_id.to_string())
            .expect("terminal existing point permit tombstone disappeared");
        assert_eq!(
            released_permit.state,
            spacedeck_core::run::RunPermitState::Released
        );
        let progress = progress.report;
        assert_eq!(progress.succeeded(), 1, "pending point failed to progress");
        assert!(
            pending_started.exists(),
            "pending point never reached its barrier"
        );
        assert_eq!(
            await_resume_cap_settled(&client, &fixture.host, &progress.finished[0].id).await,
            JobStatus::Exited(0)
        );
    }

    let fixture_root = fixture.root.clone();
    fixture_owner.cleanup_proven();
    drop(fixture_owner);
    assert!(
        !fixture_root.exists(),
        "owned resume fixture directory remained after proven process cleanup"
    );
    assert!(
        placed_nothing_while_held,
        "resume placed a pending point while the existing point was active: {first_resume:?}"
    );
}

/// Counts only fresh poll reports that prove a selected job terminal and fully
/// quiescent. The test resets this immediately before resume, after discovery
/// has already observed terminal state.
struct TerminalResumePollTrace {
    inner: spacedeck_core::HostTransport,
    target: std::sync::Mutex<Option<String>>,
    quiescent_polls: std::sync::atomic::AtomicUsize,
}

impl TerminalResumePollTrace {
    fn new() -> Self {
        Self {
            inner: explicit_local_host_transport(),
            target: std::sync::Mutex::new(None),
            quiescent_polls: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn set_target(&self, id: String) {
        *self.target.lock().unwrap() = Some(id);
    }

    fn reset_quiescent_polls(&self) {
        self.quiescent_polls
            .store(0, std::sync::atomic::Ordering::Release);
    }

    fn quiescent_polls(&self) -> usize {
        self.quiescent_polls
            .load(std::sync::atomic::Ordering::Acquire)
    }
}

impl spacedeck_core::transport::Transport for TerminalResumePollTrace {
    fn approval_identity(
        &self,
        host: &Host,
    ) -> Result<serde_json::Value, spacedeck_core::transport::TransportError> {
        spacedeck_core::transport::Transport::approval_identity(&self.inner, host)
    }

    fn wire_command_for<'a>(
        &'a self,
        host: &'a Host,
        wire: &'a spacedeck_core::render::WireCommand,
    ) -> spacedeck_core::transport::BoxFuture<
        'a,
        Result<spacedeck_core::render::WireCommand, spacedeck_core::transport::TransportError>,
    > {
        spacedeck_core::transport::Transport::wire_command_for(&self.inner, host, wire)
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> spacedeck_core::transport::BoxFuture<
        'a,
        Result<spacedeck_core::transport::ExecOutcome, spacedeck_core::transport::TransportError>,
    > {
        Box::pin(async move {
            let is_poll = command
                .split_whitespace()
                .filter_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
                .any(|encoded| {
                    use base64::Engine as _;
                    base64::engine::general_purpose::STANDARD
                        .decode(encoded)
                        .ok()
                        .and_then(|bytes| String::from_utf8(bytes).ok())
                        .is_some_and(|script| {
                            script.contains("sd_report() {")
                                && script.contains("SD_SUPERVISOR_RESULT")
                        })
                });
            let outcome = self.inner.exec(host, command, stdin).await?;
            if is_poll
                && let Some(target) = self.target.lock().unwrap().as_deref()
                && spacedeck_core::job::PollReport::parse_complete(&outcome.stdout)
                    .ok()
                    .is_some_and(|report| {
                        report.jobs.iter().any(|observation| {
                            observation.id.to_string() == target
                                && observation.status.is_terminal()
                                && !observation.group_alive
                                && !observation.supervisor_alive
                                && observation.liveness_error.is_none()
                        })
                    })
            {
                self.quiescent_polls
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            }
            Ok(outcome)
        })
    }
}

struct ResumeCapPollTrace {
    inner: spacedeck_core::HostTransport,
    alpha_unavailable: std::sync::atomic::AtomicBool,
    gated_alpha_polls: std::sync::atomic::AtomicUsize,
    alpha_poll: tokio::sync::mpsc::UnboundedSender<spacedeck_core::transport::ExecOutcome>,
    continue_poll: std::sync::Arc<tokio::sync::Semaphore>,
}

impl spacedeck_core::transport::Transport for ResumeCapPollTrace {
    fn approval_identity(
        &self,
        host: &Host,
    ) -> Result<serde_json::Value, spacedeck_core::transport::TransportError> {
        spacedeck_core::transport::Transport::approval_identity(&self.inner, host)
    }

    fn wire_command_for<'a>(
        &'a self,
        host: &'a Host,
        wire: &'a spacedeck_core::render::WireCommand,
    ) -> spacedeck_core::transport::BoxFuture<
        'a,
        Result<spacedeck_core::render::WireCommand, spacedeck_core::transport::TransportError>,
    > {
        spacedeck_core::transport::Transport::wire_command_for(&self.inner, host, wire)
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> spacedeck_core::transport::BoxFuture<
        'a,
        Result<spacedeck_core::transport::ExecOutcome, spacedeck_core::transport::TransportError>,
    > {
        Box::pin(async move {
            let is_alpha_poll = host.name == "alpha"
                && command
                    .split_whitespace()
                    .filter_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
                    .any(|encoded| {
                        use base64::Engine as _;
                        base64::engine::general_purpose::STANDARD
                            .decode(encoded)
                            .ok()
                            .and_then(|bytes| String::from_utf8(bytes).ok())
                            .is_some_and(|script| {
                                script.contains("sd_report() {")
                                    && script.contains("SD_SUPERVISOR_RESULT")
                            })
                    });
            if is_alpha_poll
                && self
                    .alpha_unavailable
                    .load(std::sync::atomic::Ordering::Acquire)
            {
                return Err(spacedeck_core::transport::TransportError::Unreachable {
                    host: "alpha".to_owned(),
                    message: "simulated excluded-host outage".to_owned(),
                });
            }
            let result = self.inner.exec(host, command, stdin).await;
            if is_alpha_poll
                && self
                    .gated_alpha_polls
                    .fetch_update(
                        std::sync::atomic::Ordering::AcqRel,
                        std::sync::atomic::Ordering::Acquire,
                        |remaining| remaining.checked_sub(1),
                    )
                    .is_ok()
                && let Ok(outcome) = &result
                && self.alpha_poll.send(outcome.clone()).is_ok()
            {
                self.continue_poll
                    .acquire()
                    .await
                    .expect("resume poll continuation was closed")
                    .forget();
            }
            result
        })
    }
}

#[derive(Default)]
struct ResumeCapObserver {
    placed: std::sync::Mutex<Vec<spacedeck_core::schedule::JobOutcome>>,
}

impl ResumeCapObserver {
    fn placed(&self) -> Vec<spacedeck_core::schedule::JobOutcome> {
        self.placed.lock().unwrap().clone()
    }
}

impl spacedeck_core::schedule::DrainObserver for ResumeCapObserver {
    fn placed(&self, outcome: &spacedeck_core::schedule::JobOutcome) {
        self.placed.lock().unwrap().push(outcome.clone());
    }
}

#[allow(
    clippy::too_many_lines,
    reason = "the narrowed-host regression synchronizes two poll boundaries and proves full cleanup"
)]
#[tokio::test]
async fn narrowed_resume_counts_an_active_point_on_a_readable_excluded_host() {
    use spacedeck_core::schedule::{
        SubmitOptions, SubmittedSubmission, find_coordinated_resumption, prepare_submission,
        resume_coordinated_manifest, submit_prepared_with_run_authority,
    };

    let mut alpha_owner = ResumeCapFixture::new("resume-cap-narrow-alpha", 4);
    let mut beta_owner = ResumeCapFixture::new("resume-cap-narrow-beta", 4);
    let alpha = alpha_owner.fixture_mut();
    alpha.host.name = "alpha".to_owned();
    alpha.host.addr = "alpha".to_owned();
    alpha.host.local = true;
    let beta = beta_owner.fixture_mut();
    beta.host.name = "beta".to_owned();
    beta.host.addr = "beta".to_owned();
    beta.host.local = true;

    let release_path = alpha.root.join("resume.release");
    let first_started = alpha.root.join("first.started");
    let pending_started = alpha.root.join("pending.started");
    let mut release = ResumeCapRelease::new(release_path.clone());
    let barrier_ticks = (Duration::from_secs(30).as_millis() * 3).div_ceil(20);
    let manifest_text = format!(
        r#"
[manifest]
name = "resume-cap-narrow"
on = "alpha,beta"
max_parallel = 1

[matrix]
seed = ["first", "pending"]

[job]
command = ["sh", "-c", "touch \"$1\"; i=0; while [ ! -e \"$2\" ]; do [ \"$i\" -lt \"$3\" ] || exit 124; sleep 0.02; i=$((i + 1)); done", "sh", "{}/{{seed}}.started", "{}", "{}"]
tag = "s{{seed}}"
"#,
        alpha.root.display(),
        release_path.display(),
        barrier_ticks
    );
    let hosts = vec![alpha.host.clone(), beta.host.clone()];
    let resolve = |expression: &str| match expression {
        "alpha,beta" => Ok(hosts.clone()),
        "beta" => Ok(vec![beta.host.clone()]),
        other => Err(format!("unexpected host expression {other:?}")),
    };
    let limits = spacedeck_core::inventory::Limits::default();
    let prepared = prepare_submission(&manifest_text, None, None, &limits, &resolve).unwrap();
    let (alpha_poll_tx, mut alpha_poll_rx) = tokio::sync::mpsc::unbounded_channel();
    let continue_poll = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    let transport = ResumeCapPollTrace {
        inner: explicit_local_host_transport(),
        alpha_unavailable: std::sync::atomic::AtomicBool::new(false),
        gated_alpha_polls: std::sync::atomic::AtomicUsize::new(0),
        alpha_poll: alpha_poll_tx,
        continue_poll: continue_poll.clone(),
    };
    let client = JobClient::new(&transport);
    let authority = explicit_run_authority(&client, &alpha.host, "resume-cap-narrow-test").await;
    let submitted = submit_prepared_with_run_authority(
        &client,
        &prepared,
        &SubmitOptions::default(),
        &authority,
        &hosts,
        &spacedeck_core::schedule::SilentObserver,
    )
    .await
    .unwrap();
    let run_id = submitted.run_id;
    let first_id = match submitted.outcome {
        SubmittedSubmission::Matrix(report) => report
            .report
            .running
            .first()
            .expect("coordinated submit did not leave its first point running")
            .id
            .clone(),
        other => panic!("expected a coordinated matrix submission, got {other:?}"),
    };

    let started_deadline = Instant::now() + Duration::from_secs(10);
    while !first_started.exists() && Instant::now() < started_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        first_started.exists(),
        "alpha point did not reach its barrier"
    );
    let first_status = client.status(&alpha.host, &first_id).await.unwrap();
    assert!(
        !first_status.is_terminal(),
        "alpha point ended before narrowed resume: {first_status:?}"
    );
    assert_eq!(client.occupancy(&alpha.host).await.unwrap().free(), 3);
    assert_eq!(client.occupancy(&beta.host).await.unwrap().free(), 4);

    let resumption = find_coordinated_resumption(
        &client,
        &authority,
        &hosts,
        "resume-cap-narrow",
        Some(&run_id),
        None,
        &limits,
        &resolve,
        4,
        Some("beta"),
    )
    .await
    .unwrap();
    assert_eq!(resumption.inner.existing.len(), 1);
    assert_eq!(resumption.inner.existing[0].0, "alpha");
    assert_eq!(resumption.inner.remaining.len(), 1);
    assert_eq!(
        resumption
            .inner
            .hosts
            .iter()
            .map(|host| host.name.as_str())
            .collect::<Vec<_>>(),
        vec!["beta"]
    );
    assert!(resumption.inner.unread_excluded.is_empty());

    let observer = ResumeCapObserver::default();
    let options = SubmitOptions {
        drain_to_completion: true,
        run_id: Some(run_id.clone()),
        ..SubmitOptions::default()
    };
    transport
        .gated_alpha_polls
        .store(2, std::sync::atomic::Ordering::Release);
    let resume = resume_coordinated_manifest(
        &client,
        &resumption,
        &options,
        &authority,
        &hosts,
        &observer,
    );
    tokio::pin!(resume);
    let mut completed_early = None;
    let first_alpha_poll = tokio::select! {
        result = &mut resume => {
            completed_early = Some(result.map(|report| report.report));
            None
        }
        signal = tokio::time::timeout(Duration::from_secs(30), alpha_poll_rx.recv()) =>
            signal.ok().flatten(),
    };
    let poll_observation_is_active = first_alpha_poll
        .as_ref()
        .and_then(|outcome| spacedeck_core::job::PollReport::parse_complete(&outcome.stdout).ok())
        .and_then(|report| {
            report
                .jobs
                .into_iter()
                .find(|observation| observation.id == first_id)
        })
        .is_some_and(|observation| {
            !observation.status.is_terminal()
                && observation.group_alive
                && observation.supervisor_alive
                && observation.liveness_error.is_none()
        });
    let pending_started_after_first_poll = pending_started.exists();
    let placed_after_first_poll = observer.placed();
    let mut second_alpha_poll = None;
    if first_alpha_poll.is_some() && completed_early.is_none() {
        // Let the scheduler consume the active observation and pass through a
        // placement round, while alpha's payload remains held. The next poll
        // is the deterministic boundary for checking retained capacity.
        continue_poll.add_permits(1);
        second_alpha_poll = tokio::select! {
            result = &mut resume => {
            completed_early = Some(result.map(|report| report.report));
                None
            }
            signal = tokio::time::timeout(Duration::from_secs(30), alpha_poll_rx.recv()) =>
                signal.ok().flatten(),
        };
    }
    let poll_observation_still_active = second_alpha_poll
        .as_ref()
        .and_then(|outcome| spacedeck_core::job::PollReport::parse_complete(&outcome.stdout).ok())
        .and_then(|report| {
            report
                .jobs
                .into_iter()
                .find(|observation| observation.id == first_id)
        })
        .is_some_and(|observation| {
            !observation.status.is_terminal()
                && observation.group_alive
                && observation.supervisor_alive
                && observation.liveness_error.is_none()
        });
    let pending_started_after_second_poll = pending_started.exists();
    let placed_after_second_poll = observer.placed();
    release.release().unwrap();
    // Release both gates even when the second poll timed out or resume
    // completed early, so cleanup can settle any accidentally placed job.
    continue_poll.add_permits(2);
    let resumed_result = if let Some(result) = completed_early {
        result
    } else {
        let Ok(result) = tokio::time::timeout(Duration::from_secs(30), &mut resume).await else {
            let first_now = client
                .poll_scoped(
                    &alpha.host,
                    std::slice::from_ref(&first_id),
                    spacedeck_core::launch::PollScope::All,
                )
                .await
                .map(|report| report.jobs);
            let later = tokio::time::timeout(Duration::from_secs(60), &mut resume)
                .await
                .map(|result| result.map(|report| report.report));
            panic!(
                "resume did not finish after releasing the bounded payload: first poll seen={}, active={poll_observation_is_active}; second poll seen={}, active={poll_observation_still_active}; first now={first_now:?}; pending started={}; placed={:?}; a minute later={later:?}",
                first_alpha_poll.is_some(),
                second_alpha_poll.is_some(),
                pending_started.exists(),
                observer.placed(),
            );
        };
        result.map(|report| report.report)
    };
    let settled_first = await_resume_cap_settled(&client, &alpha.host, &first_id).await;
    let placed = observer.placed();
    for outcome in &placed {
        let host = if outcome.host == "alpha" {
            &alpha.host
        } else {
            &beta.host
        };
        assert_eq!(
            await_resume_cap_settled(&client, host, &outcome.id).await,
            JobStatus::Exited(0),
            "resumed point did not clean up"
        );
    }
    let resumed = resumed_result.unwrap();
    let pending_finished = resumed
        .finished
        .iter()
        .any(|outcome| outcome.index == 1 && outcome.status == JobStatus::Exited(0));
    let no_earlier_placement_replay = placed.iter().all(|outcome| outcome.index != 0);
    // Failed once on CI with nothing to tell which path skipped the launch, so
    // the message carries what the test already observed.
    assert!(
        pending_started.exists(),
        "pending point never reached its barrier: first poll seen={}, active={poll_observation_is_active}; second poll seen={}, active={poll_observation_still_active}; first settled={settled_first:?}; placed={placed:?}; resumed={resumed:?}",
        first_alpha_poll.is_some(),
        second_alpha_poll.is_some(),
    );

    let alpha_root = alpha.root.clone();
    let beta_root = beta.root.clone();
    alpha_owner.cleanup_proven();
    beta_owner.cleanup_proven();
    drop(alpha_owner);
    drop(beta_owner);
    assert!(!alpha_root.exists(), "alpha fixture remained after cleanup");
    assert!(!beta_root.exists(), "beta fixture remained after cleanup");

    assert_eq!(settled_first, JobStatus::Exited(0));
    assert!(
        poll_observation_is_active,
        "resume did not poll the readable excluded host while its point was active"
    );
    assert!(
        !pending_started_after_first_poll && !pending_started_after_second_poll,
        "pending point started on beta while alpha's held point remained active"
    );
    assert!(
        placed_after_first_poll.is_empty() && placed_after_second_poll.is_empty(),
        "resume notified placement while the excluded active point remained active: first={placed_after_first_poll:?}, second={placed_after_second_poll:?}"
    );
    assert!(
        poll_observation_still_active,
        "resume did not retain alpha's active observation through the next poll boundary"
    );
    assert_eq!(
        placed.len(),
        1,
        "resume should place the pending point once"
    );
    assert_eq!(placed[0].index, 1);
    assert!(
        no_earlier_placement_replay,
        "resume replayed the existing point"
    );
    assert!(
        pending_finished,
        "pending point did not finish successfully: {resumed:?}"
    );
}

/// Coordinated discovery refuses an unread excluded host when its submitted
/// permit has no attributable target record; the permit stays held until the
/// host can be read and terminal quiescence is proven.
struct UnreadExcludedRun {
    transport: ResumeCapPollTrace,
    hosts: Vec<Host>,
    authority: spacedeck_core::token::TokenAuthority,
    run_id: spacedeck_core::run::RunId,
    first_id: spacedeck_core::job::JobId,
    alpha_poll_rx: tokio::sync::mpsc::UnboundedReceiver<spacedeck_core::transport::ExecOutcome>,
}

async fn start_unread_excluded_run(
    alpha: &Fixture,
    beta: &Fixture,
    release_path: &std::path::Path,
    first_started: &std::path::Path,
) -> UnreadExcludedRun {
    use spacedeck_core::schedule::{
        SubmitOptions, SubmittedSubmission, prepare_submission, submit_prepared_with_run_authority,
    };

    let manifest_text = format!(
        r#"
[manifest]
name = "resume-cap-unread"
on = "alpha,beta"
max_parallel = 1

[matrix]
seed = ["first", "pending"]

[job]
command = ["sh", "-c", "touch \"$1/{{seed}}.started\"; i=0; while [ ! -e \"$2\" ]; do [ \"$i\" -lt \"$3\" ] || exit 124; sleep 0.02; i=$((i + 1)); done", "sh", "{}", "{}", "{}"]
tag = "s{{seed}}"
"#,
        alpha.root.display(),
        release_path.display(),
        (Duration::from_secs(30).as_millis() * 3).div_ceil(20)
    );
    let hosts = vec![alpha.host.clone(), beta.host.clone()];
    let resolve = |expression: &str| match expression {
        "alpha,beta" => Ok(hosts.clone()),
        "beta" => Ok(vec![beta.host.clone()]),
        other => Err(format!("unexpected host expression {other:?}")),
    };
    let limits = spacedeck_core::inventory::Limits::default();
    let prepared = prepare_submission(&manifest_text, None, None, &limits, &resolve).unwrap();
    let (alpha_poll_tx, alpha_poll_rx) = tokio::sync::mpsc::unbounded_channel();
    let transport = ResumeCapPollTrace {
        inner: explicit_local_host_transport(),
        alpha_unavailable: std::sync::atomic::AtomicBool::new(false),
        gated_alpha_polls: std::sync::atomic::AtomicUsize::new(0),
        alpha_poll: alpha_poll_tx,
        continue_poll: std::sync::Arc::new(tokio::sync::Semaphore::new(0)),
    };
    let client = JobClient::new(&transport);
    let authority = explicit_run_authority(&client, &beta.host, "resume-cap-unread-test").await;
    let submitted = submit_prepared_with_run_authority(
        &client,
        &prepared,
        &SubmitOptions::default(),
        &authority,
        &hosts,
        &spacedeck_core::schedule::SilentObserver,
    )
    .await
    .unwrap();
    let run_id = submitted.run_id;
    let (first_id, first_host) = match submitted.outcome {
        SubmittedSubmission::Matrix(report) => {
            let first = report
                .report
                .running
                .first()
                .expect("coordinated submit did not leave its first point running");
            (first.id.clone(), first.host.clone())
        }
        other => panic!("expected a coordinated matrix submission, got {other:?}"),
    };
    assert_eq!(
        first_host, "alpha",
        "fixture expects the first candidate to win"
    );

    let started_deadline = Instant::now() + Duration::from_secs(10);
    while !first_started.exists() && Instant::now() < started_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        first_started.exists(),
        "excluded alpha point did not reach its barrier"
    );
    UnreadExcludedRun {
        transport,
        hosts,
        authority,
        run_id,
        first_id,
        alpha_poll_rx,
    }
}

async fn assert_unread_discovery_refuses(
    transport: &ResumeCapPollTrace,
    client: &JobClient<'_>,
    authority: &spacedeck_core::token::TokenAuthority,
    hosts: &[Host],
    run_id: &spacedeck_core::run::RunId,
    pending_started: &std::path::Path,
    alpha_poll_rx: &mut tokio::sync::mpsc::UnboundedReceiver<
        spacedeck_core::transport::ExecOutcome,
    >,
) {
    use spacedeck_core::schedule::{ResumeError, find_coordinated_resumption};

    let resolve = |expression: &str| match expression {
        "alpha,beta" => Ok(hosts.to_vec()),
        "beta" => Ok(hosts
            .iter()
            .filter(|host| host.name == "beta")
            .cloned()
            .collect()),
        other => Err(format!("unexpected host expression {other:?}")),
    };
    let limits = spacedeck_core::inventory::Limits::default();
    transport
        .alpha_unavailable
        .store(true, std::sync::atomic::Ordering::Release);
    let discovery = find_coordinated_resumption(
        client,
        authority,
        hosts,
        "resume-cap-unread",
        Some(run_id),
        None,
        &limits,
        &resolve,
        4,
        Some("beta"),
    )
    .await;
    let Err(refusal) = discovery else {
        panic!("unattributable submitted permit must fail closed")
    };
    assert!(
        matches!(
            &refusal,
            ResumeError::Stored { host, detail }
                if host == "alpha"
                    && detail.contains("submitted run member")
                    && detail.contains("no attributable target record")
        ),
        "unexpected strict-discovery refusal: {refusal:?}"
    );
    assert!(
        !pending_started.exists(),
        "unread excluded permit was discarded"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), alpha_poll_rx.recv())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_narrowed_coordinated_resume_keeps_a_permit_for_an_unread_excluded_host() {
    use spacedeck_core::run::RunPermitState;

    let mut alpha_owner = ResumeCapFixture::new("resume-cap-unread-alpha", 4);
    let mut beta_owner = ResumeCapFixture::new("resume-cap-unread-beta", 4);
    let alpha = alpha_owner.fixture_mut();
    alpha.host.name = "alpha".to_owned();
    alpha.host.addr = "alpha".to_owned();
    alpha.host.local = true;
    let beta = beta_owner.fixture_mut();
    beta.host.name = "beta".to_owned();
    beta.host.addr = "beta".to_owned();
    beta.host.local = true;

    let release_path = alpha.root.join("resume.release");
    let first_started = alpha.root.join("first.started");
    let pending_started = alpha.root.join("pending.started");
    let mut release = ResumeCapRelease::new(release_path.clone());
    let started = start_unread_excluded_run(alpha, beta, &release_path, &first_started).await;
    let UnreadExcludedRun {
        transport,
        hosts,
        authority,
        run_id,
        first_id,
        mut alpha_poll_rx,
    } = started;
    let client = JobClient::new(&transport);
    assert_unread_discovery_refuses(
        &transport,
        &client,
        &authority,
        &hosts,
        &run_id,
        &pending_started,
        &mut alpha_poll_rx,
    )
    .await;

    let stored = client
        .read_run_with_authority(Some(&authority), &hosts, "resume-cap-unread", &run_id)
        .await
        .unwrap();
    let permit = stored
        .record
        .permits
        .iter()
        .find(|permit| permit.job_id == first_id.to_string())
        .expect("the active member permit disappeared");
    assert_eq!(permit.host, "alpha");
    assert_eq!(permit.state, RunPermitState::Submitted);

    transport
        .alpha_unavailable
        .store(false, std::sync::atomic::Ordering::Release);
    let underlying = JobClient::new(&transport.inner);
    let observed = underlying
        .poll_scoped(
            &alpha.host,
            std::slice::from_ref(&first_id),
            spacedeck_core::launch::PollScope::All,
        )
        .await
        .unwrap();
    assert!(
        observed.jobs.iter().any(|observation| {
            observation.id == first_id
                && !observation.status.is_terminal()
                && observation.group_alive
                && observation.supervisor_alive
                && observation.liveness_error.is_none()
        }),
        "the pinned alpha job was not still live after strict discovery refused"
    );
    release.release().unwrap();
    assert_eq!(
        await_resume_cap_settled(&underlying, &alpha.host, &first_id).await,
        JobStatus::Exited(0)
    );
    let alpha_root = alpha.root.clone();
    let beta_root = beta.root.clone();
    alpha_owner.cleanup_proven();
    beta_owner.cleanup_proven();
    drop(alpha_owner);
    drop(beta_owner);
    assert!(!alpha_root.exists(), "alpha fixture remained after cleanup");
    assert!(!beta_root.exists(), "beta fixture remained after cleanup");
}

struct ResumeCapPartialOutageTransport {
    inner: spacedeck_core::HostTransport,
    beta_unavailable: std::sync::atomic::AtomicBool,
    alpha_poll_answers: std::sync::atomic::AtomicUsize,
    beta_poll_failures: std::sync::atomic::AtomicUsize,
}

impl spacedeck_core::transport::Transport for ResumeCapPartialOutageTransport {
    fn approval_identity(
        &self,
        host: &Host,
    ) -> Result<serde_json::Value, spacedeck_core::transport::TransportError> {
        spacedeck_core::transport::Transport::approval_identity(&self.inner, host)
    }

    fn wire_command_for<'a>(
        &'a self,
        host: &'a Host,
        wire: &'a spacedeck_core::render::WireCommand,
    ) -> spacedeck_core::transport::BoxFuture<
        'a,
        Result<spacedeck_core::render::WireCommand, spacedeck_core::transport::TransportError>,
    > {
        spacedeck_core::transport::Transport::wire_command_for(&self.inner, host, wire)
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> spacedeck_core::transport::BoxFuture<
        'a,
        Result<spacedeck_core::transport::ExecOutcome, spacedeck_core::transport::TransportError>,
    > {
        Box::pin(async move {
            let is_poll = command
                .split_whitespace()
                .filter_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
                .any(|encoded| {
                    use base64::Engine as _;
                    base64::engine::general_purpose::STANDARD
                        .decode(encoded)
                        .ok()
                        .and_then(|bytes| String::from_utf8(bytes).ok())
                        .is_some_and(|script| {
                            script.contains("sd_report() {")
                                && script.contains("SD_SUPERVISOR_RESULT")
                        })
                });
            if is_poll
                && host.name == "beta"
                && self
                    .beta_unavailable
                    .load(std::sync::atomic::Ordering::Acquire)
            {
                self.beta_poll_failures
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                return Err(spacedeck_core::transport::TransportError::Unreachable {
                    host: host.name.clone(),
                    message: "simulated outage after resume discovery".to_owned(),
                });
            }
            let result = self.inner.exec(host, command, stdin).await;
            if is_poll && host.name == "alpha" && result.is_ok() {
                self.alpha_poll_answers
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            }
            result
        })
    }
}

/// A partial observation outage after coordinated discovery must refuse before
/// placement while retaining both active points and their durable permits.
#[allow(
    clippy::too_many_lines,
    reason = "the partial-outage regression checks discovery, bounded drain refusal, and safe cleanup"
)]
#[tokio::test]
async fn resume_keeps_earlier_capacity_when_one_prior_host_goes_unreachable() {
    use spacedeck_core::run::RunPermitState;
    use spacedeck_core::schedule::{
        SubmitOptions, SubmittedSubmission, find_coordinated_resumption, prepare_submission,
        resume_coordinated_manifest, submit_prepared_with_run_authority,
    };

    let mut alpha_owner = ResumeCapFixture::new("resume-cap-outage-alpha", 4);
    let mut beta_owner = ResumeCapFixture::new("resume-cap-outage-beta", 1);
    let alpha = alpha_owner.fixture_mut();
    alpha.host.name = "alpha".to_owned();
    alpha.host.addr = "alpha".to_owned();
    alpha.host.local = true;
    let beta = beta_owner.fixture_mut();
    beta.host.name = "beta".to_owned();
    beta.host.addr = "beta".to_owned();
    beta.host.local = true;

    // HostTransport routes both explicitly local hosts on this machine, so both commands can
    // use alpha's scratch root for marker coordination while keeping separate
    // target state roots.
    let marker_root = alpha.root.clone();
    let barrier_ticks = (Duration::from_secs(30).as_millis() * 3).div_ceil(20);
    let manifest_text = format!(
        r#"
[manifest]
name = "resume-cap-outage"
on = "alpha,beta"
max_parallel = 2

[matrix]
seed = ["alpha", "beta", "pending"]

[job]
command = ["sh", "-c", "touch \"$1/{{seed}}.started\"; i=0; while [ ! -e \"$1/{{seed}}.release\" ]; do [ \"$i\" -lt \"$2\" ] || exit 124; sleep 0.02; i=$((i + 1)); done", "sh", "{}", "{}"]
tag = "s{{seed}}"
"#,
        marker_root.display(),
        barrier_ticks
    );
    let release_alpha_path = marker_root.join("alpha.release");
    let release_beta_path = marker_root.join("beta.release");
    let release_pending_path = marker_root.join("pending.release");
    let mut release_alpha = ResumeCapRelease::new(release_alpha_path.clone());
    let mut release_beta = ResumeCapRelease::new(release_beta_path.clone());
    let mut release_pending = ResumeCapRelease::new(release_pending_path.clone());
    let alpha_started = marker_root.join("alpha.started");
    let beta_started = marker_root.join("beta.started");
    let pending_started = marker_root.join("pending.started");

    let hosts = vec![alpha.host.clone(), beta.host.clone()];
    let resolve = |expression: &str| match expression {
        "alpha,beta" => Ok(hosts.clone()),
        other => Err(format!("unexpected host expression {other:?}")),
    };
    let limits = spacedeck_core::inventory::Limits::default();
    let prepared = prepare_submission(&manifest_text, None, None, &limits, &resolve).unwrap();
    let transport = ResumeCapPartialOutageTransport {
        inner: explicit_local_host_transport(),
        beta_unavailable: std::sync::atomic::AtomicBool::new(false),
        alpha_poll_answers: std::sync::atomic::AtomicUsize::new(0),
        beta_poll_failures: std::sync::atomic::AtomicUsize::new(0),
    };
    let client = JobClient::new(&transport);
    let authority = explicit_run_authority(&client, &alpha.host, "resume-cap-outage-test").await;
    let submitted = submit_prepared_with_run_authority(
        &client,
        &prepared,
        &SubmitOptions::default(),
        &authority,
        &hosts,
        &spacedeck_core::schedule::SilentObserver,
    )
    .await
    .unwrap();
    let run_id = submitted.run_id;
    let earlier = match submitted.outcome {
        SubmittedSubmission::Matrix(report) => report
            .report
            .running
            .iter()
            .map(|outcome| {
                let host = hosts
                    .iter()
                    .find(|host| host.name == outcome.host)
                    .expect("submitted point host was outside the fixture inventory")
                    .clone();
                (host, outcome.id.clone())
            })
            .collect::<Vec<_>>(),
        other => panic!("expected a coordinated matrix submission, got {other:?}"),
    };

    let started_deadline = Instant::now() + Duration::from_secs(10);
    while (!alpha_started.exists() || !beta_started.exists()) && Instant::now() < started_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let both_reached_barriers = alpha_started.exists() && beta_started.exists();
    let resumption = find_coordinated_resumption(
        &client,
        &authority,
        &hosts,
        "resume-cap-outage",
        Some(&run_id),
        None,
        &limits,
        &resolve,
        1,
        None,
    )
    .await
    .unwrap();
    let discovery_hosts: std::collections::BTreeSet<_> = resumption
        .inner
        .existing
        .iter()
        .map(|(host, _, _)| host.as_str())
        .collect();
    let discovery_counts_both = resumption.inner.existing.len() == 2
        && resumption.inner.remaining.len() == 1
        && resumption.inner.max_parallel == 2
        && discovery_hosts == ["alpha", "beta"].into_iter().collect();
    // Beta's one slot forces the scheduler to put the second active point on
    // alpha, where three free slots remain: enough for the queued point.
    let readable_host_has_spare_slots = client.occupancy(&alpha.host).await.unwrap().free() == 3
        && client.occupancy(&beta.host).await.unwrap().free() == 0;

    // Discovery has proved both old points. The outage begins only now, so
    // resume's required fresh discovery must refuse without placing the queue.
    transport
        .alpha_poll_answers
        .store(0, std::sync::atomic::Ordering::Release);
    transport
        .beta_poll_failures
        .store(0, std::sync::atomic::Ordering::Release);
    transport
        .beta_unavailable
        .store(true, std::sync::atomic::Ordering::Release);
    let observer = ResumeCapObserver::default();
    let options = SubmitOptions {
        drain_to_completion: true,
        run_id: Some(run_id.clone()),
        ..SubmitOptions::default()
    };
    let resume = resume_coordinated_manifest(
        &client,
        &resumption,
        &options,
        &authority,
        &hosts,
        &observer,
    );
    tokio::pin!(resume);
    // This is a fail-safe bound, not a sleep. Fresh strict discovery should
    // return the typed unread-host refusal before the drain starts.
    let first_result = tokio::time::timeout(Duration::from_secs(30), &mut resume).await;
    let exceeded_return_bound = first_result.is_err();
    let mut resumed_result = first_result.ok();
    if exceeded_return_bound {
        // Unwind any regression that failed to return, then give its in-flight
        // future a bounded opportunity to observe the released workload.
        transport
            .beta_unavailable
            .store(false, std::sync::atomic::Ordering::Release);
        release_alpha.release().unwrap();
        release_beta.release().unwrap();
        release_pending.release().unwrap();
        resumed_result = tokio::time::timeout(Duration::from_secs(30), &mut resume)
            .await
            .ok();
    }

    let underlying = JobClient::new(&transport.inner);
    let mut active_observations = Vec::new();
    for (host, id) in &earlier {
        let report = underlying
            .poll_scoped(
                host,
                std::slice::from_ref(id),
                spacedeck_core::launch::PollScope::All,
            )
            .await
            .unwrap();
        active_observations.push(report.jobs.iter().any(|observation| {
            observation.id == *id
                && !observation.status.is_terminal()
                && observation.group_alive
                && observation.supervisor_alive
                && observation.liveness_error.is_none()
        }));
    }
    let both_active_before_release =
        active_observations.len() == 2 && active_observations.iter().all(|active| *active);
    let pending_never_started = !pending_started.exists();
    let placements_before_release = observer.placed();
    let alpha_answers = transport
        .alpha_poll_answers
        .load(std::sync::atomic::Ordering::Acquire);
    let beta_failures = transport
        .beta_poll_failures
        .load(std::sync::atomic::Ordering::Acquire);
    let stored_after_refusal = client
        .read_run_with_authority(Some(&authority), &hosts, "resume-cap-outage", &run_id)
        .await
        .unwrap();
    let permits_still_submitted = earlier.iter().all(|(host, id)| {
        stored_after_refusal.record.permits.iter().any(|permit| {
            permit.host == host.name
                && permit.job_id == id.to_string()
                && permit.state == RunPermitState::Submitted
        })
    });

    transport
        .beta_unavailable
        .store(false, std::sync::atomic::Ordering::Release);
    release_alpha.release().unwrap();
    release_beta.release().unwrap();
    release_pending.release().unwrap();
    // This bound derives from the shell's fail-safe and job helper.
    let settled_earlier = tokio::time::timeout(Duration::from_secs(30), async {
        for (host, id) in &earlier {
            if await_resume_cap_settled(&underlying, host, id).await != JobStatus::Exited(0) {
                return false;
            }
        }
        true
    })
    .await
    .unwrap_or(false);

    let placed = observer.placed();
    let mut settled_placed = true;
    for outcome in &placed {
        let host = if outcome.host == "alpha" {
            &alpha.host
        } else {
            &beta.host
        };
        settled_placed &=
            await_resume_cap_settled(&underlying, host, &outcome.id).await == JobStatus::Exited(0);
    }
    let resume_refused_for_beta = matches!(
        resumed_result.as_ref(),
        Some(Err(spacedeck_core::schedule::CoordinatedResumeError::Identity { detail, .. }))
            if detail.contains("beta") && detail.contains("could not be read")
    );
    let no_cancel_or_place = placements_before_release.is_empty() && placed.is_empty();

    let alpha_root = alpha.root.clone();
    let beta_root = beta.root.clone();
    let cleanup_proven = settled_earlier && settled_placed;
    if cleanup_proven {
        alpha_owner.cleanup_proven();
        beta_owner.cleanup_proven();
    }
    drop(alpha_owner);
    drop(beta_owner);
    if cleanup_proven {
        assert!(!alpha_root.exists(), "alpha fixture remained after cleanup");
        assert!(!beta_root.exists(), "beta fixture remained after cleanup");
    } else {
        assert!(
            alpha_root.exists() && beta_root.exists(),
            "unsettled fixture roots were removed before cleanup was proven"
        );
    }

    assert!(
        both_reached_barriers,
        "earlier points missed their barriers"
    );
    assert!(
        discovery_counts_both,
        "discovery did not count both active points"
    );
    assert!(
        readable_host_has_spare_slots,
        "fixture did not leave alpha capacity for the queued point while beta held its permit"
    );
    assert!(
        !exceeded_return_bound,
        "partial outage did not return within 30s"
    );
    assert!(
        alpha_answers > 0,
        "the readable alpha host never answered a poll"
    );
    assert!(
        beta_failures >= 1,
        "fresh strict discovery did not observe the beta outage"
    );
    assert!(
        pending_never_started,
        "pending point started during partial outage"
    );
    assert!(
        both_active_before_release,
        "resume cancelled or lost either held job"
    );
    assert!(
        no_cancel_or_place,
        "resume reported placement while budget was full"
    );
    assert!(
        permits_still_submitted,
        "strict resume refusal released or lost a held run permit"
    );
    assert!(
        resume_refused_for_beta,
        "strict resume did not refuse the unread beta host: {resumed_result:?}"
    );
    assert!(
        settled_earlier && settled_placed,
        "owned jobs did not cleanly settle"
    );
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

/// Fails the second rank's target-side launch after rank zero has acknowledged.
struct FailSecondGangLaunch {
    inner: LocalTransport,
    beta_launch_failures: std::sync::atomic::AtomicUsize,
    first_acknowledged_job: std::sync::Mutex<Option<String>>,
}

impl FailSecondGangLaunch {
    fn new() -> Self {
        Self {
            inner: LocalTransport::new(),
            beta_launch_failures: std::sync::atomic::AtomicUsize::new(0),
            first_acknowledged_job: std::sync::Mutex::new(None),
        }
    }
}

impl spacedeck_core::transport::Transport for FailSecondGangLaunch {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> spacedeck_core::transport::BoxFuture<
        'a,
        Result<spacedeck_core::transport::ExecOutcome, spacedeck_core::transport::TransportError>,
    > {
        Box::pin(async move {
            let is_launch = command
                .split_whitespace()
                .filter_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
                .any(|encoded| {
                    use base64::Engine as _;
                    base64::engine::general_purpose::STANDARD
                        .decode(encoded)
                        .ok()
                        .and_then(|bytes| String::from_utf8(bytes).ok())
                        .is_some_and(|script| {
                            script.contains("SD_LAUNCH_RC=$?; sd_prelaunch_cleanup")
                        })
                });

            if is_launch && host.name == "beta" {
                self.beta_launch_failures
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                return Ok(spacedeck_core::transport::ExecOutcome {
                    exit: Some(23),
                    stderr: "simulated rank 1 launch failure".to_owned(),
                    ..spacedeck_core::transport::ExecOutcome::default()
                });
            }

            let outcome =
                spacedeck_core::transport::Transport::exec(&self.inner, host, command, stdin)
                    .await?;
            if is_launch && host.name == "alpha" {
                let acknowledged = outcome
                    .stdout
                    .lines()
                    .find_map(|line| line.strip_prefix("job_id="))
                    .map(str::to_owned);
                *self.first_acknowledged_job.lock().unwrap() = acknowledged;
            }
            Ok(outcome)
        })
    }
}

type PartialGangLaunchResult =
    Result<Vec<(u32, String, spacedeck_core::job::JobId)>, JobClientError>;

fn partial_gang_fixture() -> (
    ResumeCapFixture,
    ResumeCapFixture,
    Vec<Host>,
    spacedeck_core::gang::GangPlan,
    spacedeck_core::gang::Admission,
) {
    use spacedeck_core::gang::GangPlan;

    let mut alpha_owner = ResumeCapFixture::new("partial-gang-ignore-alpha", 4);
    let mut beta_owner = ResumeCapFixture::new("partial-gang-ignore-beta", 4);
    for (owner, name) in [(&mut alpha_owner, "alpha"), (&mut beta_owner, "beta")] {
        let host = &mut owner.fixture_mut().host;
        name.clone_into(&mut host.name);
        name.clone_into(&mut host.addr);
        host.peer_addr = Some("127.0.0.1".to_owned());
    }
    let hosts = vec![
        alpha_owner.fixture().host.clone(),
        beta_owner.fixture().host.clone(),
    ];
    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "partial-gang"
kind = "gang"
on = "alpha,beta"
workers = 2
on_worker_exit = "ignore"

[job]
command = ["sh", "-c", "sleep 30"]
"#,
    )
    .unwrap();
    let plan = GangPlan::from_manifest(&manifest).unwrap();
    let admission = plan
        .admit(&[(hosts[0].clone(), 4), (hosts[1].clone(), 4)], &|_, _| {
            true
        })
        .unwrap();
    assert_eq!(admission.assignments.len(), 2);
    assert_eq!(admission.assignments[0].host, "alpha");
    assert_eq!(admission.assignments[1].host, "beta");

    (alpha_owner, beta_owner, hosts, plan, admission)
}

async fn cleanup_partial_gang_fixture(
    client: &JobClient<'_>,
    hosts: &[Host],
    result: &PartialGangLaunchResult,
    acknowledged: Option<&spacedeck_core::job::JobId>,
    alpha_owner: ResumeCapFixture,
    beta_owner: ResumeCapFixture,
) {
    // Collect every rank if launch unexpectedly succeeds, so the fixture guard
    // can remove these roots only after each process is proven quiescent.
    let mut started = Vec::new();
    match result {
        Ok(ranks) => {
            for (_, host_name, id) in ranks {
                let host = hosts
                    .iter()
                    .find(|host| host.name == *host_name)
                    .expect("launched rank has a fixture host");
                started.push((host.clone(), id.clone()));
            }
        }
        Err(_) => {
            if let Some(id) = acknowledged {
                let alpha = hosts
                    .iter()
                    .find(|host| host.name == "alpha")
                    .expect("alpha fixture host");
                started.push((alpha.clone(), id.clone()));
            }
        }
    }

    let mut all_started_jobs_settled = !started.is_empty();
    for (host, id) in &started {
        let _ = client.cancel(host, id, 1).await;
        all_started_jobs_settled &= await_resume_cap_settled(client, host, id)
            .await
            .is_terminal();
    }
    let cleanup_proven = all_started_jobs_settled && acknowledged.is_some();
    let alpha_root = alpha_owner.fixture().root.clone();
    let beta_root = beta_owner.fixture().root.clone();
    if cleanup_proven {
        let mut alpha_owner = alpha_owner;
        let mut beta_owner = beta_owner;
        alpha_owner.cleanup_proven();
        beta_owner.cleanup_proven();
        drop(alpha_owner);
        drop(beta_owner);
    } else {
        drop(alpha_owner);
        drop(beta_owner);
    }

    // Assertions follow cleanup. If acknowledgement or quiescence is uncertain,
    // ResumeCapFixture retains both private roots for recovery.
    if cleanup_proven {
        assert!(!alpha_root.exists(), "alpha fixture remained after cleanup");
        assert!(!beta_root.exists(), "beta fixture remained after cleanup");
    } else {
        assert!(
            alpha_root.exists() && beta_root.exists(),
            "uncertain gang fixture roots were removed"
        );
    }
}

fn assert_partial_gang_failure(
    transport: &FailSecondGangLaunch,
    result: PartialGangLaunchResult,
    acknowledged: &spacedeck_core::job::JobId,
    acknowledged_was_nonterminal: bool,
) {
    let acknowledged_text = acknowledged.to_string();
    assert_eq!(
        transport
            .beta_launch_failures
            .load(std::sync::atomic::Ordering::Acquire),
        1,
        "the fake transport did not fail exactly rank one"
    );
    let error = result.expect_err("the second gang rank should fail");
    let displayed = error.to_string();
    assert_eq!(error.host(), Some("beta"));
    let JobClientError::PartialGangLaunch {
        submission_id,
        acknowledged: ranks,
        source,
    } = error
    else {
        panic!("expected typed partial gang failure")
    };
    assert_eq!(submission_id, "partial-gang-submission");
    assert_eq!(ranks.len(), 1);
    assert_eq!(ranks[0].rank, 0);
    assert_eq!(ranks[0].host, "alpha");
    assert_eq!(&ranks[0].job_id, acknowledged);
    assert_eq!(ranks[0].origin, spacedeck_core::jobs::SubmitOrigin::Created);
    assert!(matches!(
        *source,
        JobClientError::LaunchIndeterminate {
            id,
            host,
            reason,
            ..
        } if !id.is_empty()
            && host == "beta"
            && reason == "launch on beta failed with exit 23: simulated rank 1 launch failure"
    ));
    assert!(
        displayed.contains("1 rank(s)")
            && displayed.contains("rank 0")
            && displayed.contains("alpha")
            && displayed.contains(&acknowledged_text),
        "partial launch error omitted acknowledged rank context: {displayed}"
    );
    assert!(
        displayed.contains("beta") && displayed.contains("simulated rank 1 launch failure"),
        "partial launch error did not preserve the original failure: {displayed}"
    );
    assert!(
        acknowledged_was_nonterminal,
        "the acknowledged rank was not left running under ignore before cleanup"
    );
}

/// A later rank's nonzero launch response preserves an earlier acknowledgement
/// under `ignore`, which leaves that worker running until reconciled.
#[tokio::test]
async fn partial_gang_launch_error_preserves_earlier_acknowledgement_when_ignored() {
    use spacedeck_core::jobs::GangLaunchOptions;

    let (alpha_owner, beta_owner, hosts, plan, admission) = partial_gang_fixture();

    let transport = FailSecondGangLaunch::new();
    let client = JobClient::new(&transport);
    let submission_id = "partial-gang-submission";
    let result = client
        .launch_gang_with_submission_id_at(
            &hosts,
            &plan,
            &admission,
            "partial-gang-ignore",
            submission_id,
            1,
            &GangLaunchOptions::default(),
        )
        .await;
    let acknowledged = transport
        .first_acknowledged_job
        .lock()
        .unwrap()
        .clone()
        .and_then(|text| spacedeck_core::job::JobId::parse(&text).ok());
    let alpha = hosts.iter().find(|host| host.name == "alpha").unwrap();
    let acknowledged_was_nonterminal = if let Some(id) = acknowledged.as_ref() {
        client
            .status(alpha, id)
            .await
            .is_ok_and(|status| !status.is_terminal())
    } else {
        false
    };

    cleanup_partial_gang_fixture(
        &client,
        &hosts,
        &result,
        acknowledged.as_ref(),
        alpha_owner,
        beta_owner,
    )
    .await;
    let acknowledged = acknowledged.expect("rank zero did not return its launch acknowledgement");
    assert_partial_gang_failure(
        &transport,
        result,
        &acknowledged,
        acknowledged_was_nonterminal,
    );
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
    use spacedeck_core::schedule::{ResumeError, find_resumption};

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
    use spacedeck_core::jobs::{CancelSelector, resolve_cancel};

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
        spacedeck_core::ops::ReadBounds::new(4, std::time::Duration::ZERO),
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
    use spacedeck_core::jobs::{CancelSelector, resolve_cancel};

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
        spacedeck_core::ops::ReadBounds::new(4, std::time::Duration::ZERO),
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
    use spacedeck_core::jobs::{CancelSelector, resolve_cancel};

    let (alpha, beta) = named_pair("cancel-job-id");
    let reachable = LocalTransport::new();
    let live = JobClient::new(&reachable);
    let id = place_point(&live, &alpha.host, "0").await;

    let hosts = vec![alpha.host.clone(), beta.host.clone()];
    let transport = LocalTransport::new().with_unreachable("beta");
    let client = JobClient::new(&transport);

    let found = resolve_cancel(
        &client,
        &hosts,
        &CancelSelector::Job(id.clone()),
        spacedeck_core::ops::ReadBounds::new(4, std::time::Duration::ZERO),
    )
    .await;
    assert_eq!(found.targets.len(), 1, "{found:?}");
    assert_eq!(found.targets[0].0.name, "alpha");
    assert_eq!(found.targets[0].1, id);
    assert!(!found.is_incomplete(), "{found:?}");

    let elsewhere = spacedeck_core::job::JobId::mint();
    let missing = resolve_cancel(
        &client,
        &hosts,
        &CancelSelector::Job(elsewhere),
        spacedeck_core::ops::ReadBounds::new(4, std::time::Duration::ZERO),
    )
    .await;
    assert!(missing.targets.is_empty(), "{missing:?}");
    assert_eq!(missing.unreachable_hosts(), vec!["beta".to_owned()]);
}

/// A stored manifest that is only on a host that did not answer is not "not
/// stored": the fleet was not fully asked.
#[tokio::test]
async fn a_resume_whose_manifest_is_only_on_an_unreachable_host_is_unreachable() {
    use spacedeck_core::contract::ErrorCode;
    use spacedeck_core::schedule::{ResumeError, find_resumption};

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
                    .is_some_and(|script| {
                        // A single read names the record's path; a batched
                        // read names the job among the ids it frames.
                        script.contains(&format!("{}/meta.json", self.marker))
                            || (script.contains("meta-batch-v1") && script.contains(&self.marker))
                    })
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
    use spacedeck_core::schedule::{ResumeError, find_resumption};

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
    use spacedeck_core::schedule::{ResumeError, find_resumption};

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
    use spacedeck_core::schedule::{ResumeError, find_resumption};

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
    use spacedeck_core::schedule::{ResumeError, find_resumption};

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
    use spacedeck_core::schedule::{ResumeError, find_resumption};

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
    use spacedeck_core::schedule::{ResumeError, find_resumption};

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
        GangWatchMember, GangWatchSnapshot, WatchLifecycle, WatchPolicy, run_gang_watch,
    };

    let (alpha, _beta) = named_pair("gang-watch-unreachable");
    let transport = LocalTransport::new().with_unreachable("alpha");
    let client = JobClient::new(&transport);
    let snapshot = GangWatchSnapshot {
        manifest_id: "llm".to_owned(),
        run_id: None,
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

/// Reports each job's first terminal polls as still supervised: the window
/// between the supervisor writing the outcome and exiting, which a loaded host
/// widens and a fast one rarely shows. With `hold_slot`, occupancy reads in
/// that window also show the job's slot lease, which the supervisor releases
/// after writing the outcome. With `linger`, every terminal poll instead
/// shows the group alive after the supervisor left, as a member that survived
/// a kill would.
///
/// A loaded target shows the window by itself: its poll reads `exited` with
/// the supervisor still alive, the drain settles that job without polling it
/// again, and nothing is left to rewrite. `windows` counts both kinds, since
/// either is the drain observing a job inside its epilogue window.
struct EpilogueWindow {
    inner: spacedeck_core::HostTransport,
    hold_slot: bool,
    linger: bool,
    held: std::sync::Mutex<std::collections::BTreeMap<String, usize>>,
    in_window: std::sync::atomic::AtomicBool,
    rewritten: std::sync::atomic::AtomicUsize,
    windows: std::sync::atomic::AtomicUsize,
    /// Every job line a poll returned, as `state:liveness` before rewriting,
    /// so a failed assertion can say what the target actually reported.
    polled: std::sync::Mutex<Vec<String>>,
}

impl EpilogueWindow {
    const POLLS_PER_JOB: usize = 2;

    fn new(hold_slot: bool) -> Self {
        Self {
            inner: explicit_local_host_transport(),
            hold_slot,
            linger: false,
            held: std::sync::Mutex::default(),
            in_window: std::sync::atomic::AtomicBool::new(false),
            rewritten: std::sync::atomic::AtomicUsize::new(0),
            windows: std::sync::atomic::AtomicUsize::new(0),
            polled: std::sync::Mutex::default(),
        }
    }

    fn hold_terminal_lines(&self, stdout: &str) -> String {
        let mut held = self.held.lock().unwrap();
        let mut out = String::with_capacity(stdout.len());
        for line in stdout.split_inclusive('\n') {
            let mut fields: Vec<&str> = line.split('\t').collect();
            if fields.len() > 4 && fields[0] == "job" {
                self.polled
                    .lock()
                    .unwrap()
                    .push(format!("{}:{}", fields[2], fields[4]));
            }
            if fields.len() > 4
                && fields[0] == "job"
                && fields[2].starts_with("exited")
                && fields[4] == "no,yes"
            {
                self.windows
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            }
            if fields.len() > 4
                && fields[0] == "job"
                && fields[2].starts_with("exited")
                && fields[4] == "no,no"
            {
                let seen = held.entry(fields[1].to_owned()).or_default();
                if self.linger {
                    fields[4] = "yes,no";
                    self.rewritten
                        .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                } else if *seen < Self::POLLS_PER_JOB {
                    *seen += 1;
                    fields[4] = "no,yes";
                    self.rewritten
                        .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                    self.windows
                        .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                    self.in_window
                        .store(true, std::sync::atomic::Ordering::Release);
                } else {
                    self.in_window
                        .store(false, std::sync::atomic::Ordering::Release);
                }
            }
            out.push_str(&fields.join("\t"));
        }
        out
    }
}

fn decoded_script(command: &str) -> Option<String> {
    use base64::Engine as _;
    command
        .split_whitespace()
        .filter_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))
        .find_map(|encoded| {
            base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok())
        })
}

impl spacedeck_core::transport::Transport for EpilogueWindow {
    fn approval_identity(
        &self,
        host: &Host,
    ) -> Result<serde_json::Value, spacedeck_core::transport::TransportError> {
        spacedeck_core::transport::Transport::approval_identity(&self.inner, host)
    }

    fn wire_command_for<'a>(
        &'a self,
        host: &'a Host,
        wire: &'a spacedeck_core::render::WireCommand,
    ) -> spacedeck_core::transport::BoxFuture<
        'a,
        Result<spacedeck_core::render::WireCommand, spacedeck_core::transport::TransportError>,
    > {
        spacedeck_core::transport::Transport::wire_command_for(&self.inner, host, wire)
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> spacedeck_core::transport::BoxFuture<
        'a,
        Result<spacedeck_core::transport::ExecOutcome, spacedeck_core::transport::TransportError>,
    > {
        Box::pin(async move {
            let script = decoded_script(command).unwrap_or_default();
            let is_poll =
                script.contains("sd_report() {") && script.contains("SD_SUPERVISOR_RESULT");
            let is_occupancy = script.contains("printf 'slot=%s\\n'");
            let mut outcome = self.inner.exec(host, command, stdin).await?;
            if is_poll {
                outcome.stdout = self.hold_terminal_lines(&outcome.stdout);
            } else if is_occupancy
                && self.hold_slot
                && self.in_window.load(std::sync::atomic::Ordering::Acquire)
                && !outcome.stdout.lines().any(|line| line.trim() == "slot=0")
            {
                outcome.stdout.push_str("slot=0\n");
            }
            Ok(outcome)
        })
    }
}

#[tokio::test]
async fn a_coordinated_drain_waits_for_a_finished_member_to_quiesce_before_the_next() {
    use spacedeck_core::schedule::{
        SubmitOptions, SubmittedSubmission, prepare_submission, submit_prepared_with_run_authority,
    };

    let mut fixture_owner = ResumeCapFixture::new("coordinated-quiesce", 2);
    fixture_owner.fixture_mut().host.local = true;
    let fixture = fixture_owner.fixture();
    let transport = EpilogueWindow::new(false);
    let client = JobClient::new(&transport);
    let hosts = vec![fixture.host.clone()];
    let resolve = |_: &str| Ok(hosts.clone());
    let limits = spacedeck_core::inventory::Limits::default();
    let authority =
        explicit_run_authority(&client, &fixture.host, "coordinated-quiesce-test").await;
    // The target reports the first point's exit code while its supervisor is
    // still alive, so the run permit cannot be released yet. The drain once
    // freed the slot at the exit code, never looked at the point again, found
    // admission full and gave the second point up as having no room.
    let manifest_text = r#"
[manifest]
name = "coordinated-quiesce"
on = "sandbox"
max_parallel = 1

[matrix]
seed = ["first", "second"]

[job]
command = ["true"]
"#;
    let prepared = prepare_submission(manifest_text, None, None, &limits, &resolve).unwrap();
    let options = SubmitOptions {
        drain_to_completion: true,
        ..SubmitOptions::default()
    };
    let submitted = submit_prepared_with_run_authority(
        &client,
        &prepared,
        &options,
        &authority,
        &hosts,
        &spacedeck_core::schedule::SilentObserver,
    )
    .await
    .unwrap();
    let SubmittedSubmission::Matrix(report) = submitted.outcome else {
        panic!("expected a coordinated matrix submission");
    };
    assert!(
        transport.windows.load(std::sync::atomic::Ordering::Acquire) > 0,
        "the drain never observed a member inside its epilogue window; polls: {:?}",
        transport.polled.lock().unwrap()
    );
    assert!(
        report.report.unplaced.is_empty(),
        "a member was given up while the earlier one was quiescing: {:?}",
        report.report
    );
    assert_eq!(report.report.succeeded(), 2, "{:?}", report.report);
    for outcome in &report.report.finished {
        await_resume_cap_settled(&client, &fixture.host, &outcome.id).await;
    }

    let root = fixture.root.clone();
    fixture_owner.cleanup_proven();
    drop(fixture_owner);
    assert!(
        !root.exists(),
        "coordinated quiescence fixture remained after clean jobs"
    );
}

#[tokio::test]
async fn a_drain_waits_for_a_finished_job_to_release_its_slot_before_the_next() {
    use spacedeck_core::schedule::{DrainOptions, SilentObserver, drain};

    let mut fixture_owner = ResumeCapFixture::new("slot-quiesce", 1);
    fixture_owner.fixture_mut().host.local = true;
    let fixture = fixture_owner.fixture();
    let transport = EpilogueWindow::new(true);
    let client = JobClient::new(&transport);
    // The host has one slot, so the cap is its lease. The target reports the
    // first point's exit code before its supervisor releases that lease. The
    // drain once stopped watching at the exit code, read the lease as no room
    // with nothing left to wait for, and gave the second point up unpaced.
    let manifest = Manifest::from_toml(
        r#"
[manifest]
name = "slot-quiesce"
on = "sandbox"

[matrix]
seed = ["first", "second"]

[job]
command = ["true"]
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
    assert!(
        transport.windows.load(std::sync::atomic::Ordering::Acquire) > 0,
        "the drain never observed a job inside its epilogue window; polls: {:?}",
        transport.polled.lock().unwrap()
    );
    assert!(
        report.unplaced.is_empty(),
        "a job was given up while the earlier one still held the slot: {report:?}"
    );
    assert_eq!(report.succeeded(), 2, "{report:?}");
    for outcome in &report.finished {
        await_resume_cap_settled(&client, &fixture.host, &outcome.id).await;
    }

    let root = fixture.root.clone();
    fixture_owner.cleanup_proven();
    drop(fixture_owner);
    assert!(
        !root.exists(),
        "slot quiescence fixture remained after clean jobs"
    );
}

#[tokio::test]
async fn a_member_whose_group_outlives_its_supervisor_ends_the_drain_with_a_reason() {
    use spacedeck_core::schedule::{
        SubmitOptions, SubmittedSubmission, prepare_submission, submit_prepared_with_run_authority,
    };

    let mut fixture_owner = ResumeCapFixture::new("coordinated-linger", 2);
    fixture_owner.fixture_mut().host.local = true;
    let fixture = fixture_owner.fixture();
    let transport = EpilogueWindow {
        linger: true,
        ..EpilogueWindow::new(false)
    };
    let client = JobClient::new(&transport);
    let hosts = vec![fixture.host.clone()];
    let resolve = |_: &str| Ok(hosts.clone());
    let limits = spacedeck_core::inventory::Limits::default();
    let authority = explicit_run_authority(&client, &fixture.host, "coordinated-linger-test").await;
    // The first point's group reads alive after its supervisor left, so its
    // run permit can never be released and fills the cap. That is a static
    // hold, like `unkillable`: the drain says so instead of polling forever.
    let manifest_text = r#"
[manifest]
name = "coordinated-linger"
on = "sandbox"
max_parallel = 1

[matrix]
seed = ["first", "second"]

[job]
command = ["true"]
"#;
    let prepared = prepare_submission(manifest_text, None, None, &limits, &resolve).unwrap();
    let options = SubmitOptions {
        drain_to_completion: true,
        ..SubmitOptions::default()
    };
    let submitted = tokio::time::timeout(
        Duration::from_secs(60),
        submit_prepared_with_run_authority(
            &client,
            &prepared,
            &options,
            &authority,
            &hosts,
            &spacedeck_core::schedule::SilentObserver,
        ),
    )
    .await
    .expect("a lingering group kept the drain waiting")
    .unwrap();
    let SubmittedSubmission::Matrix(report) = submitted.outcome else {
        panic!("expected a coordinated matrix submission");
    };
    assert!(
        transport
            .rewritten
            .load(std::sync::atomic::Ordering::Acquire)
            > 0,
        "the drain never observed the lingering group"
    );
    assert_eq!(report.report.succeeded(), 1, "{:?}", report.report);
    assert_eq!(
        report.report.unplaced,
        vec![(
            1,
            "a terminal job still holds the manifest max_parallel budget".to_owned()
        )],
        "{:?}",
        report.report
    );

    let direct_transport = explicit_local_host_transport();
    let direct = JobClient::new(&direct_transport);
    for outcome in &report.report.finished {
        await_resume_cap_settled(&direct, &fixture.host, &outcome.id).await;
    }
    let root = fixture.root.clone();
    fixture_owner.cleanup_proven();
    drop(fixture_owner);
    assert!(
        !root.exists(),
        "coordinated linger fixture remained after clean jobs"
    );
}

/// A changed endpoint invalidates the measured authority pin. Recovery
/// writes the new pin only in the compare-and-swap that releases the run;
/// conflicts and lost replies require a fresh read before retrying.
struct MovedAuthorityRoute {
    inner: std::sync::Arc<dyn spacedeck_core::transport::Transport>,
    authority: String,
    moved: std::sync::atomic::AtomicBool,
    conflicts: std::sync::atomic::AtomicUsize,
    lost_answers: std::sync::atomic::AtomicUsize,
    cas_attempts: std::sync::atomic::AtomicUsize,
}

impl spacedeck_core::transport::Transport for MovedAuthorityRoute {
    fn approval_identity(
        &self,
        host: &Host,
    ) -> Result<serde_json::Value, spacedeck_core::transport::TransportError> {
        let mut identity =
            spacedeck_core::transport::Transport::approval_identity(self.inner.as_ref(), host)?;
        if host.name == self.authority
            && let Some(object) = identity.as_object_mut()
        {
            let route = if self.moved.load(std::sync::atomic::Ordering::SeqCst) {
                "203.0.113.8"
            } else {
                "edge"
            };
            object.insert("backend".to_owned(), serde_json::json!("ssh"));
            object.insert("hostname".to_owned(), serde_json::json!(route));
            object.insert("port".to_owned(), serde_json::json!(22));
        }
        Ok(identity)
    }

    fn wire_command_for<'a>(
        &'a self,
        host: &'a Host,
        wire: &'a spacedeck_core::render::WireCommand,
    ) -> spacedeck_core::transport::BoxFuture<
        'a,
        Result<spacedeck_core::render::WireCommand, spacedeck_core::transport::TransportError>,
    > {
        spacedeck_core::transport::Transport::wire_command_for(self.inner.as_ref(), host, wire)
    }

    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> spacedeck_core::transport::BoxFuture<
        'a,
        Result<spacedeck_core::transport::ExecOutcome, spacedeck_core::transport::TransportError>,
    > {
        use std::sync::atomic::Ordering;

        let is_cas = stdin.is_some_and(|bytes| bytes.starts_with(b"SPACDECK_RUN_RECORD_V1 "));
        if is_cas {
            self.cas_attempts.fetch_add(1, Ordering::AcqRel);
        }
        let take = |counter: &std::sync::atomic::AtomicUsize| {
            is_cas
                && counter
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, |left| {
                        left.checked_sub(1)
                    })
                    .is_ok()
        };
        let conflict = serde_json::json!({
            "result": "conflict",
            "revision": 0,
            "digest": "0".repeat(64),
        })
        .to_string();
        if take(&self.conflicts) {
            return Box::pin(async move {
                Ok(spacedeck_core::transport::ExecOutcome {
                    exit: Some(0),
                    stdout: conflict,
                    ..spacedeck_core::transport::ExecOutcome::default()
                })
            });
        }
        let lose_answer = take(&self.lost_answers);
        let run = self.inner.exec(host, command, stdin);
        Box::pin(async move {
            let mut outcome = run.await?;
            if lose_answer {
                outcome.stdout = conflict;
            }
            Ok(outcome)
        })
    }
}

async fn read_stored_run(
    client: &JobClient<'_>,
    authority: &spacedeck_core::token::TokenAuthority,
    inventory: &[Host],
    manifest_id: &str,
    run_id: &spacedeck_core::run::RunId,
) -> Result<spacedeck_core::run::RunRecord, JobClientError> {
    client
        .read_run_with_authority(Some(authority), inventory, manifest_id, run_id)
        .await
        .map(|run| run.record)
}

fn refused_for_changed_transport<T>(outcome: &Result<T, JobClientError>) -> bool {
    matches!(outcome, Err(JobClientError::RunSidecarUnavailable { message, .. })
        if message.contains("transport changed"))
}

/// After edge's route moved from `edge:22` to `203.0.113.8:22`, the
/// A nightly batch's retention kept every finished member of the runs
/// created before the move, warning that the "configured authority identity,
/// endpoint, state root, execution UID, or transport changed": a release CAS
/// required the exact pin although the store behind both routes was the same.
/// As amended on 2026-10-31 lets that CAS, and no other write, replace
/// the stored pin with the one measured now in the write that releases the
/// permits; the run is then fenced by the current pin like one created under
/// it, a run whose pin already matches is released exactly as before, and a
/// conflicted re-pinning release rereads and retries within the old bound.
#[allow(
    clippy::too_many_lines,
    reason = "the fixture orders the moved route, the fenced writes, the conflicted re-pin and the new fence"
)]
#[tokio::test]
async fn coordinated_prune_re_pins_a_moved_authority_route_in_the_write_that_releases_its_members()
{
    use spacedeck_core::run::RunPermitState;
    use std::sync::atomic::Ordering::SeqCst;

    let mut alpha_owner = ResumeCapFixture::new("prune-repin-alpha", 2);
    let mut beta_owner = ResumeCapFixture::new("prune-repin-beta", 2);
    let alpha = alpha_owner.fixture_mut();
    alpha.host.name = "alpha".to_owned();
    alpha.host.addr = "alpha".to_owned();
    alpha.host.local = true;
    let beta = beta_owner.fixture_mut();
    beta.host.name = "beta".to_owned();
    beta.host.addr = "beta".to_owned();
    beta.host.local = true;
    let env_root = alpha.root.join("isolated-environment");
    create_prune_environment(&env_root);
    let route = std::sync::Arc::new(MovedAuthorityRoute {
        inner: std::sync::Arc::new(explicit_local_host_transport()),
        authority: beta.host.name.clone(),
        moved: std::sync::atomic::AtomicBool::new(false),
        conflicts: std::sync::atomic::AtomicUsize::new(0),
        lost_answers: std::sync::atomic::AtomicUsize::new(0),
        cas_attempts: std::sync::atomic::AtomicUsize::new(0),
    });
    let transport = IsolatedPruneLocal {
        inner: route.clone(),
        root: env_root,
        authority_locator: beta.host.name.clone(),
        authority_contacts: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };
    let client = JobClient::new(&transport);
    let hosts = vec![alpha.host.clone(), beta.host.clone()];
    let authority = explicit_run_authority(&client, &beta.host, "prune-repin-test").await;

    // "prune-a-moved" sorts first, so the lost answer is its re-pinning write.
    let (moved_run, moved_job) =
        submit_held_prune_member(&client, &authority, &hosts, &alpha.host, "prune-a-moved").await;
    let edge_pin = client
        .measure_run_authority_pin(Some(&authority), &hosts)
        .await
        .unwrap();
    let moved_before = read_stored_run(&client, &authority, &hosts, "prune-a-moved", &moved_run)
        .await
        .unwrap();
    route.moved.store(true, SeqCst);
    let lan_pin = client
        .measure_run_authority_pin(Some(&authority), &hosts)
        .await
        .unwrap();
    assert_eq!(moved_before.authority, edge_pin);
    assert_eq!(edge_pin.endpoint, "edge:22");
    assert_eq!(lan_pin.endpoint, "203.0.113.8:22");
    assert_eq!(lan_pin.backend, edge_pin.backend);
    assert_ne!(
        lan_pin.transport_identity_digest,
        edge_pin.transport_identity_digest
    );
    assert!(lan_pin.names_same_store(&edge_pin), "the store moved too");
    let (current_run, current_job) =
        submit_held_prune_member(&client, &authority, &hosts, &alpha.host, "prune-b-current").await;
    let current_before =
        read_stored_run(&client, &authority, &hosts, "prune-b-current", &current_run)
            .await
            .unwrap();
    assert_eq!(current_before.authority, lan_pin);
    let moved_dir = alpha.job_dir(&moved_job);
    let current_dir = alpha.job_dir(&current_job);
    age_prune_job(&moved_dir);
    age_prune_job(&current_dir);

    // Reading the moved run, and every write but retention's, still needs the
    // exact pin; no caller can re-pin through the public CAS either.
    let fenced = read_stored_run(&client, &authority, &hosts, "prune-a-moved", &moved_run).await;
    assert!(refused_for_changed_transport(&fenced), "{fenced:?}");
    let mut touched = moved_before.clone();
    touched.revision += 1;
    route.cas_attempts.store(0, SeqCst);
    let refused = client
        .compare_exchange_run_with_authority(
            Some(&authority),
            &hosts,
            "prune-a-moved",
            &moved_run,
            &moved_before,
            &touched,
        )
        .await;
    assert!(refused_for_changed_transport(&refused), "{refused:?}");
    touched.authority = lan_pin.clone();
    let refused = client
        .compare_exchange_run_with_authority(
            Some(&authority),
            &hosts,
            "prune-a-moved",
            &moved_run,
            &moved_before,
            &touched,
        )
        .await;
    assert!(
        matches!(&refused, Err(JobClientError::RunSidecarProtocol { message, .. })
            if message.contains("immutable run identity changed")),
        "the public CAS re-pinned a run: {refused:?}"
    );
    assert_eq!(route.cas_attempts.load(SeqCst), 0, "a refused CAS was sent");

    // A writer that keeps winning exhausts the three attempts: the conflict
    // surfaces, nothing is deleted, and the stored pin is not replaced.
    route.conflicts.store(3, SeqCst);
    let contended = client
        .prune_with_run_authority(&alpha.host, 1, Some(&authority), &hosts)
        .await;
    assert!(
        matches!(&contended, Err(JobClientError::RunRecordConflict { .. })),
        "{contended:?}"
    );
    assert_eq!(
        route.cas_attempts.load(SeqCst),
        3,
        "the retry bound changed"
    );
    assert!(moved_dir.is_dir(), "a contended sweep deleted a member");
    assert!(current_dir.is_dir(), "a contended sweep deleted a member");
    let still_edge =
        read_stored_run(&client, &authority, &hosts, "prune-a-moved", &moved_run).await;
    assert!(
        refused_for_changed_transport(&still_edge),
        "a contended release re-pinned the run: {still_edge:?}"
    );

    route.cas_attempts.store(0, SeqCst);
    route.lost_answers.store(1, SeqCst);
    let pruned = client
        .prune_with_run_authority(&alpha.host, 1, Some(&authority), &hosts)
        .await;
    assert_eq!(
        pruned.as_ref().ok(),
        Some(&2),
        "retention did not release the moved run's held member: {pruned:?}"
    );
    assert!(!moved_dir.exists(), "the moved run's member was retained");
    assert!(
        !current_dir.exists(),
        "the current run's member was retained"
    );
    assert_eq!(
        route.cas_attempts.load(SeqCst),
        2,
        "expected the re-pinning release, whose reread finds nothing left to \
         write, and the current run's release"
    );

    let moved_after = read_stored_run(&client, &authority, &hosts, "prune-a-moved", &moved_run)
        .await
        .expect("the re-pinned run reads under the current pin");
    assert_eq!(
        moved_after.authority, lan_pin,
        "the stored pin was not replaced"
    );
    assert_eq!(
        moved_after.revision,
        moved_before.revision + 1,
        "the re-pin and the release took more than one write"
    );
    let current_after =
        read_stored_run(&client, &authority, &hosts, "prune-b-current", &current_run)
            .await
            .unwrap();
    assert_eq!(current_after.authority, current_before.authority);
    assert_eq!(current_after.revision, current_before.revision + 1);
    for (record, job_id) in [(&moved_after, &moved_job), (&current_after, &current_job)] {
        let permit = record
            .permits
            .iter()
            .find(|permit| permit.job_id == job_id.to_string())
            .expect("the released permit tombstone is kept");
        assert_eq!(permit.state, RunPermitState::Released);
    }

    // The re-pinned run is fenced by the current pin like one created under it.
    route.moved.store(false, SeqCst);
    let old_route = read_stored_run(&client, &authority, &hosts, "prune-a-moved", &moved_run).await;
    assert!(refused_for_changed_transport(&old_route), "{old_route:?}");

    let alpha_root = alpha.root.clone();
    let beta_root = beta.root.clone();
    alpha_owner.cleanup_proven();
    beta_owner.cleanup_proven();
    drop(alpha_owner);
    drop(beta_owner);
    assert!(!alpha_root.exists(), "alpha re-pin fixture remained");
    assert!(!beta_root.exists(), "beta re-pin fixture remained");
}
