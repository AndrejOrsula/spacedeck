#[cfg(feature = "system")]
use super::validate_gang_snapshot_members;
#[cfg(feature = "system")]
use super::{GangWatchMember, MISSING_RANK_SAMPLE_LIMIT, emit_bounded, missing_rank_sample};
use super::{
    WATCH_EVENT_BYTES_CAP, WatchControlId, WatchEventLog, WatchSurvivorCancellation,
    WatchWorkerExit,
};

/// Answers each host like an idle target whose job directory is gone, and
/// holds every cancel until as many hosts have reached their own.
#[cfg(feature = "system")]
struct MeetingCancelTransport {
    calls: std::sync::Mutex<std::collections::HashMap<String, usize>>,
    meet: tokio::sync::Barrier,
}

#[cfg(feature = "system")]
impl crate::transport::Transport for MeetingCancelTransport {
    fn exec<'a>(
        &'a self,
        host: &'a crate::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
    > {
        let call = {
            let mut calls = self.calls.lock().unwrap();
            let count = calls.entry(host.name.clone()).or_default();
            *count += 1;
            *count
        };
        Box::pin(async move {
            // Probe, then `meta.json` (absent: exit 72 with its marker),
            // then the identity probe, then the cancel itself.
            let (exit, stdout, stderr) = match call {
                1 => (
                    0,
                    format!(
                        "uname=Linux x86_64\nhost={0}\nsetsid=yes\nsetsid_wait=yes\nbase64=-d\nmachine_id={0}\nboot_id=boot-{0}\nhome=/tmp\n",
                        host.name
                    ),
                    String::new(),
                ),
                2 => (72, String::new(), "spacedeck-meta=absent\n".to_owned()),
                3 => (0, "result=absent\n".to_owned(), String::new()),
                _ => {
                    self.meet.wait().await;
                    (0, "result=already_gone\n".to_owned(), String::new())
                }
            };
            Ok(crate::transport::ExecOutcome {
                exit: Some(exit),
                stdout,
                stderr,
                truncated: false,
            })
        })
    }
}

// Each survivor's cancel can wait out its grace, so a gang over many
// hosts took the sum. Each host's cancel here waits for the other's,
// which a serial loop never lets happen; the events keep the order of
// the survivors all the same.
#[cfg(feature = "system")]
#[tokio::test]
async fn gang_survivors_on_different_hosts_are_cancelled_at_once_and_reported_in_order() {
    let transport = MeetingCancelTransport {
        calls: std::sync::Mutex::new(std::collections::HashMap::new()),
        meet: tokio::sync::Barrier::new(2),
    };
    let client = crate::jobs::JobClient::new(&transport);
    let host = |name: &str| crate::Host {
        name: name.to_owned(),
        addr: name.to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        slots_explicit: false,
        strict_gpu: false,
        path: None,
        state_root: None,
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    };
    let alive: Vec<_> = ["first", "second"]
        .into_iter()
        .enumerate()
        .map(|(rank, name)| {
            let id = crate::job::JobId::mint();
            let member = GangWatchMember {
                job_id: id.to_string(),
                host: name.to_owned(),
                rank: Some(u32::try_from(rank).unwrap()),
            };
            (member, name.to_owned(), id, crate::job::JobStatus::Running)
        })
        .collect();
    let ids: Vec<String> = alive.iter().map(|(m, ..)| m.job_id.clone()).collect();
    let mut history = WatchEventLog::default();
    let mut events = Vec::new();
    let mut emit = |event: super::WatchEvent| {
        events.push(event);
        Ok(())
    };
    let hosts = vec![host("first"), host("second")];
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        super::cancel_surviving_gang_members(&client, &hosts, alive, 5, &mut history, &mut emit),
    )
    .await
    .expect("both survivors' hosts were asked at once")
    .expect("the survivors' outcomes were published");
    let reported: Vec<_> = events
        .iter()
        .filter(|event| event.kind == "survivor_already_gone")
        .map(|event| event.text.clone())
        .collect();
    assert_eq!(
        reported,
        vec![
            format!("survivor {}: AlreadyGone", ids[0]),
            format!("survivor {}: AlreadyGone", ids[1]),
        ],
        "events: {events:?}"
    );
}

#[cfg(feature = "system")]
fn poll_observation(id: &str, status: &str, diagnostic: &str) -> crate::job::JobObservation {
    let liveness = if diagnostic.is_empty() {
        "liveness=ok".to_owned()
    } else {
        format!("liveness=unknown:{diagnostic}")
    };
    let row = format!(
        "boot_id\tboot-test\njob\t{id}\t{status}\t42\tyes,yes\t\tmanifest\tmanifest\tno\t\t{liveness}\tv2:{}\npoll_complete\t1\n",
        "a".repeat(64)
    );
    crate::job::PollReport::parse_complete(&row)
        .unwrap()
        .jobs
        .into_iter()
        .next()
        .unwrap()
}

#[cfg(feature = "system")]
#[test]
fn coordinated_poll_accepts_identical_active_and_explicit_rows_only() {
    let first = poll_observation(
        "sd-00000000000000000000000000",
        "running",
        "process_group_liveness_unknown",
    );
    let mut observations = std::collections::BTreeMap::new();
    super::insert_poll_observation(&mut observations, first.clone()).unwrap();
    super::insert_poll_observation(&mut observations, first.clone()).unwrap();
    assert_eq!(observations.len(), 1);

    let conflict = poll_observation("sd-00000000000000000000000000", "exited:1", "");
    assert!(super::insert_poll_observation(&mut observations, conflict).is_err());
}

#[cfg(feature = "system")]
struct ScriptedWatchTransport {
    dead_id: crate::job::JobId,
    survivor_id: crate::job::JobId,
    run_id: crate::run::RunId,
    polls: std::sync::atomic::AtomicUsize,
    cancel_requests: std::sync::atomic::AtomicUsize,
}

#[cfg(feature = "system")]
impl ScriptedWatchTransport {
    fn row(
        id: &crate::job::JobId,
        status: &str,
        liveness: &str,
        run_id: &crate::run::RunId,
    ) -> String {
        let (group, supervisor) = if status == "running" {
            ("yes", "yes")
        } else {
            ("no", "no")
        };
        format!(
            "job\t{id}\t{status}\t42\t{group},{supervisor}\t\twatch-gang\twatch-gang\tno\t\t{liveness}\tv2:{}\n",
            run_id.as_str()
        )
    }

    fn poll_output(&self) -> crate::transport::ExecOutcome {
        use std::fmt::Write as _;

        let poll = self.polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let cancelled = self
            .cancel_requests
            .load(std::sync::atomic::Ordering::SeqCst)
            > 0;
        let (survivor_status, survivor_liveness, rows) = if cancelled {
            ("killed", "liveness=ok", 2)
        } else if poll == 0 {
            (
                "running",
                "liveness=unknown:process_group_liveness_unknown",
                3,
            )
        } else {
            ("running", "liveness=ok", 3)
        };
        let mut stdout = format!(
            "boot_id\tboot-watch\n{}{}",
            Self::row(&self.dead_id, "exited:9", "liveness=ok", &self.run_id),
            Self::row(
                &self.survivor_id,
                survivor_status,
                survivor_liveness,
                &self.run_id
            )
        );
        if rows == 3 {
            // Active-index plus explicit-extra output is the documented
            // poll protocol. These rows must compare equal and collapse.
            stdout.push_str(&Self::row(
                &self.survivor_id,
                survivor_status,
                survivor_liveness,
                &self.run_id,
            ));
        }
        writeln!(stdout, "poll_complete\t{rows}").expect("write to String");
        crate::transport::ExecOutcome {
            exit: Some(if survivor_liveness.starts_with("liveness=unknown:") {
                75
            } else {
                0
            }),
            stdout,
            stderr: String::new(),
            truncated: false,
        }
    }

    fn metadata(&self) -> String {
        serde_json::to_string(&crate::job::JobMeta {
            schema: crate::job::JOB_META_V2_SCHEMA.to_owned(),
            run_id: Some(self.run_id.clone()),
            job_id: self.survivor_id.clone(),
            manifest_id: Some("watch-gang".to_owned()),
            gang_id: Some("watch-gang".to_owned()),
            rank: Some(1),
            tag: None,
            host: "watch-host".to_owned(),
            owner: "test".to_owned(),
            submitted_at: "2026-10-11T00:00:00Z".to_owned(),
            slots: Vec::new(),
            log_cap_bytes: 0,
            axes: std::collections::BTreeMap::new(),
            workflow: None,
            workflow_stage: None,
            workflow_external_work: None,
        })
        .unwrap()
    }
}

#[cfg(feature = "system")]
impl crate::transport::Transport for ScriptedWatchTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a crate::Host,
        command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> crate::transport::BoxFuture<
        'a,
        Result<crate::transport::ExecOutcome, crate::transport::TransportError>,
    > {
        use base64::Engine as _;

        let result = (|| {
            let encoded = command
                .split_once(&format!("{}=", crate::render::SCRIPT_ENV_VAR))?
                .1
                .split_whitespace()
                .next()?;
            let decoded = String::from_utf8(
                base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .ok()?,
            )
            .ok()?;
            Some(if decoded.contains("poll_complete") {
                self.poll_output()
            } else if decoded.contains("meta.json") {
                crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout: self.metadata(),
                    stderr: String::new(),
                    truncated: false,
                }
            } else if decoded.contains("SD_CONTROL=") {
                self.cancel_requests
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout: "result=terminated\n".to_owned(),
                    stderr: String::new(),
                    truncated: false,
                }
            } else if decoded.contains("uname=") {
                crate::transport::ExecOutcome {
                    exit: Some(0),
                    stdout: concat!(
                        "uname=Linux x86_64\nhost=watch-host\nsetsid=yes\n",
                        "setsid_wait=yes\nbase64=-d\nproc=yes\n",
                        "machine_id=watch-machine\nboot_id=boot-watch\n",
                        "nproc=2\npath=/usr/bin:/bin\nhome=/tmp\n"
                    )
                    .to_owned(),
                    stderr: String::new(),
                    truncated: false,
                }
            } else {
                return None;
            })
        })();
        Box::pin(async move {
            result.ok_or_else(|| crate::transport::TransportError::ExecFailed {
                host: "watch-host".to_owned(),
                message: "unexpected scripted watcher request".to_owned(),
            })
        })
    }
}

#[cfg(feature = "system")]
struct WatchTestFixture {
    root: std::path::PathBuf,
    sentinels: Vec<(std::path::PathBuf, Vec<u8>)>,
    host: crate::Host,
}

#[cfg(feature = "system")]
async fn capture_gang_watch(
    client: &crate::jobs::JobClient<'_>,
    hosts: &[crate::Host],
    snapshot: &super::GangWatchSnapshot,
    timeout_secs: u64,
    detach_on_poll_error: bool,
) -> (super::GangWatchResult, Vec<super::WatchEvent>) {
    let (detach_tx, mut detach_rx) = tokio::sync::watch::channel(false);
    let mut events = Vec::new();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(timeout_secs),
        super::run_gang_watch(
            client,
            hosts.to_vec(),
            snapshot.clone(),
            std::time::Duration::from_secs(1),
            &mut detach_rx,
            |event| {
                let should_detach = detach_on_poll_error && event.kind == "polling_error";
                events.push(event);
                if should_detach {
                    let _ = detach_tx.send(true);
                }
                Ok(())
            },
        ),
    )
    .await
    .expect("watch completes within its controlled timeout")
    .expect("watch callback succeeds");
    (result, events)
}

#[cfg(feature = "system")]
impl WatchTestFixture {
    fn create_private_dir(path: &std::path::Path) {
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder
            .create(path)
            .unwrap_or_else(|error| panic!("create private directory {}: {error}", path.display()));
    }

    fn new() -> Self {
        let root = std::path::Path::new("/tmp").join(format!(
            "spacedeck-gang-watch-controlled-{}-{}",
            std::process::id(),
            crate::job::JobId::mint()
        ));
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder
            .create(&root)
            .expect("exclusive private watcher fixture");
        assert_eq!(
            std::os::unix::fs::PermissionsExt::mode(
                &std::fs::metadata(&root).unwrap().permissions()
            ) & 0o777,
            0o700,
            "fixture root permissions"
        );
        for relative in [
            "home",
            "home/.local",
            "home/.local/state",
            "home/.local/state/spacedeck",
            "xdg-state",
            "xdg-state/spacedeck",
            "target",
        ] {
            Self::create_private_dir(&root.join(relative));
        }
        let mut sentinels = Vec::new();
        for state in [
            root.join("home/.local/state/spacedeck"),
            root.join("xdg-state/spacedeck"),
        ] {
            for name in ["audit.jsonl", "usage.tsv", "ledger.jsonl"] {
                let path = state.join(name);
                let contents = format!("watch-fixture-sentinel:{name}\n").into_bytes();
                std::fs::write(&path, &contents).expect("write private sentinel");
                sentinels.push((path, contents));
            }
        }
        let target = root.join("target");
        Self {
            root,
            sentinels,
            host: crate::Host {
                name: "watch-host".to_owned(),
                addr: "watch-host".to_owned(),
                local: false,
                peer_addr: None,
                tags: Vec::new(),
                gpus: 0,
                slots: 2,
                slots_explicit: true,
                strict_gpu: false,
                path: None,
                state_root: Some(target.to_string_lossy().into_owned()),
                mac: None,
                reserve: None,
                window: None,
                identity: None,
            },
        }
    }

    fn assert_sentinels_unchanged(&self) {
        for (path, expected) in &self.sentinels {
            assert_eq!(std::fs::read(path).unwrap(), *expected, "sentinel {path:?}");
        }
    }

    fn cleanup(self) {
        self.assert_sentinels_unchanged();
        std::fs::remove_dir_all(&self.root).expect("remove completed private fixture");
        assert!(!self.root.exists(), "fixture root remains after cleanup");
    }
}

#[cfg(feature = "system")]
fn assert_diagnostic_defers_policy(
    events: &[super::WatchEvent],
    transport: &ScriptedWatchTransport,
) {
    let polling_error = events.iter().find(|event| event.kind == "polling_error");
    assert!(polling_error.is_some(), "events: {events:?}");
    assert!(
        polling_error.unwrap().text.contains("uncertain liveness"),
        "event: {polling_error:?}"
    );
    assert!(
        events
            .iter()
            .all(|event| event.kind != "survivor_cancelled"),
        "uncertain liveness authorized cancellation: {events:?}"
    );
    assert_eq!(
        transport
            .cancel_requests
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "diagnostic liveness must not authorize a cancellation request"
    );
}

#[cfg(feature = "system")]
#[tokio::test]
async fn run_watch_defers_diagnostic_survivor_then_kills_when_poll_is_attributable() {
    let fixture = WatchTestFixture::new();
    let dead = crate::job::JobId::mint();
    let survivor = crate::job::JobId::mint();
    let run_id = crate::run::RunId::new("a".repeat(64)).unwrap();
    let transport = ScriptedWatchTransport {
        dead_id: dead.clone(),
        survivor_id: survivor.clone(),
        run_id: run_id.clone(),
        polls: std::sync::atomic::AtomicUsize::new(0),
        cancel_requests: std::sync::atomic::AtomicUsize::new(0),
    };
    let client = crate::jobs::JobClient::new(&transport);
    let hosts = vec![fixture.host.clone()];
    let snapshot = super::GangWatchSnapshot {
        manifest_id: "watch-gang".to_owned(),
        run_id: Some(run_id),
        found_on: "authority".to_owned(),
        members: vec![
            super::GangWatchMember {
                job_id: dead.to_string(),
                host: fixture.host.name.clone(),
                rank: Some(0),
            },
            super::GangWatchMember {
                job_id: survivor.to_string(),
                host: fixture.host.name.clone(),
                rank: Some(1),
            },
        ],
        policy: super::WatchPolicy::Kill,
        grace_secs: 1,
    };
    let (first, first_events) = capture_gang_watch(&client, &hosts, &snapshot, 5, true).await;
    assert_eq!(first.lifecycle, super::WatchLifecycle::Detached);
    assert_diagnostic_defers_policy(&first_events, &transport);

    let (later, later_events) = capture_gang_watch(&client, &hosts, &snapshot, 10, false).await;
    assert_eq!(later.lifecycle, super::WatchLifecycle::Failed);
    assert!(
        later_events
            .iter()
            .any(|event| event.kind == "survivor_cancelled"),
        "events: {later_events:?}"
    );
    assert_eq!(
        transport
            .cancel_requests
            .load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the known dead rank permits exactly one survivor cancellation"
    );

    let ids = [dead.clone(), survivor.clone()];
    let settled = client
        .poll_scoped(&fixture.host, &ids, crate::launch::PollScope::Active)
        .await
        .unwrap();
    assert_eq!(settled.jobs.len(), 2, "only exact selected IDs observed");
    assert!(settled.jobs.iter().all(|observation| {
        observation.status.is_terminal()
            && !observation.group_alive
            && !observation.supervisor_alive
            && observation.run_id.as_ref() == snapshot.run_id.as_ref()
            && observation.run_id_error.is_none()
            && observation.liveness_error.is_none()
    }));
    fixture.cleanup();
}

#[test]
fn control_id_deserialization_does_not_echo_unexpected_scalar() {
    let secret = "short-control";
    let error = serde_json::from_str::<WatchControlId>(&format!("{secret:?}"))
        .expect_err("a quoted short identity must be rejected");
    assert!(!error.to_string().contains(secret));

    let error = serde_json::from_str::<WatchControlId>("42")
        .expect_err("a numeric identity must be rejected");
    assert!(!error.to_string().contains("42"));
}

#[test]
fn structured_worker_exit_survives_event_ring_serialization() {
    let mut log = WatchEventLog::default();
    let event = log.push_with_worker_exit(
        "worker_exited",
        "worker job-1 exited with failed",
        Some(WatchWorkerExit {
            job_id: "job-1".to_owned(),
            host: "edge".to_owned(),
            rank: Some(2),
            status: "failed".to_owned(),
        }),
    );
    assert_eq!(
        event
            .worker_exit
            .as_ref()
            .map(|worker| worker.job_id.as_str()),
        Some("job-1")
    );
    let (events, dropped) = log.snapshot();
    assert_eq!(dropped, 0);
    assert_eq!(events, vec![event]);
    let encoded = serde_json::to_string(&events[0]).unwrap();
    assert!(encoded.contains("worker_exit"));
}

#[test]
fn event_bytes_include_kind_text_and_structured_fields() {
    let mut log = WatchEventLog::default();
    let event = log.push_with_worker_exit(
        "worker_exited",
        "é".repeat(WATCH_EVENT_BYTES_CAP),
        Some(WatchWorkerExit {
            job_id: "job-1".to_owned(),
            host: "edge".to_owned(),
            rank: Some(2),
            status: "failed".to_owned(),
        }),
    );
    let (events, dropped) = log.snapshot();
    assert_eq!(dropped, 0);
    assert_eq!(events, vec![event]);
    assert!(events[0].truncated);
    assert!(events[0].text.is_char_boundary(events[0].text.len()));
    assert!(events[0].total_bytes() <= WATCH_EVENT_BYTES_CAP);

    let mut log = WatchEventLog::default();
    let event = log.push_with_survivor_cancellation(
        "survivor_cancelled",
        "cancelled",
        Some(WatchSurvivorCancellation {
            job_id: "survivor-1".to_owned(),
            host: "edge".to_owned(),
            outcome: "Terminated".to_owned(),
        }),
    );
    let (events, dropped) = log.snapshot();
    assert_eq!(dropped, 0);
    assert_eq!(events, vec![event]);
    assert!(events[0].total_bytes() <= WATCH_EVENT_BYTES_CAP);
}

#[test]
fn oversized_structured_identity_is_returned_exactly_but_not_retained() {
    let job_id = "job-".to_owned() + &"x".repeat(WATCH_EVENT_BYTES_CAP);
    let mut log = WatchEventLog::default();
    let event = log.push_with_worker_exit(
        "worker_exited",
        "worker text",
        Some(WatchWorkerExit {
            job_id: job_id.clone(),
            host: "edge".to_owned(),
            rank: None,
            status: "failed".to_owned(),
        }),
    );
    assert_eq!(event.worker_exit.as_ref().unwrap().job_id, job_id);
    assert!(event.text.is_empty());
    assert!(event.truncated);
    let (events, dropped) = log.snapshot();
    assert!(events.is_empty());
    assert_eq!(dropped, 1);
}

#[cfg(feature = "system")]
#[test]
fn oversized_structured_event_never_reaches_live_observer() {
    let job_id = "job-".to_owned() + &"x".repeat(WATCH_EVENT_BYTES_CAP);
    let mut log = WatchEventLog::default();
    let event = log.push_with_worker_exit(
        "worker_exited",
        "worker text",
        Some(WatchWorkerExit {
            job_id,
            host: "edge".to_owned(),
            rank: None,
            status: "failed".to_owned(),
        }),
    );
    let mut observed = Vec::new();
    emit_bounded(event, &mut |event| {
        observed.push(event);
        Ok(())
    })
    .unwrap();
    assert!(observed.is_empty());
    assert_eq!(log.snapshot().1, 1);
}

#[cfg(feature = "system")]
fn gang_meta(
    id: &str,
    gang_id: Option<&str>,
    rank: Option<u32>,
    rank_axis: Option<&str>,
    world_size: Option<&str>,
) -> crate::job::JobMeta {
    let mut axes = std::collections::BTreeMap::new();
    if let Some(rank) = rank_axis {
        axes.insert("rank".to_owned(), rank.to_owned());
    }
    if let Some(world_size) = world_size {
        axes.insert("world_size".to_owned(), world_size.to_owned());
    }
    crate::job::JobMeta {
        schema: crate::contract::SCHEMA.to_owned(),
        run_id: None,
        job_id: crate::job::JobId::parse(id).unwrap(),
        manifest_id: Some("gang".to_owned()),
        gang_id: gang_id.map(str::to_owned),
        rank,
        tag: None,
        host: "edge".to_owned(),
        owner: "test".to_owned(),
        submitted_at: "2026-09-08T00:00:00Z".to_owned(),
        slots: Vec::new(),
        log_cap_bytes: 1024,
        axes,
        workflow: None,
        workflow_stage: None,
        workflow_external_work: None,
    }
}

#[cfg(feature = "system")]
fn gang_plan() -> crate::gang::GangPlan {
    crate::gang::GangPlan::from_manifest(
            &crate::manifest::Manifest::from_toml(
                "[manifest]\nname = \"gang\"\nkind = \"gang\"\non = \"edge\"\nworkers = 4\nmin_workers = 2\ncoord_port = 5555\n\n[job]\ncommand = [\"true\"]\n",
            )
            .unwrap(),
        )
        .unwrap()
}

#[cfg(feature = "system")]
#[test]
fn coordinated_watch_targets_only_the_selected_same_name_run() {
    let run_a = crate::run::RunId::parse("a".repeat(64)).unwrap();
    let run_b = crate::run::RunId::parse("b".repeat(64)).unwrap();
    let job_a = crate::token::stable_job_id(run_a.as_str(), "gang-rank:0", 1).to_string();
    let job_b = crate::token::stable_job_id(run_b.as_str(), "gang-rank:0", 1).to_string();
    let selected = super::GangWatchSnapshot {
        manifest_id: "gang".to_owned(),
        run_id: Some(run_a.clone()),
        found_on: "authority".to_owned(),
        members: vec![GangWatchMember {
            job_id: job_a.clone(),
            host: "edge".to_owned(),
            rank: Some(0),
        }],
        policy: super::WatchPolicy::Kill,
        grace_secs: 1,
    };
    let targets = super::coordinated_member_targets(&selected).unwrap();
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].0.job_id, job_a);
    assert_ne!(targets[0].0.job_id, job_b);

    let mut by_id = std::collections::BTreeMap::new();
    by_id.insert(
        targets[0].0.job_id.clone(),
        (
            "edge".to_owned(),
            crate::job::JobId::parse(&targets[0].0.job_id).unwrap(),
            crate::job::JobStatus::Running,
        ),
    );
    by_id.insert(
        job_b.clone(),
        (
            "edge".to_owned(),
            crate::job::JobId::parse(&job_b).unwrap(),
            crate::job::JobStatus::Running,
        ),
    );
    let observed = super::observed_snapshot_members(&selected, &by_id);
    assert_eq!(observed.len(), 1);
    assert_eq!(observed[0].0.job_id, targets[0].0.job_id);

    let selected_meta = gang_meta(
        &targets[0].0.job_id,
        Some("gang"),
        Some(0),
        Some("0"),
        Some("1"),
    )
    .with_run_id(run_a.clone());
    super::validate_coordinated_member_meta("gang", &run_a, &targets[0].0, &selected_meta).unwrap();

    let other_run_meta = gang_meta(
        &targets[0].0.job_id,
        Some("gang"),
        Some(0),
        Some("0"),
        Some("1"),
    )
    .with_run_id(run_b);
    assert!(
        super::validate_coordinated_member_meta("gang", &run_a, &targets[0].0, &other_run_meta)
            .is_err()
    );
}

#[cfg(feature = "system")]
#[test]
fn explicit_run_id_cannot_fall_back_to_legacy_manifest_discovery() {
    let spec = super::GangWatchSpec {
        gang_id: "gang".to_owned(),
        run_id: Some(crate::run::RunId::parse("c".repeat(64)).unwrap()),
        on: "@all".to_owned(),
        interval_secs: 2,
        grace_secs: 1,
    };
    assert!(matches!(
        super::ensure_legacy_gang_watch(&spec),
        Err(super::GangWatchError::MembershipUncertain { .. })
    ));

    let legacy = super::GangWatchSpec {
        run_id: None,
        ..spec
    };
    assert!(super::ensure_legacy_gang_watch(&legacy).is_ok());
}

#[cfg(feature = "system")]
#[test]
fn name_selection_requires_one_coordinated_run() {
    let first = crate::run::RunId::parse("d".repeat(64)).unwrap();
    let second = crate::run::RunId::parse("e".repeat(64)).unwrap();
    assert!(matches!(
        super::select_unambiguous_gang_run("gang", &[]),
        Err(super::GangWatchError::NoCoordinatedRun { .. })
    ));
    assert_eq!(
        super::select_unambiguous_gang_run("gang", std::slice::from_ref(&first)).unwrap(),
        first
    );
    assert!(matches!(
        super::select_unambiguous_gang_run("gang", &[first, second]),
        Err(super::GangWatchError::AmbiguousRuns { .. })
    ));
}

#[cfg(feature = "system")]
#[test]
fn legacy_name_watch_excludes_coordinated_job_metadata() {
    let run_id = crate::run::RunId::parse("f".repeat(64)).unwrap();
    let legacy = gang_meta(
        "sd-01M1HCZPRJTK0RXK0JM3BKNJQ0",
        Some("gang"),
        Some(0),
        Some("0"),
        Some("1"),
    );
    let coordinated = gang_meta(
        "sd-01M1HCZPRJTK0RXK0JM3BKNJQ1",
        Some("gang"),
        Some(0),
        Some("0"),
        Some("1"),
    )
    .with_run_id(run_id);
    assert!(super::is_legacy_gang_member(&legacy));
    assert!(!super::is_legacy_gang_member(&coordinated));
}

#[cfg(feature = "system")]
#[test]
fn snapshot_rejects_missing_rank_instead_of_accepting_a_smaller_world() {
    let records = vec![
        (
            "edge".to_owned(),
            gang_meta(
                "sd-01M1HCZPRJTK0RXK0JM3BKNJQ0",
                Some("gang"),
                Some(0),
                Some("0"),
                Some("3"),
            ),
            crate::job::JobStatus::Exited(0),
        ),
        (
            "edge".to_owned(),
            gang_meta(
                "sd-01M1HCZPRJTK0RXK0JM3BKNJQ1",
                Some("gang"),
                Some(2),
                Some("2"),
                Some("3"),
            ),
            crate::job::JobStatus::Exited(0),
        ),
    ];
    let error = validate_gang_snapshot_members("gang", &gang_plan(), records).unwrap_err();
    assert!(matches!(
        error,
        super::GangWatchError::MembershipUncertain { .. }
    ));
    assert!(error.to_string().contains("missing rank"));
}

#[cfg(feature = "system")]
#[test]
fn snapshot_uses_elastic_world_size_and_legacy_rank_axis() {
    let records = vec![
        (
            "edge".to_owned(),
            gang_meta(
                "sd-01M1HCZPRJTK0RXK0JM3BKNJQ0",
                None,
                None,
                Some("0"),
                Some("2"),
            ),
            crate::job::JobStatus::Running,
        ),
        (
            "edge".to_owned(),
            gang_meta(
                "sd-01M1HCZPRJTK0RXK0JM3BKNJQ1",
                None,
                Some(1),
                Some("1"),
                Some("2"),
            ),
            crate::job::JobStatus::Running,
        ),
    ];
    let members = validate_gang_snapshot_members("gang", &gang_plan(), records).unwrap();
    assert_eq!(members.len(), 2);
    assert_eq!(members[0].rank, Some(0));
    assert_eq!(members[1].rank, Some(1));
}

#[cfg(feature = "system")]
#[test]
fn snapshot_missing_rank_diagnostic_is_bounded_for_huge_world() {
    let mut by_rank = std::collections::BTreeMap::new();
    by_rank.insert(
        0,
        GangWatchMember {
            job_id: "sd-01M1HCZPRJTK0RXK0JM3BKNJR0".to_owned(),
            host: "edge".to_owned(),
            rank: Some(0),
        },
    );
    let missing = missing_rank_sample(u32::MAX, &by_rank);
    assert_eq!(missing.len(), MISSING_RANK_SAMPLE_LIMIT);
    assert_eq!(
        missing,
        (1..=u32::try_from(MISSING_RANK_SAMPLE_LIMIT).expect("bounded rank sample"))
            .collect::<Vec<_>>()
    );
}
