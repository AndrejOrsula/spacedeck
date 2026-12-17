#[cfg(feature = "system")]
use super::GangWatchMember;
#[cfg(feature = "system")]
use super::MISSING_RANK_SAMPLE_LIMIT;
use super::{
    WATCH_EVENT_BYTES_CAP, WatchControlId, WatchEventLog, WatchEventSnapshot,
    WatchSurvivorCancellation, WatchWorkerExit,
};
#[cfg(feature = "system")]
use crate::capability::Capabilities;
#[cfg(feature = "system")]
use crate::contract;
#[cfg(feature = "system")]
use crate::gang::GangPlan;
#[cfg(feature = "system")]
use crate::job;
#[cfg(feature = "system")]
use crate::job::JobId;
#[cfg(feature = "system")]
use crate::job::JobMeta;
#[cfg(feature = "system")]
use crate::job::JobObservation;
#[cfg(feature = "system")]
use crate::job::JobStatus;
#[cfg(feature = "system")]
use crate::job::PollReport;
#[cfg(feature = "system")]
use crate::job::StateRoot;
#[cfg(feature = "system")]
use crate::jobs::HostContext;
#[cfg(feature = "system")]
use crate::jobs::JobClient;
#[cfg(feature = "system")]
use crate::launch::PollScope;
#[cfg(feature = "system")]
use crate::manifest::Manifest;
#[cfg(feature = "system")]
use crate::manifest::ManifestKind;
#[cfg(feature = "system")]
use crate::render;
#[cfg(feature = "system")]
use crate::run::RunAuthorityPin;
#[cfg(feature = "system")]
use crate::run::RunBackend;
#[cfg(feature = "system")]
use crate::run::RunId;
#[cfg(feature = "system")]
use crate::run::RunRecord;
#[cfg(feature = "system")]
use crate::token;
#[cfg(feature = "system")]
use crate::token::SubmissionCandidateHost;
#[cfg(feature = "system")]
use crate::token::SubmissionMember;
#[cfg(feature = "system")]
use crate::token::SubmissionOptions;
#[cfg(feature = "system")]
use crate::transport::BoxFuture;
#[cfg(feature = "system")]
use crate::transport::ExecOutcome;
#[cfg(feature = "system")]
use crate::transport::Transport;
#[cfg(feature = "system")]
use crate::transport::TransportError;
#[cfg(feature = "system")]
use base64::engine::general_purpose;
#[cfg(feature = "system")]
use std::collections::BTreeMap;
#[cfg(feature = "system")]
use std::collections::HashMap;
#[cfg(feature = "system")]
use std::fmt::Debug;
#[cfg(feature = "system")]
use std::fs;
#[cfg(feature = "system")]
use std::fs::DirBuilder;
#[cfg(feature = "system")]
use std::future;
#[cfg(all(feature = "system", unix))]
use std::os::unix::fs::DirBuilderExt;
#[cfg(feature = "system")]
use std::os::unix::fs::PermissionsExt;
#[cfg(feature = "system")]
use std::path::Path;
#[cfg(feature = "system")]
use std::path::PathBuf;
#[cfg(feature = "system")]
use std::process;
#[cfg(feature = "system")]
use std::slice;
#[cfg(feature = "system")]
use std::sync::Mutex;
#[cfg(feature = "system")]
use std::sync::atomic;
#[cfg(feature = "system")]
use std::sync::atomic::AtomicUsize;
#[cfg(feature = "system")]
use std::time::Duration;
#[cfg(feature = "system")]
use std::time::Instant;
#[cfg(feature = "system")]
use tokio::sync::Barrier;
#[cfg(feature = "system")]
use tokio::sync::watch;
#[cfg(feature = "system")]
use tokio::time;

#[cfg(feature = "system")]
#[test]
fn empty_fully_read_gang_membership_is_rejected() {
    let snapshot = super::GangWatchSnapshot {
        manifest_id: "empty-gang".to_owned(),
        run_id: None,
        found_on: "authority".to_owned(),
        members: Vec::new(),
        policy: super::WatchPolicy::Notify,
        grace_secs: 1,
    };

    assert!(matches!(
        super::ensure_gang_watch_members_observed(&snapshot, &[], &[]),
        Err(super::GangWatchError::EmptyMembership { gang_id }) if gang_id == "empty-gang"
    ));
}

#[cfg(feature = "system")]
#[tokio::test]
async fn detach_during_gang_poll_returns_detached_result() {
    let snapshot = super::GangWatchSnapshot {
        manifest_id: "detach-gang".to_owned(),
        run_id: None,
        found_on: "authority".to_owned(),
        members: Vec::new(),
        policy: super::WatchPolicy::Notify,
        grace_secs: 1,
    };
    let (tx, mut cancel) = watch::channel(false);
    tx.send(true).unwrap();
    let mut history = super::WatchEventLog::default();
    let mut emitted = Vec::new();

    let result = super::wait_gang_watch_next(
        &snapshot,
        Duration::from_secs(60),
        &mut cancel,
        &mut history,
        &mut |event| {
            emitted.push(event);
            Ok(())
        },
    )
    .await
    .unwrap()
    .expect("detach produces a completed watch result");

    assert_eq!(result.lifecycle, super::WatchLifecycle::Detached);
    assert!(emitted.iter().any(|event| event.kind == "detached"));
}

#[cfg(feature = "system")]
#[test]
fn gang_policy_publication_emits_policy_and_survivor_count() {
    let snapshot = super::GangWatchSnapshot {
        manifest_id: "policy-gang".to_owned(),
        run_id: None,
        found_on: "authority".to_owned(),
        members: Vec::new(),
        policy: super::WatchPolicy::Notify,
        grace_secs: 1,
    };
    let mut history = super::WatchEventLog::default();
    let mut emitted = Vec::new();

    super::publish_gang_watch_policy(&snapshot, 3, &mut history, &mut |event| {
        emitted.push(event);
        Ok(())
    })
    .unwrap();

    assert_eq!(emitted.len(), 1);
    assert_eq!(emitted[0].kind, "policy");
    assert!(emitted[0].text.contains("3 survivor(s)"));
    assert!(emitted[0].text.contains("Notify"));
}

/// Answers each host like an idle target whose job directory is gone, and
/// holds every cancel until as many hosts have reached their own.
#[cfg(feature = "system")]
struct MeetingCancelTransport {
    calls: Mutex<HashMap<String, usize>>,
    meet: Barrier,
}

#[cfg(feature = "system")]
impl Transport for MeetingCancelTransport {
    fn exec<'a>(
        &'a self,
        host: &'a crate::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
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
            Ok(ExecOutcome {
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
        calls: Mutex::new(HashMap::new()),
        meet: Barrier::new(2),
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
        strict_runner: false,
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
            let id = JobId::mint();
            let member = GangWatchMember {
                job_id: id.to_string(),
                host: name.to_owned(),
                rank: Some(u32::try_from(rank).unwrap()),
            };
            (member, name.to_owned(), id, JobStatus::Running)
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
    time::timeout(
        Duration::from_secs(30),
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
fn poll_observation(id: &str, status: &str, diagnostic: &str) -> JobObservation {
    let liveness = if diagnostic.is_empty() {
        "liveness=ok".to_owned()
    } else {
        format!("liveness=unknown:{diagnostic}")
    };
    let row = format!(
        "boot_id\tboot-test\njob\t{id}\t{status}\t42\tyes,yes\t\tmanifest\tmanifest\tno\t\t{liveness}\tv2:{}\npoll_complete\t1\n",
        "a".repeat(64)
    );
    PollReport::parse_complete(&row)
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
    let mut observations = BTreeMap::new();
    super::insert_poll_observation(&mut observations, first.clone()).unwrap();
    super::insert_poll_observation(&mut observations, first).unwrap();
    assert_eq!(observations.len(), 1);

    let conflict = poll_observation("sd-00000000000000000000000000", "exited:1", "");
    assert!(super::insert_poll_observation(&mut observations, conflict).is_err());
}

#[cfg(feature = "system")]
struct ScriptedWatchTransport {
    dead_id: JobId,
    survivor_id: JobId,
    run_id: RunId,
    polls: AtomicUsize,
    cancel_requests: AtomicUsize,
    hold_membership_poll: bool,
    held_host: Option<String>,
    unreadable_metadata: bool,
}

#[cfg(feature = "system")]
impl ScriptedWatchTransport {
    fn row(id: &JobId, status: &str, liveness: &str, run_id: &RunId) -> String {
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

    fn poll_output(&self) -> ExecOutcome {
        use std::fmt::Write as _;

        let poll = self.polls.fetch_add(1, atomic::Ordering::SeqCst);
        let cancelled = self.cancel_requests.load(atomic::Ordering::SeqCst) > 0;
        let (survivor_status, survivor_liveness, rows) = if self.hold_membership_poll {
            ("running", "liveness=ok", 2)
        } else if cancelled {
            ("killed", "liveness=ok", 2)
        } else if poll == 0 && !self.unreadable_metadata {
            (
                "running",
                "liveness=unknown:process_group_liveness_unknown",
                3,
            )
        } else {
            ("running", "liveness=ok", 3)
        };
        let dead_row = if self.hold_membership_poll && self.held_host.is_none() {
            format!(
                "job\t{}\texited:9\t42\tyes,yes\t\twatch-gang\twatch-gang\tno\t\tliveness=ok\tlegacy\n",
                self.dead_id
            )
        } else {
            Self::row(&self.dead_id, "exited:9", "liveness=ok", &self.run_id)
        };
        let survivor_row = if self.hold_membership_poll && self.held_host.is_none() {
            format!(
                "job\t{}\t{}\t42\tyes,yes\t\twatch-gang\twatch-gang\tno\t\t{}\tlegacy\n",
                self.survivor_id, survivor_status, survivor_liveness
            )
        } else {
            Self::row(
                &self.survivor_id,
                survivor_status,
                survivor_liveness,
                &self.run_id,
            )
        };
        let mut stdout = format!("boot_id\tboot-watch\n{dead_row}{survivor_row}");
        if rows == 3 {
            // Active-index plus explicit-extra output is the documented
            // poll protocol. These rows must compare equal and collapse.
            stdout.push_str(&survivor_row);
        }
        writeln!(stdout, "poll_complete\t{rows}").expect("write to String");
        ExecOutcome {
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
        if self.unreadable_metadata {
            return "{unreadable metadata".to_owned();
        }
        serde_json::to_string(&JobMeta {
            schema: job::JOB_META_V2_SCHEMA.to_owned(),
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
            axes: BTreeMap::new(),
            workflow: None,
            workflow_stage: None,
            workflow_external_work: None,
        })
        .unwrap()
    }
}

#[cfg(feature = "system")]
impl Transport for ScriptedWatchTransport {
    fn exec<'a>(
        &'a self,
        host: &'a crate::Host,
        command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        use base64::Engine as _;

        let mut hold = false;
        let result = (|| {
            let encoded = command
                .split_once(&format!("{}=", render::SCRIPT_ENV_VAR))?
                .1
                .split_whitespace()
                .next()?;
            let decoded =
                String::from_utf8(general_purpose::STANDARD.decode(encoded).ok()?).ok()?;
            if self.hold_membership_poll
                && ((self.held_host.as_deref() == Some(host.name.as_str())
                    && decoded.contains("poll_complete"))
                    || (self.held_host.is_none()
                        && decoded.contains("for SD_F in \"$SD_STATE/jobs/\"*")))
            {
                hold = true;
                return None;
            }
            Some(if decoded.contains("poll_complete") {
                self.poll_output()
            } else if decoded.contains("meta.json") {
                ExecOutcome {
                    exit: Some(0),
                    stdout: self.metadata(),
                    stderr: String::new(),
                    truncated: false,
                }
            } else if decoded.contains("SD_CONTROL=") {
                self.cancel_requests.fetch_add(1, atomic::Ordering::SeqCst);
                ExecOutcome {
                    exit: Some(0),
                    stdout: "result=terminated\n".to_owned(),
                    stderr: String::new(),
                    truncated: false,
                }
            } else if decoded.contains("uname=") {
                ExecOutcome {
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
            if hold {
                future::pending().await
            } else {
                result.ok_or_else(|| TransportError::ExecFailed {
                    host: "watch-host".to_owned(),
                    message: "unexpected scripted watcher request".to_owned(),
                })
            }
        })
    }
}

#[cfg(feature = "system")]
struct WatchTestFixture {
    root: PathBuf,
    sentinels: Vec<(PathBuf, Vec<u8>)>,
    host: crate::Host,
}

#[cfg(feature = "system")]
async fn capture_gang_watch(
    client: &JobClient<'_>,
    hosts: &[crate::Host],
    snapshot: &super::GangWatchSnapshot,
    timeout_secs: u64,
    detach_on_poll_error: bool,
) -> (super::GangWatchResult, Vec<super::WatchEvent>) {
    let (detach_tx, mut detach_rx) = watch::channel(false);
    let mut events = Vec::new();
    let result = time::timeout(
        Duration::from_secs(timeout_secs),
        super::run_gang_watch(
            client,
            hosts.to_vec(),
            snapshot.clone(),
            Duration::from_secs(1),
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
struct CountedReadEvidenceTransport {
    dead_id: JobId,
    survivor_id: JobId,
    extra_id: JobId,
    unreadable_extra: bool,
    survivor_liveness_error: bool,
    cancel_requests: AtomicUsize,
}

#[cfg(feature = "system")]
impl CountedReadEvidenceTransport {
    fn meta(&self, id: &JobId) -> String {
        let rank = if id == &self.dead_id {
            0
        } else if id == &self.survivor_id {
            1
        } else {
            2
        };
        serde_json::to_string(&JobMeta {
            schema: contract::SCHEMA.to_owned(),
            run_id: None,
            job_id: id.clone(),
            manifest_id: Some("watch-gang".to_owned()),
            gang_id: Some("watch-gang".to_owned()),
            rank: Some(rank),
            tag: None,
            host: "watch-host".to_owned(),
            owner: "test".to_owned(),
            submitted_at: "2026-10-11T00:00:00Z".to_owned(),
            slots: Vec::new(),
            log_cap_bytes: 0,
            axes: BTreeMap::new(),
            workflow: None,
            workflow_stage: None,
            workflow_external_work: None,
        })
        .unwrap()
    }

    fn meta_batch(&self, script: &str) -> String {
        use base64::Engine as _;
        use std::fmt::Write as _;

        let mut out = String::from("meta-batch-v1\n");
        let mut count = 0;
        for id in [&self.dead_id, &self.survivor_id, &self.extra_id] {
            if !script.contains(id.as_str()) {
                continue;
            }
            let text = if self.unreadable_extra && id == &self.extra_id {
                "{unreadable metadata".to_owned()
            } else {
                self.meta(id)
            };
            let encoded = general_purpose::STANDARD.encode(text);
            writeln!(out, "record\t{id}\tpresent\t{encoded}").unwrap();
            count += 1;
        }
        writeln!(out, "count\t{count}\ncomplete").unwrap();
        out
    }

    fn poll(&self) -> ExecOutcome {
        let cancelled = self.cancel_requests.load(atomic::Ordering::SeqCst) > 0;
        let survivor_status = if cancelled { "killed" } else { "running" };
        let liveness = if self.survivor_liveness_error && !cancelled {
            "liveness=unknown:process_group_liveness_unknown"
        } else {
            "liveness=ok"
        };
        let stdout = format!(
            concat!(
                "boot_id\tboot-counted\n",
                "job\t{}\texited:9\t42\tno,no\t\twatch-gang\twatch-gang\tno\t\tliveness=ok\tlegacy\n",
                "job\t{}\t{}\t42\tyes,yes\t\twatch-gang\twatch-gang\tno\t\t{}\tlegacy\n",
                "job\t{}\trunning\t42\tyes,yes\t\twatch-gang\twatch-gang\tno\t\tliveness=ok\tlegacy\n",
                "poll_complete\t3\n"
            ),
            self.dead_id, self.survivor_id, survivor_status, liveness, self.extra_id,
        );
        ExecOutcome {
            exit: Some(if liveness.starts_with("liveness=unknown:") {
                75
            } else {
                0
            }),
            stdout,
            stderr: String::new(),
            truncated: false,
        }
    }
}

#[cfg(feature = "system")]
impl Transport for CountedReadEvidenceTransport {
    fn exec<'a>(
        &'a self,
        host: &'a crate::Host,
        command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        use base64::Engine as _;

        let script = command
            .split_once(&format!("{}=", render::SCRIPT_ENV_VAR))
            .and_then(|(_, value)| value.split_whitespace().next())
            .and_then(|encoded| general_purpose::STANDARD.decode(encoded).ok())
            .and_then(|bytes| String::from_utf8(bytes).ok());
        let output = script.and_then(|script| {
            if script.contains("poll_complete") {
                Some(self.poll())
            } else if script.contains("sd_meta ") {
                Some(ExecOutcome {
                    exit: Some(0),
                    stdout: self.meta_batch(&script),
                    stderr: String::new(),
                    truncated: false,
                })
            } else if script.contains("meta.json") {
                let id = if script.contains(self.dead_id.as_str()) {
                    &self.dead_id
                } else {
                    &self.survivor_id
                };
                Some(ExecOutcome {
                    exit: Some(0),
                    stdout: self.meta(id),
                    stderr: String::new(),
                    truncated: false,
                })
            } else if script.contains("SD_CONTROL=") {
                self.cancel_requests.fetch_add(1, atomic::Ordering::SeqCst);
                Some(ExecOutcome {
                    exit: Some(0),
                    stdout: "result=terminated\n".to_owned(),
                    stderr: String::new(),
                    truncated: false,
                })
            } else if script.contains("uname=") {
                Some(ExecOutcome {
                    exit: Some(0),
                    stdout: concat!(
                        "uname=Linux x86_64\nhost=counted-host\nsetsid=yes\n",
                        "setsid_wait=yes\nbase64=-d\nproc=yes\n",
                        "machine_id=counted-machine\nboot_id=boot-counted\n",
                        "nproc=2\npath=/usr/bin:/bin\nhome=/tmp\n"
                    )
                    .to_owned(),
                    stderr: String::new(),
                    truncated: false,
                })
            } else {
                None
            }
        });
        let unreachable = host.name == "counted-unreachable";
        Box::pin(async move {
            if unreachable {
                Err(TransportError::ExecFailed {
                    host: host.name.clone(),
                    message: "scripted host is unreachable".to_owned(),
                })
            } else {
                output.ok_or_else(|| TransportError::ExecFailed {
                    host: host.name.clone(),
                    message: "unexpected counted-read request".to_owned(),
                })
            }
        })
    }
}

#[cfg(feature = "system")]
async fn run_counted_read_evidence_watch(
    unreadable_extra: bool,
    survivor_liveness_error: bool,
    detach_on_poll_error: bool,
) -> (super::GangWatchResult, Vec<super::WatchEvent>, usize) {
    let fixture = WatchTestFixture::new();
    let dead = JobId::mint();
    let survivor = JobId::mint();
    let extra = JobId::mint();
    let unavailable = JobId::mint();
    let transport = CountedReadEvidenceTransport {
        dead_id: dead.clone(),
        survivor_id: survivor.clone(),
        extra_id: extra,
        unreadable_extra,
        survivor_liveness_error,
        cancel_requests: AtomicUsize::new(0),
    };
    let client = crate::jobs::JobClient::new(&transport);
    let mut unreachable = fixture.host.clone();
    unreachable.name = "counted-unreachable".to_owned();
    unreachable.addr = unreachable.name.clone();
    let snapshot = super::GangWatchSnapshot {
        manifest_id: "watch-gang".to_owned(),
        run_id: None,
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
            super::GangWatchMember {
                job_id: unavailable.to_string(),
                host: unreachable.name.clone(),
                rank: Some(2),
            },
        ],
        policy: super::WatchPolicy::Kill,
        grace_secs: 1,
    };
    let (result, events) = capture_gang_watch(
        &client,
        &[fixture.host.clone(), unreachable],
        &snapshot,
        5,
        detach_on_poll_error,
    )
    .await;
    let requests = transport.cancel_requests.load(atomic::Ordering::SeqCst);
    fixture.cleanup();
    (result, events, requests)
}

#[cfg(feature = "system")]
impl WatchTestFixture {
    fn create_private_dir(path: &Path) {
        let mut builder = DirBuilder::new();
        #[cfg(unix)]
        DirBuilderExt::mode(&mut builder, 0o700);
        builder
            .create(path)
            .unwrap_or_else(|error| panic!("create private directory {}: {error}", path.display()));
    }

    fn new() -> Self {
        let root = Path::new("/tmp").join(format!(
            "spacedeck-gang-watch-controlled-{}-{}",
            process::id(),
            JobId::mint()
        ));
        let mut builder = DirBuilder::new();
        #[cfg(unix)]
        DirBuilderExt::mode(&mut builder, 0o700);
        builder
            .create(&root)
            .expect("exclusive private watcher fixture");
        assert_eq!(
            PermissionsExt::mode(&fs::metadata(&root).unwrap().permissions()) & 0o777,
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
                fs::write(&path, &contents).expect("write private sentinel");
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
                strict_runner: false,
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
            assert_eq!(fs::read(path).unwrap(), *expected, "sentinel {path:?}");
        }
    }

    fn cleanup(self) {
        self.assert_sentinels_unchanged();
        fs::remove_dir_all(&self.root).expect("remove completed private fixture");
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
        transport.cancel_requests.load(atomic::Ordering::SeqCst),
        0,
        "diagnostic liveness must not authorize a cancellation request"
    );
}

#[cfg(feature = "system")]
#[tokio::test]
async fn run_watch_defers_diagnostic_survivor_then_kills_when_poll_is_attributable() {
    let fixture = WatchTestFixture::new();
    let dead = JobId::mint();
    let survivor = JobId::mint();
    let run_id = RunId::try_new("a".repeat(64)).unwrap();
    let transport = ScriptedWatchTransport {
        dead_id: dead.clone(),
        survivor_id: survivor.clone(),
        run_id: run_id.clone(),
        polls: AtomicUsize::new(0),
        cancel_requests: AtomicUsize::new(0),
        hold_membership_poll: false,
        held_host: None,
        unreadable_metadata: false,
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
        transport.cancel_requests.load(atomic::Ordering::SeqCst),
        1,
        "the known dead rank permits exactly one survivor cancellation"
    );

    let ids = [dead.clone(), survivor.clone()];
    let settled = client
        .poll_scoped(&fixture.host, &ids, PollScope::Active)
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

#[cfg(feature = "system")]
#[tokio::test]
async fn unreadable_record_with_unreachable_host_defers_policy_after_worker_exit() {
    let (result, events, cancels) = run_counted_read_evidence_watch(true, false, true).await;
    assert_eq!(result.lifecycle, super::WatchLifecycle::Detached);
    assert!(
        events
            .iter()
            .any(|event| { event.kind == "polling_error" && event.text.contains("unreadable") }),
        "events: {events:?}"
    );
    assert!(
        events
            .iter()
            .all(|event| event.kind != "survivor_cancelled")
    );
    assert_eq!(cancels, 0, "unreadable evidence must block partial policy");
}

#[cfg(feature = "system")]
#[tokio::test]
async fn liveness_error_with_unreachable_host_defers_policy_after_worker_exit() {
    let (result, events, cancels) = run_counted_read_evidence_watch(false, true, true).await;
    assert_eq!(result.lifecycle, super::WatchLifecycle::Detached);
    assert!(
        events.iter().any(|event| {
            event.kind == "polling_error" && event.text.contains("uncertain liveness")
        }),
        "events: {events:?}"
    );
    assert!(
        events
            .iter()
            .all(|event| event.kind != "survivor_cancelled")
    );
    assert_eq!(cancels, 0, "liveness evidence must block partial policy");
}

#[cfg(feature = "system")]
#[tokio::test]
async fn clean_counted_read_allows_partial_policy_with_unreachable_host() {
    let (result, events, cancels) = run_counted_read_evidence_watch(false, false, false).await;
    assert_eq!(result.lifecycle, super::WatchLifecycle::Failed);
    assert!(events.iter().any(|event| event.kind == "worker_exited"));
    assert!(
        events
            .iter()
            .any(|event| event.kind == "survivor_cancelled")
    );
    assert_eq!(cancels, 1, "clean evidence permits partial policy");
}

#[cfg(feature = "system")]
#[tokio::test]
async fn held_membership_poll_does_not_delay_worker_exit_policy() {
    let fixture = WatchTestFixture::new();
    let dead = JobId::mint();
    let survivor = JobId::mint();
    let run_id = RunId::try_new("a".repeat(64)).unwrap();
    let transport = ScriptedWatchTransport {
        dead_id: dead.clone(),
        survivor_id: survivor.clone(),
        run_id,
        polls: AtomicUsize::new(0),
        cancel_requests: AtomicUsize::new(0),
        hold_membership_poll: true,
        held_host: None,
        unreadable_metadata: false,
    };
    let client = crate::jobs::JobClient::new(&transport);
    let snapshot = super::GangWatchSnapshot {
        manifest_id: "watch-gang".to_owned(),
        run_id: None,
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
    let started = Instant::now();
    let (detach_tx, mut detach_rx) = watch::channel(false);
    let mut events = Vec::new();
    let result = time::timeout(
        Duration::from_secs(10),
        super::run_gang_watch(
            &client,
            vec![fixture.host.clone()],
            snapshot,
            Duration::from_secs(1),
            &mut detach_rx,
            |event| {
                events.push(event);
                Ok(())
            },
        ),
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "watch exceeded bound; polls={}, cancel_requests={}, events={events:?}",
            transport.polls.load(atomic::Ordering::SeqCst),
            transport.cancel_requests.load(atomic::Ordering::SeqCst)
        )
    })
    .expect("watch callback succeeds");
    let _ = detach_tx;
    assert!(started.elapsed() < Duration::from_secs(8));
    assert_eq!(result.lifecycle, super::WatchLifecycle::Failed);
    assert!(
        result.summary.contains("membership poll"),
        "timed-out membership host must be disclosed: {}",
        result.summary
    );
    assert_eq!(
        transport.cancel_requests.load(atomic::Ordering::SeqCst),
        1,
        "known survivor must be cancelled after the independent exit observation"
    );
    assert!(events.iter().any(|event| event.kind == "worker_exited"));
    fixture.cleanup();
}

#[cfg(feature = "system")]
#[tokio::test]
async fn coordinated_pinned_host_timeout_allows_partial_kill_after_remote_exit() {
    let fixture = WatchTestFixture::new();
    let run_id = RunId::try_new("d".repeat(64)).unwrap();
    let dead = token::stable_job_id(run_id.as_str(), "gang-rank:0", 1);
    let survivor = token::stable_job_id(run_id.as_str(), "gang-rank:1", 1);
    let unavailable = token::stable_job_id(run_id.as_str(), "gang-rank:2", 1);
    let mut pinned = fixture.host.clone();
    pinned.name = "pinned-host".to_owned();
    pinned.addr = "pinned-host".to_owned();
    let transport = ScriptedWatchTransport {
        dead_id: dead.clone(),
        survivor_id: survivor.clone(),
        run_id: run_id.clone(),
        polls: AtomicUsize::new(0),
        cancel_requests: AtomicUsize::new(0),
        hold_membership_poll: true,
        held_host: Some(pinned.name.clone()),
        unreadable_metadata: false,
    };
    let client = crate::jobs::JobClient::new(&transport);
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
            super::GangWatchMember {
                job_id: unavailable.to_string(),
                host: pinned.name.clone(),
                rank: Some(2),
            },
        ],
        policy: super::WatchPolicy::Kill,
        grace_secs: 1,
    };
    let (detach_tx, mut detach_rx) = watch::channel(false);
    let mut events = Vec::new();
    let started = Instant::now();
    let result = time::timeout(
        Duration::from_secs(10),
        super::run_gang_watch(
            &client,
            vec![fixture.host.clone(), pinned],
            snapshot,
            Duration::from_secs(1),
            &mut detach_rx,
            |event| {
                events.push(event);
                Ok(())
            },
        ),
    )
    .await
    .unwrap_or_else(|_| panic!("coordinated watch exceeded bound; events={events:?}"))
    .expect("watch callback succeeds");
    let _ = detach_tx;
    assert!(started.elapsed() < Duration::from_secs(8));
    assert_eq!(result.lifecycle, super::WatchLifecycle::Failed);
    assert!(
        result.summary.contains("pinned-host"),
        "partial summary must name unavailable pinned host: {}",
        result.summary
    );
    assert_eq!(
        transport.cancel_requests.load(atomic::Ordering::SeqCst),
        1,
        "observed dead rank must trigger cancellation of the unavailable survivor"
    );
    assert!(events.iter().any(|event| event.kind == "worker_exited"));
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
    let WatchEventSnapshot {
        events,
        dropped_events: dropped,
    } = log.snapshot();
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
    let WatchEventSnapshot {
        events,
        dropped_events: dropped,
    } = log.snapshot();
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
    let WatchEventSnapshot {
        events,
        dropped_events: dropped,
    } = log.snapshot();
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
    let WatchEventSnapshot {
        events,
        dropped_events: dropped,
    } = log.snapshot();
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
    super::emit_bounded(event, &mut |event| {
        observed.push(event);
        Ok(())
    })
    .unwrap();
    assert!(observed.is_empty());
    assert_eq!(log.snapshot().dropped_events, 1);
}

#[cfg(feature = "system")]
fn gang_meta(
    id: &str,
    gang_id: Option<&str>,
    rank: Option<u32>,
    rank_axis: Option<&str>,
    world_size: Option<&str>,
) -> JobMeta {
    let mut axes = BTreeMap::new();
    if let Some(rank) = rank_axis {
        axes.insert("rank".to_owned(), rank.to_owned());
    }
    if let Some(world_size) = world_size {
        axes.insert("world_size".to_owned(), world_size.to_owned());
    }
    JobMeta {
        schema: contract::SCHEMA.to_owned(),
        run_id: None,
        job_id: JobId::parse(id).unwrap(),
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
fn gang_plan() -> GangPlan {
    GangPlan::from_manifest(
            &Manifest::from_toml(
                "[manifest]\nname = \"gang\"\nkind = \"gang\"\non = \"edge\"\nworkers = 4\nmin_workers = 2\ncoord_port = 5555\n\n[job]\ncommand = [\"true\"]\n",
            )
            .unwrap(),
        )
        .unwrap()
}

#[cfg(feature = "system")]
#[test]
fn coordinated_watch_targets_only_the_selected_same_name_run() {
    let run_a = RunId::parse("a".repeat(64)).unwrap();
    let run_b = RunId::parse("b".repeat(64)).unwrap();
    let job_a = token::stable_job_id(run_a.as_str(), "gang-rank:0", 1).to_string();
    let job_b = token::stable_job_id(run_b.as_str(), "gang-rank:0", 1).to_string();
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

    let mut by_id = BTreeMap::new();
    by_id.insert(
        targets[0].0.job_id.clone(),
        (
            "edge".to_owned(),
            JobId::parse(&targets[0].0.job_id).unwrap(),
            JobStatus::Running,
        ),
    );
    by_id.insert(
        job_b.clone(),
        (
            "edge".to_owned(),
            JobId::parse(&job_b).unwrap(),
            JobStatus::Running,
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
        run_id: Some(RunId::parse("c".repeat(64)).unwrap()),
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
    let first = RunId::parse("d".repeat(64)).unwrap();
    let second = RunId::parse("e".repeat(64)).unwrap();
    assert!(matches!(
        super::select_unambiguous_gang_run("gang", &[]),
        Err(super::GangWatchError::NoCoordinatedRun { .. })
    ));
    assert_eq!(
        super::select_unambiguous_gang_run("gang", slice::from_ref(&first)).unwrap(),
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
    let run_id = RunId::parse("f".repeat(64)).unwrap();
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
            JobStatus::Exited(0),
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
            JobStatus::Exited(0),
        ),
    ];
    let error = super::validate_gang_snapshot_members("gang", &gang_plan(), records).unwrap_err();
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
            JobStatus::Running,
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
            JobStatus::Running,
        ),
    ];
    let members = super::validate_gang_snapshot_members("gang", &gang_plan(), records).unwrap();
    assert_eq!(members.len(), 2);
    assert_eq!(members[0].rank, Some(0));
    assert_eq!(members[1].rank, Some(1));
}

#[cfg(feature = "system")]
#[test]
fn snapshot_missing_rank_diagnostic_is_bounded_for_huge_world() {
    let mut by_rank = BTreeMap::new();
    by_rank.insert(
        0,
        GangWatchMember {
            job_id: "sd-01M1HCZPRJTK0RXK0JM3BKNJR0".to_owned(),
            host: "edge".to_owned(),
            rank: Some(0),
        },
    );
    let missing = super::missing_rank_sample(u32::MAX, &by_rank);
    assert_eq!(missing.len(), MISSING_RANK_SAMPLE_LIMIT);
    assert_eq!(
        missing,
        (1..=u32::try_from(MISSING_RANK_SAMPLE_LIMIT).expect("bounded rank sample"))
            .collect::<Vec<_>>()
    );
}

// Local approved-row regression cases. Keep this section separate from the
// shared scripted watcher harness above.
#[cfg(feature = "system")]
struct ApprovedRowsTransport {
    rows: String,
    row_count: usize,
    hold_membership_scan: bool,
    metadata: Option<String>,
    cancel_requests: AtomicUsize,
}

#[cfg(feature = "system")]
impl Transport for ApprovedRowsTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a crate::Host,
        command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        use base64::Engine as _;

        let mut hold = false;
        let output = command
            .split_once(&format!("{}=", render::SCRIPT_ENV_VAR))
            .and_then(|(_, value)| value.split_whitespace().next())
            .and_then(|encoded| general_purpose::STANDARD.decode(encoded).ok())
            .and_then(|decoded| String::from_utf8(decoded).ok())
            .map(|script| {
                if script.contains("SD_CONTROL=") {
                    self.cancel_requests.fetch_add(1, atomic::Ordering::SeqCst);
                    ExecOutcome {
                        exit: Some(0),
                        stdout: "result=terminated\n".to_owned(),
                        stderr: String::new(),
                        truncated: false,
                    }
                } else if self.hold_membership_scan
                    && script.contains("for SD_F in \"$SD_STATE/jobs/\"*")
                {
                    hold = true;
                    ExecOutcome {
                        exit: Some(0),
                        stdout: String::new(),
                        stderr: String::new(),
                        truncated: false,
                    }
                } else if script.contains("poll_complete") {
                    ExecOutcome {
                        exit: Some(0),
                        stdout: format!(
                            "boot_id\tboot-approved\n{}poll_complete\t{}\n",
                            self.rows, self.row_count
                        ),
                        stderr: String::new(),
                        truncated: false,
                    }
                } else if script.contains("meta.json") {
                    ExecOutcome {
                        exit: Some(0),
                        stdout: self.metadata.clone().unwrap_or_default(),
                        stderr: String::new(),
                        truncated: false,
                    }
                } else {
                    ExecOutcome {
                        exit: Some(0),
                        stdout: concat!(
                            "uname=Linux x86_64\nhost=approved-host\nsetsid=yes\n",
                            "setsid_wait=yes\nbase64=-d\nproc=yes\n",
                            "machine_id=approved-machine\nboot_id=boot-approved\n",
                            "nproc=2\npath=/usr/bin:/bin\nhome=/tmp\n"
                        )
                        .to_owned(),
                        stderr: String::new(),
                        truncated: false,
                    }
                }
            })
            .ok_or_else(|| TransportError::ExecFailed {
                host: "approved-host".to_owned(),
                message: "invalid scripted poll command".to_owned(),
            });
        Box::pin(async move {
            if hold {
                future::pending().await
            } else {
                output
            }
        })
    }
}

#[cfg(feature = "system")]
fn approved_row(id: &JobId, status: &str, identity: &str) -> String {
    let (group, supervisor) = if status == "running" {
        ("yes", "yes")
    } else {
        ("no", "no")
    };
    format!(
        "job\t{id}\t{status}\t42\t{group},{supervisor}\t\tmanifest\tmanifest\tno\t\tliveness=ok\t{identity}\n"
    )
}

#[cfg(feature = "system")]
fn approved_test_host() -> crate::Host {
    crate::Host {
        name: "approved-host".to_owned(),
        addr: "approved-host".to_owned(),
        local: false,
        peer_addr: None,
        tags: Vec::new(),
        gpus: 0,
        slots: 1,
        slots_explicit: false,
        strict_gpu: false,
        strict_runner: false,
        path: None,
        state_root: None,
        mac: None,
        reserve: None,
        window: None,
        identity: None,
    }
}

#[cfg(feature = "system")]
async fn run_approved_identity_watch(
    identity: String,
) -> (super::GangWatchResult, Vec<super::WatchEvent>, usize) {
    let member = JobId::mint();
    let transport = ApprovedRowsTransport {
        rows: approved_row(&member, "running", &identity),
        row_count: 1,
        hold_membership_scan: true,
        metadata: None,
        cancel_requests: AtomicUsize::new(0),
    };
    let client = crate::jobs::JobClient::new(&transport);
    let host = approved_test_host();
    let snapshot = super::GangWatchSnapshot {
        manifest_id: "manifest".to_owned(),
        run_id: None,
        found_on: "authority".to_owned(),
        members: vec![super::GangWatchMember {
            job_id: member.to_string(),
            host: host.name.clone(),
            rank: Some(0),
        }],
        policy: super::WatchPolicy::Kill,
        grace_secs: 1,
    };
    let (result, events) = capture_gang_watch(&client, &[host], &snapshot, 12, true).await;
    let cancel_requests = transport.cancel_requests.load(atomic::Ordering::SeqCst);
    (result, events, cancel_requests)
}

#[cfg(feature = "system")]
async fn run_approved_pair_watch(
    dead: JobId,
    survivor: JobId,
) -> (super::GangWatchResult, Vec<super::WatchEvent>, usize) {
    let transport = ApprovedRowsTransport {
        rows: format!(
            "{}{}",
            approved_row(&survivor, "running", "legacy"),
            approved_row(&dead, "exited:9", "legacy")
        ),
        row_count: 2,
        hold_membership_scan: true,
        metadata: Some(
            serde_json::to_string(&JobMeta {
                schema: contract::SCHEMA.to_owned(),
                run_id: None,
                job_id: survivor.clone(),
                manifest_id: Some("manifest".to_owned()),
                gang_id: Some("manifest".to_owned()),
                rank: Some(1),
                tag: None,
                host: "approved-host".to_owned(),
                owner: "test".to_owned(),
                submitted_at: "2026-10-11T00:00:00Z".to_owned(),
                slots: Vec::new(),
                log_cap_bytes: 0,
                axes: BTreeMap::new(),
                workflow: None,
                workflow_stage: None,
                workflow_external_work: None,
            })
            .unwrap(),
        ),
        cancel_requests: AtomicUsize::new(0),
    };
    let client = crate::jobs::JobClient::new(&transport);
    let host = approved_test_host();
    let snapshot = super::GangWatchSnapshot {
        manifest_id: "manifest".to_owned(),
        run_id: None,
        found_on: "authority".to_owned(),
        members: vec![
            super::GangWatchMember {
                job_id: dead.to_string(),
                host: host.name.clone(),
                rank: Some(0),
            },
            super::GangWatchMember {
                job_id: survivor.to_string(),
                host: host.name.clone(),
                rank: Some(1),
            },
        ],
        policy: super::WatchPolicy::Kill,
        grace_secs: 1,
    };
    let (result, events) = capture_gang_watch(&client, &[host], &snapshot, 12, false).await;
    let cancel_requests = transport.cancel_requests.load(atomic::Ordering::SeqCst);
    (result, events, cancel_requests)
}

#[cfg(feature = "system")]
#[tokio::test]
async fn approved_host_report_uses_only_the_exact_requested_row() {
    let dead = JobId::mint();
    let survivor = JobId::mint();
    let (result, events, _cancel_requests) =
        run_approved_pair_watch(dead.clone(), survivor.clone()).await;
    assert_eq!(result.lifecycle, super::WatchLifecycle::Failed);
    let dead_id = dead.to_string();
    let survivor_id = survivor.to_string();
    let worker_exit = events
        .iter()
        .find(|event| event.kind == "worker_exited")
        .expect("terminal report row identifies the dead member");
    assert!(
        worker_exit.text.contains(&dead_id),
        "event: {worker_exit:?}"
    );
    assert!(
        !worker_exit.text.contains(&survivor_id),
        "event: {worker_exit:?}"
    );
    let survivor_cancelled = events
        .iter()
        .find(|event| event.kind == "survivor_cancelled")
        .unwrap_or_else(|| panic!("running report row identifies the survivor: {events:?}"));
    assert!(
        survivor_cancelled.text.contains(&survivor_id),
        "event: {survivor_cancelled:?}"
    );
    assert!(
        !survivor_cancelled.text.contains(&dead_id),
        "event: {survivor_cancelled:?}"
    );
}

#[cfg(feature = "system")]
#[tokio::test]
async fn approved_legacy_row_with_run_id_defers_policy() {
    let run_id = RunId::try_new("a".repeat(64)).unwrap();
    let (result, events, cancel_requests) =
        run_approved_identity_watch(format!("v2:{}", run_id.as_str())).await;
    assert_eq!(result.lifecycle, super::WatchLifecycle::Detached);
    assert_eq!(cancel_requests, 0);
    assert!(
        events
            .iter()
            .all(|event| event.kind != "survivor_cancelled")
    );
    let polling_error = events
        .iter()
        .find(|event| event.kind == "polling_error")
        .expect("unexpected run identity is reported as a polling error");
    assert!(
        polling_error.text.contains("unexpected run identity"),
        "event: {polling_error:?}"
    );
}

#[cfg(feature = "system")]
#[tokio::test]
async fn approved_legacy_row_with_run_id_error_defers_policy() {
    let (result, events, cancel_requests) =
        run_approved_identity_watch("v2:invalid".to_owned()).await;
    assert_eq!(result.lifecycle, super::WatchLifecycle::Detached);
    assert_eq!(cancel_requests, 0);
    assert!(
        events
            .iter()
            .all(|event| event.kind != "survivor_cancelled")
    );
    let polling_error = events
        .iter()
        .find(|event| event.kind == "polling_error")
        .expect("malformed run identity is reported as a polling error");
    assert!(
        polling_error.text.contains("unexpected run identity"),
        "event: {polling_error:?}"
    );
}

// Public watch behavior for coordinated membership unread evidence.
#[cfg(feature = "system")]
#[tokio::test]
async fn unavailable_coordinated_host_allows_partial_action_after_observed_worker_exit() {
    let fixture = WatchTestFixture::new();
    let run_id = RunId::try_new("9".repeat(64)).unwrap();
    let dead = token::stable_job_id(run_id.as_str(), "gang-rank:0", 1);
    let survivor = token::stable_job_id(run_id.as_str(), "gang-rank:1", 1);
    let unavailable = token::stable_job_id(run_id.as_str(), "gang-rank:2", 1);
    let transport = ScriptedWatchTransport {
        dead_id: dead.clone(),
        survivor_id: survivor.clone(),
        run_id: run_id.clone(),
        polls: AtomicUsize::new(1),
        cancel_requests: AtomicUsize::new(0),
        hold_membership_poll: false,
        held_host: None,
        unreadable_metadata: false,
    };
    let client = crate::jobs::JobClient::new(&transport);
    let snapshot = super::GangWatchSnapshot {
        manifest_id: "watch-gang".to_owned(),
        run_id: Some(run_id),
        found_on: "authority".to_owned(),
        members: vec![
            GangWatchMember {
                job_id: dead.to_string(),
                host: fixture.host.name.clone(),
                rank: Some(0),
            },
            GangWatchMember {
                job_id: survivor.to_string(),
                host: fixture.host.name.clone(),
                rank: Some(1),
            },
            GangWatchMember {
                job_id: unavailable.to_string(),
                host: "unavailable-host".to_owned(),
                rank: Some(2),
            },
        ],
        policy: super::WatchPolicy::Kill,
        grace_secs: 1,
    };

    let (result, events) = capture_gang_watch(
        &client,
        slice::from_ref(&fixture.host),
        &snapshot,
        10,
        false,
    )
    .await;
    assert_eq!(result.lifecycle, super::WatchLifecycle::Failed);
    assert!(
        events.iter().any(|event| event.kind == "worker_exited"),
        "events: {events:?}"
    );
    assert!(
        events
            .iter()
            .any(|event| event.kind == "survivor_cancelled")
    );
    let summary = events
        .iter()
        .find(|event| event.kind == "summary")
        .expect("partial action summary must include unavailable pinned host");
    assert!(
        summary.text.contains("unavailable-host"),
        "event: {summary:?}"
    );
    assert_eq!(transport.cancel_requests.load(atomic::Ordering::SeqCst), 1);
    fixture.cleanup();
}

#[cfg(feature = "system")]
#[tokio::test]
async fn coordinated_reconcile_unread_defers_policy_in_both_host_orders() {
    let fixture = WatchTestFixture::new();
    let run_id = RunId::try_new("8".repeat(64)).unwrap();
    let dead = token::stable_job_id(run_id.as_str(), "gang-rank:0", 1);
    let survivor = token::stable_job_id(run_id.as_str(), "gang-rank:1", 1);
    let missing = token::stable_job_id(run_id.as_str(), "gang-rank:2", 1);
    let unavailable = token::stable_job_id(run_id.as_str(), "gang-rank:3", 1);
    let mut missing_host = fixture.host.clone();
    missing_host.name = "missing-host".to_owned();
    missing_host.addr = "missing-host".to_owned();
    let snapshot = super::GangWatchSnapshot {
        manifest_id: "watch-gang".to_owned(),
        run_id: Some(run_id.clone()),
        found_on: "authority".to_owned(),
        members: vec![
            GangWatchMember {
                job_id: dead.to_string(),
                host: fixture.host.name.clone(),
                rank: Some(0),
            },
            GangWatchMember {
                job_id: survivor.to_string(),
                host: fixture.host.name.clone(),
                rank: Some(1),
            },
            GangWatchMember {
                job_id: missing.to_string(),
                host: missing_host.name.clone(),
                rank: Some(2),
            },
            GangWatchMember {
                job_id: unavailable.to_string(),
                host: "unavailable-host".to_owned(),
                rank: Some(3),
            },
        ],
        policy: super::WatchPolicy::Kill,
        grace_secs: 1,
    };

    for hosts in [
        vec![fixture.host.clone(), missing_host.clone()],
        vec![missing_host.clone(), fixture.host.clone()],
    ] {
        let transport = ScriptedWatchTransport {
            dead_id: dead.clone(),
            survivor_id: survivor.clone(),
            run_id: run_id.clone(),
            polls: AtomicUsize::new(1),
            cancel_requests: AtomicUsize::new(0),
            hold_membership_poll: false,
            held_host: None,
            unreadable_metadata: false,
        };
        let client = crate::jobs::JobClient::new(&transport);
        let (result, events) = capture_gang_watch(&client, &hosts, &snapshot, 10, true).await;
        assert_eq!(result.lifecycle, super::WatchLifecycle::Detached);
        let deferred = events
            .iter()
            .find(|event| event.kind == "polling_error")
            .expect("reconcile unread must produce a deferral event");
        assert!(
            deferred.text.contains("policy deferred"),
            "event: {deferred:?}"
        );
        assert!(
            deferred.text.contains("missing-host"),
            "event: {deferred:?}"
        );
        assert!(
            deferred.text.contains("unavailable-host"),
            "event: {deferred:?}"
        );
        assert!(events.iter().all(|event| event.kind != "worker_exited"));
        assert!(
            events
                .iter()
                .all(|event| event.kind != "survivor_cancelled")
        );
        assert_eq!(transport.cancel_requests.load(atomic::Ordering::SeqCst), 0);
    }
    fixture.cleanup();
}

#[cfg(feature = "system")]
#[tokio::test]
async fn coordinated_watch_with_all_pinned_hosts_present_applies_policy() {
    let fixture = WatchTestFixture::new();
    let run_id = RunId::try_new("7".repeat(64)).unwrap();
    let dead = token::stable_job_id(run_id.as_str(), "gang-rank:0", 1);
    let survivor = token::stable_job_id(run_id.as_str(), "gang-rank:1", 1);
    let transport = ScriptedWatchTransport {
        dead_id: dead.clone(),
        survivor_id: survivor.clone(),
        run_id: run_id.clone(),
        polls: AtomicUsize::new(1),
        cancel_requests: AtomicUsize::new(0),
        hold_membership_poll: false,
        held_host: None,
        unreadable_metadata: false,
    };
    let client = crate::jobs::JobClient::new(&transport);
    let snapshot = super::GangWatchSnapshot {
        manifest_id: "watch-gang".to_owned(),
        run_id: Some(run_id),
        found_on: "authority".to_owned(),
        members: vec![
            GangWatchMember {
                job_id: dead.to_string(),
                host: fixture.host.name.clone(),
                rank: Some(0),
            },
            GangWatchMember {
                job_id: survivor.to_string(),
                host: fixture.host.name.clone(),
                rank: Some(1),
            },
        ],
        policy: super::WatchPolicy::Kill,
        grace_secs: 1,
    };
    let (result, events) = capture_gang_watch(
        &client,
        slice::from_ref(&fixture.host),
        &snapshot,
        10,
        false,
    )
    .await;
    assert_eq!(result.lifecycle, super::WatchLifecycle::Failed);
    assert!(events.iter().any(|event| event.kind == "worker_exited"));
    assert!(
        events
            .iter()
            .any(|event| event.kind == "survivor_cancelled")
    );
    assert!(events.iter().any(|event| event.kind == "summary"));
    assert_eq!(transport.cancel_requests.load(atomic::Ordering::SeqCst), 1);
    fixture.cleanup();
}

/// Each input to the deferral, alone: a missing member defers policy until a
/// worker exit is seen, and an unread member only without an incomplete poll.
#[cfg(feature = "system")]
#[test]
fn gang_policy_defers_for_blocking_evidence_or_unexplained_absence() {
    let unread = ["member unread".to_owned()];
    let deferred = super::gang_policy_deferred;
    assert!(!deferred(0, &[], false, false, false));
    assert!(deferred(0, &[], false, true, true));
    assert!(deferred(1, &[], false, false, false));
    assert!(!deferred(1, &[], false, false, true));
    assert!(deferred(0, &unread, false, false, true));
    assert!(!deferred(0, &unread, true, false, true));
}

#[cfg(feature = "system")]
fn coordinated_member_row(id: &str, run_id: &RunId, gang: &str) -> JobObservation {
    let mut observation = poll_observation(id, "running", "");
    observation.run_id = Some(run_id.clone());
    observation.manifest = Some(gang.to_owned());
    observation.gang = Some(gang.to_owned());
    observation
}

#[cfg(feature = "system")]
#[test]
fn coordinated_host_poll_reconciles_only_approved_rows_with_the_run_identity() {
    let run_id = RunId::parse("f".repeat(64)).unwrap();
    let snapshot = super::GangWatchSnapshot {
        manifest_id: "gang".to_owned(),
        run_id: Some(run_id.clone()),
        found_on: "authority".to_owned(),
        members: Vec::new(),
        policy: super::WatchPolicy::Notify,
        grace_secs: 1,
    };
    let host = approved_test_host();
    let seen = "sd-00000000000000000000000001";
    let hidden = "sd-00000000000000000000000002";
    let member = |id: &str| {
        (
            GangWatchMember {
                job_id: id.to_owned(),
                host: host.name.clone(),
                rank: Some(0),
            },
            JobId::parse(id).unwrap(),
        )
    };
    let members = [member(seen), member(hidden)];
    let report = |jobs| PollReport {
        boot_id: "boot-test".to_owned(),
        jobs,
    };
    let unrelated = coordinated_member_row("sd-00000000000000000000000009", &run_id, "other");

    let mut unread = Vec::new();
    let jobs = super::reconcile_coordinated_host_poll(
        &snapshot,
        &run_id,
        &host,
        &members,
        report(vec![
            coordinated_member_row(seen, &run_id, "gang"),
            unrelated,
        ]),
        &mut unread,
    )
    .unwrap();
    assert_eq!(jobs.len(), 1, "{jobs:?}");
    assert_eq!(jobs[0].0, host.name);
    assert_eq!(jobs[0].1.to_string(), seen);
    assert_eq!(
        unread,
        vec![format!(
            "approved member {hidden} on approved-host was not visible; policy deferred"
        )]
    );

    let conflict = poll_observation(seen, "exited:1", "");
    let refused = |rows| {
        let mut unread = Vec::new();
        match super::reconcile_coordinated_host_poll(
            &snapshot,
            &run_id,
            &host,
            &members,
            report(rows),
            &mut unread,
        ) {
            Err(super::GangWatchError::MembershipUncertain { reason, .. }) => reason,
            other => panic!("expected uncertain membership, got {other:?}"),
        }
    };
    assert_eq!(
        refused(vec![
            coordinated_member_row(seen, &run_id, "gang"),
            conflict
        ]),
        "pinned host approved-host reported conflicting rows for a member"
    );
    let other_run = RunId::parse("e".repeat(64)).unwrap();
    assert_eq!(
        refused(vec![coordinated_member_row(seen, &other_run, "gang")]),
        format!("member {seen} poll identity differs from the approved run")
    );
    let mut invalid = coordinated_member_row(seen, &run_id, "gang");
    invalid.run_id_error = Some("bad run id".to_owned());
    assert_eq!(
        refused(vec![invalid]),
        format!("member {seen} has invalid run metadata (bad run id)")
    );
}

#[cfg(feature = "system")]
fn uncertain_reason(result: Result<impl Debug, super::GangWatchError>) -> String {
    match result {
        Err(super::GangWatchError::MembershipUncertain { reason, .. }) => reason,
        other => panic!("expected uncertain membership, got {other:?}"),
    }
}

/// A coordinated gang run over `members` on the one candidate `host-a`.
#[cfg(feature = "system")]
fn gang_run(members: &[(&str, u32)]) -> RunRecord {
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
    let options = SubmissionOptions {
        allow_degraded: false,
        drain_to_completion: true,
        max_parallel: 4,
        max_tenants: None,
        retention_days: 7,
        log_cap_bytes: 4096,
        env_passthrough: Vec::new(),
    };
    RunRecord::try_new(
        RunId::parse("b".repeat(64)).unwrap(),
        "gang",
        ManifestKind::Gang,
        "c".repeat(64),
        1,
        options,
        "d".repeat(64),
        authority,
        vec![
            SubmissionCandidateHost::try_new("host-a", "a.example:22", "machine-a", "/state/a")
                .unwrap(),
        ],
        members
            .iter()
            .map(|(id, ordinal)| SubmissionMember::new(*id, *ordinal))
            .collect(),
        None,
    )
    .unwrap()
}

/// Reserves `member` on `host-a` under its stable job identity.
#[cfg(feature = "system")]
fn reserve_stable(record: &mut RunRecord, member: &str) {
    let job_id = token::stable_job_id(record.run_id.as_str(), member, record.created_at_ms);
    record
        .reserve_member(member, &job_id.to_string(), "host-a", 4)
        .unwrap();
}

#[cfg(feature = "system")]
fn gang_spec(record: &RunRecord) -> super::GangWatchSpec {
    super::GangWatchSpec {
        gang_id: "gang".to_owned(),
        run_id: Some(record.run_id.clone()),
        on: "@all".to_owned(),
        interval_secs: 2,
        grace_secs: 1,
    }
}

#[cfg(feature = "system")]
const FOUR_RANKS: [(&str, u32); 4] = [
    ("gang-rank:0", 0),
    ("gang-rank:1", 1),
    ("gang-rank:2", 2),
    ("gang-rank:3", 3),
];

#[cfg(feature = "system")]
#[test]
fn watched_run_members_must_be_the_plan_ranks_and_hold_a_permit() {
    let plan = gang_plan();
    let check = |members: &[(&str, u32)], permit: bool| {
        let mut record = gang_run(members);
        if permit {
            reserve_stable(&mut record, members[0].0);
        }
        super::validate_gang_watch_members(&gang_spec(&record), &record, &plan)
    };
    check(&FOUR_RANKS, true).unwrap();
    assert_eq!(
        uncertain_reason(check(&FOUR_RANKS[..3], true)),
        "run records 3 members for a 4-rank gang"
    );
    assert!(matches!(
        check(&FOUR_RANKS, false),
        Err(super::GangWatchError::EmptyMembership { .. })
    ));
    let renamed = [FOUR_RANKS[0], FOUR_RANKS[1], FOUR_RANKS[2], ("worker-3", 3)];
    assert_eq!(
        uncertain_reason(check(&renamed, true)),
        "run contains unexpected gang member \"worker-3\""
    );
    let beyond = [
        FOUR_RANKS[0],
        FOUR_RANKS[1],
        FOUR_RANKS[2],
        ("gang-rank:7", 7),
    ];
    assert_eq!(
        uncertain_reason(check(&beyond, true)),
        "run contains unexpected gang member \"gang-rank:7\""
    );
}

#[cfg(feature = "system")]
#[test]
fn a_watched_member_needs_its_pinned_permit_and_stable_job_identity() {
    let mut record = gang_run(&FOUR_RANKS);
    reserve_stable(&mut record, "gang-rank:0");
    let spec = gang_spec(&record);
    let member = record.members[0].clone();
    let permit = record.permits[0].clone();
    super::check_member_permit(&spec, &record, &member, &permit).unwrap();

    let mut moved = permit.clone();
    moved.host = "host-b".to_owned();
    assert_eq!(
        uncertain_reason(super::check_member_permit(&spec, &record, &member, &moved)),
        "run member \"gang-rank:0\" has no pinned permit"
    );
    let mut foreign = permit;
    foreign.job_id =
        token::stable_job_id(record.run_id.as_str(), "gang-rank:1", record.created_at_ms)
            .to_string();
    assert_eq!(
        uncertain_reason(super::check_member_permit(
            &spec, &record, &member, &foreign
        )),
        "run member \"gang-rank:0\" has an unexpected job identity"
    );
}

#[cfg(feature = "system")]
#[test]
fn a_pinned_member_target_changes_with_its_machine_or_its_state_root() {
    let transport = ApprovedRowsTransport {
        rows: String::new(),
        row_count: 0,
        hold_membership_scan: false,
        metadata: None,
        cancel_requests: AtomicUsize::new(0),
    };
    let client = JobClient::new(&transport);
    let host = approved_test_host();
    let root = StateRoot::under("/state", "machine-a");
    let candidate =
        SubmissionCandidateHost::try_new(&host.name, &host.addr, "machine-a", root.path()).unwrap();
    let context = |machine: &str, base: &str| HostContext {
        capabilities: Capabilities {
            machine_id: Some(machine.to_owned()),
            ..Capabilities::default()
        },
        state_root: StateRoot::under(base, "machine-a"),
        wire: render::WireCommand::default(),
    };
    let changed = |context: &HostContext| {
        super::member_target_changed(&client, &host, &candidate, context).unwrap()
    };
    assert!(
        !changed(&context("machine-a", "/state")),
        "the admitted target"
    );
    assert!(changed(&context("machine-b", "/state")), "another machine");
    assert!(
        changed(&context("machine-a", "/elsewhere")),
        "another state root"
    );
}

#[cfg(feature = "system")]
#[test]
fn a_member_row_from_another_gang_is_not_the_approved_member() {
    let run_id = RunId::parse("f".repeat(64)).unwrap();
    let snapshot = super::GangWatchSnapshot {
        manifest_id: "gang".to_owned(),
        run_id: Some(run_id.clone()),
        found_on: "authority".to_owned(),
        members: Vec::new(),
        policy: super::WatchPolicy::Notify,
        grace_secs: 1,
    };
    let id = "sd-00000000000000000000000001";
    let member = GangWatchMember {
        job_id: id.to_owned(),
        host: "approved-host".to_owned(),
        rank: Some(0),
    };
    let check = |observation: &JobObservation| {
        super::check_member_observation_identity(&snapshot, &run_id, &member, observation)
    };
    check(&coordinated_member_row(id, &run_id, "gang")).unwrap();
    let mut other_gang = coordinated_member_row(id, &run_id, "gang");
    other_gang.gang = Some("other".to_owned());
    assert_eq!(
        uncertain_reason(check(&other_gang)),
        format!("member {id} poll identity differs from the approved run")
    );
}

#[cfg(feature = "system")]
fn resumed_one(
    rank: u32,
    world_size: &str,
) -> Result<super::GangResumeMembers, super::GangWatchError> {
    let meta = gang_meta(
        "sd-01M1HCZPRJTK0RXK0JM3BKNJQ0",
        Some("gang"),
        Some(rank),
        Some(&rank.to_string()),
        Some(world_size),
    );
    super::validate_gang_resume_members(
        "gang",
        &gang_plan(),
        vec![("edge".to_owned(), meta, JobStatus::Running)],
    )
}

#[cfg(feature = "system")]
#[test]
fn a_resumed_world_size_must_lie_within_the_plan_quorum() {
    // gang_plan(): min_workers = 2, workers = 4.
    for world_size in ["2", "4"] {
        let resumed = resumed_one(0, world_size).unwrap();
        assert_eq!(resumed.world_size.to_string(), world_size);
    }
    for world_size in ["1", "5"] {
        let reason = uncertain_reason(resumed_one(0, world_size));
        assert_eq!(
            reason,
            format!(
                "job sd-01M1HCZPRJTK0RXK0JM3BKNJQ0 stores admitted world_size {world_size}, outside plan quorum 2..4"
            )
        );
    }
}

#[cfg(feature = "system")]
#[test]
fn a_resumed_rank_must_lie_within_its_admitted_world() {
    resumed_one(1, "2").unwrap();
    for rank in [2, 3] {
        assert_eq!(
            uncertain_reason(resumed_one(rank, "2")),
            format!(
                "job sd-01M1HCZPRJTK0RXK0JM3BKNJQ0 stores rank {rank}, outside admitted world_size 2"
            )
        );
    }
}

#[cfg(feature = "system")]
#[tokio::test]
async fn wait_for_gang_poll_returns_immediately_when_cancel_is_already_set() {
    use std::time::Duration;
    use tokio::sync::watch;
    use tokio::time;

    let (_tx, mut rx) = watch::channel(true);
    assert!(
        !rx.has_changed().unwrap(),
        "initial true value must already be marked seen so changed() alone would hang"
    );
    let cancelled = time::timeout(
        Duration::from_millis(200),
        super::wait_for_gang_poll(Duration::from_secs(60), &mut rx),
    )
    .await
    .expect("already-set cancel signal must not wait for poll interval");
    assert!(cancelled);
}

#[cfg(feature = "system")]
#[tokio::test]
async fn cancel_requested_during_worker_exit_emit_detaches_without_killing_survivors() {
    let fixture = WatchTestFixture::new();
    let run_id = RunId::try_new("e".repeat(64)).unwrap();
    let dead = token::stable_job_id(run_id.as_str(), "gang-rank:0", 1);
    let survivor = token::stable_job_id(run_id.as_str(), "gang-rank:1", 1);
    let transport = ScriptedWatchTransport {
        dead_id: dead.clone(),
        survivor_id: survivor.clone(),
        run_id: run_id.clone(),
        polls: AtomicUsize::new(0),
        cancel_requests: AtomicUsize::new(0),
        hold_membership_poll: false,
        held_host: None,
        unreadable_metadata: false,
    };
    let client = JobClient::new(&transport);
    let snapshot = super::GangWatchSnapshot {
        manifest_id: "watch-gang".to_owned(),
        run_id: Some(run_id),
        found_on: "authority".to_owned(),
        members: vec![
            GangWatchMember {
                job_id: dead.to_string(),
                host: fixture.host.name.clone(),
                rank: Some(0),
            },
            GangWatchMember {
                job_id: survivor.to_string(),
                host: fixture.host.name.clone(),
                rank: Some(1),
            },
        ],
        policy: super::WatchPolicy::Kill,
        grace_secs: 1,
    };
    let (detach_tx, mut detach_rx) = watch::channel(false);
    let result = time::timeout(
        Duration::from_secs(5),
        super::run_gang_watch(
            &client,
            vec![fixture.host.clone()],
            snapshot,
            Duration::from_secs(1),
            &mut detach_rx,
            |event| {
                if event.kind == "worker_exited" {
                    let _ = detach_tx.send(true);
                }
                Ok(())
            },
        ),
    )
    .await
    .expect("detach during worker exit emit must finish promptly")
    .expect("watch succeeds with Detached lifecycle");
    assert_eq!(result.lifecycle, super::WatchLifecycle::Detached);
    assert_eq!(
        transport.cancel_requests.load(atomic::Ordering::SeqCst),
        0,
        "detaching on stdout close must never cancel surviving workers"
    );
    fixture.cleanup();
}
