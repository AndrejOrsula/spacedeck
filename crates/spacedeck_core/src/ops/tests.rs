use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use super::{
    FleetError, FleetErrorKind, JobLookup, JobLookupEvidence, JobLookupFailure, WatchKind,
};
use crate::capability::JobSupport;
use crate::exec::ExecError;
use crate::job::{JobId, JobStatus};
use crate::jobs::{CancelSelector, GangRankAcknowledgement, JobClientError, SubmitOrigin};
use crate::render::RenderError;
use crate::run::RunId;
use crate::session::{Backend, SessionError};
use crate::telemetry::Sampler;
#[cfg(feature = "system")]
use crate::token::TokenAuthority;
use crate::transport::{BoxFuture, ExecOutcome, LocalTransport, TransportError};
use crate::{jobs, transport};
use std::path::PathBuf;
use std::{error, fs, future, process, slice, time as std_time};
use tokio::sync::Notify;
use tokio::time;

fn host(name: &str, slots: u32) -> crate::Host {
    let root = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-ops-{}-{name}", process::id()));
    let _ = fs::create_dir_all(&root);
    crate::Host {
        name: name.to_owned(),
        addr: name.to_owned(),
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
    }
}

#[derive(Clone, Copy)]
enum PeekAnswer {
    Empty,
    MalformedBase64,
    NonzeroDump,
    Transport,
}

struct PeekTransport {
    answer: PeekAnswer,
    listing: &'static str,
    calls: AtomicUsize,
}

impl PeekTransport {
    fn new(answer: PeekAnswer, include_session: bool) -> Self {
        Self::with_listing(
            answer,
            if include_session {
                "tmux\t1\t0\t1\tpane\n"
            } else {
                "now\t1\n"
            },
        )
    }

    fn with_listing(answer: PeekAnswer, listing: &'static str) -> Self {
        Self {
            answer,
            listing,
            calls: AtomicUsize::new(0),
        }
    }
}

impl transport::Transport for PeekTransport {
    fn exec<'a>(
        &'a self,
        host: &'a crate::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let answer = self.answer;
        let listing = self.listing;
        let host_name = host.name.clone();
        let result = if call == 0 {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: format!(
                    "uname=Linux x86_64\nhost={host_name}\nsh=yes\nsetsid=yes\n\
                         setsid_wait=yes\nbase64=-d\nproc=yes\nmachine_id=machine-{host_name}\n\
                         boot_id=boot-{host_name}\npath=/usr/bin:/bin\nhome=/tmp\n"
                ),
                stderr: String::new(),
                truncated: false,
            })
        } else if call == 1 {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: listing.to_owned(),
                stderr: String::new(),
                truncated: false,
            })
        } else {
            match answer {
                PeekAnswer::Empty => Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: "data=\n".to_owned(),
                    stderr: String::new(),
                    truncated: false,
                }),
                PeekAnswer::MalformedBase64 => Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: "data=not-base64!\n".to_owned(),
                    stderr: String::new(),
                    truncated: false,
                }),
                PeekAnswer::NonzeroDump => Ok(ExecOutcome {
                    exit: Some(70),
                    stdout: String::new(),
                    stderr: "pane dump failed".to_owned(),
                    truncated: false,
                }),
                PeekAnswer::Transport => Err(TransportError::Unreachable {
                    host: host_name,
                    message: "offline".to_owned(),
                }),
            }
        };
        Box::pin(async move { result })
    }
}

#[derive(Debug, Default)]
struct LookupConcurrencyTransport {
    probed: Mutex<HashSet<String>>,
    active: AtomicUsize,
    peak: AtomicUsize,
}

struct ActiveGuard<'a> {
    counter: &'a AtomicUsize,
}

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::SeqCst);
    }
}

impl transport::Transport for LookupConcurrencyTransport {
    fn exec<'a>(
        &'a self,
        host: &'a crate::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let host_name = host.name.clone();
        let is_probe = self.probed.lock().unwrap().insert(host_name.clone());
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        let guard = ActiveGuard {
            counter: &self.active,
        };
        Box::pin(async move {
            let _guard = guard;
            time::sleep(std_time::Duration::from_millis(5)).await;
            let stdout = if is_probe {
                format!(
                    "uname=Linux x86_64\nhost={host_name}\nsh=yes\nsetsid=yes\n\
                         setsid_wait=yes\nbase64=-d\nproc=yes\nmachine_id=machine-{host_name}\n\
                         boot_id=boot-{host_name}\npath=/usr/bin:/bin\nhome=/tmp\n"
                )
            } else {
                "boot_id\tboot\npoll_complete\t0\n".to_owned()
            };
            Ok(ExecOutcome {
                exit: Some(0),
                stdout,
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

/// Answers every capability probe, then never answers a poll sent to a
/// host whose name starts with `stall`: the host accepted the session and
/// went quiet, which no command timeout bounds for a read.
#[derive(Debug, Default)]
struct StalledPollTransport {
    probed: Mutex<HashSet<String>>,
}

impl transport::Transport for StalledPollTransport {
    fn approval_identity(&self, _host: &crate::Host) -> Result<serde_json::Value, TransportError> {
        Ok(serde_json::json!({"backend": "local"}))
    }

    fn exec<'a>(
        &'a self,
        host: &'a crate::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let host_name = host.name.clone();
        let is_probe = self.probed.lock().unwrap().insert(host_name.clone());
        if !is_probe && host_name.starts_with("stall") {
            return Box::pin(future::pending());
        }
        let stdout = if is_probe {
            format!(
                "uname=Linux x86_64\nhost={host_name}\nsh=yes\nsetsid=yes\n\
                     setsid_wait=yes\nbase64=-d\nproc=yes\nmachine_id=machine-{host_name}\n\
                     boot_id=boot-{host_name}\npath=/usr/bin:/bin\nhome=/tmp\n\
                     has_python3=yes\n"
            )
        } else {
            "boot_id\tboot\npoll_complete\t0\n".to_owned()
        };
        Box::pin(async move {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout,
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

#[derive(Debug, Default)]
struct FleetTransport {
    calls: Mutex<HashMap<String, usize>>,
    active: AtomicUsize,
    peak: AtomicUsize,
}

impl transport::Transport for FleetTransport {
    fn exec<'a>(
        &'a self,
        host: &'a crate::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let host_name = host.name.clone();
        let call = {
            let mut calls = self.calls.lock().unwrap();
            let call = calls.entry(host_name.clone()).or_default();
            let current = *call;
            *call += 1;
            current
        };
        let pending = host_name == "timeout" && call == 1;
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        let guard = ActiveGuard {
            counter: &self.active,
        };
        Box::pin(async move {
            let _guard = guard;
            if pending {
                future::pending::<()>().await;
            }
            if host_name == "failed" && call == 1 {
                return Err(TransportError::Unreachable {
                    host: host_name,
                    message: "capability unavailable".to_owned(),
                });
            }
            let machine_id = if host_name == "no-id" {
                String::new()
            } else {
                format!("machine-{host_name}")
            };
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: format!(
                    "uname=Linux x86_64\nhost={host_name}\nsh=yes\nsetsid=yes\n\
                         setsid_wait=yes\nbase64=-d\nproc=yes\nmachine_id={machine_id}\n\
                         boot_id=boot-{host_name}\npath=/usr/bin:/bin\nhome=/tmp\n\
                         uptime=1\nload=0.1 0.2 0.3\n"
                ),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn fleet_samples_keep_order_and_separate_capability_uncertainty() {
    let transport = FleetTransport::default();
    let client = crate::jobs::JobClient::new(&transport);
    let sampler = Sampler::new(Duration::from_secs(60)).with_deadline(Duration::from_secs(1));
    let hosts = [
        host("supported", 4),
        host("no-id", 4),
        host("failed", 4),
        host("timeout", 4),
    ];

    let result =
        super::fleet_samples(&client, &sampler, &hosts, 2, Duration::from_millis(50)).await;

    assert_eq!(
        result
            .iter()
            .map(|sample| sample.host.as_str())
            .collect::<Vec<_>>(),
        ["supported", "no-id", "failed", "timeout"]
    );
    assert_eq!(result[0].job_support, Some(JobSupport::Supported));
    assert_eq!(result[1].job_support, Some(JobSupport::Unsupported));
    assert_eq!(result[2].job_support, None);
    assert!(
        result[2]
            .job_support_error
            .as_deref()
            .is_some_and(|error| error.contains("capability unavailable"))
    );
    assert_eq!(result[3].job_support, None);
    assert!(
        result[3]
            .job_support_error
            .as_deref()
            .is_some_and(|error| error.contains("timed out"))
    );
    for sample in &result {
        assert!(sample.reachable);
        assert_eq!(sample.error, None);
        assert_eq!(sample.slots, 4);
    }
    assert!(transport.peak.load(Ordering::SeqCst) <= 2);
    assert_eq!(transport.active.load(Ordering::SeqCst), 0);
}

#[derive(Debug)]
struct HeldCapabilityTransport {
    calls: AtomicUsize,
    active: AtomicUsize,
    started: Notify,
    release: Notify,
    held_call: usize,
}

impl HeldCapabilityTransport {
    fn new(held_call: usize) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
            started: Notify::new(),
            release: Notify::new(),
            held_call,
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl transport::Transport for HeldCapabilityTransport {
    fn exec<'a>(
        &'a self,
        host: &'a crate::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        self.active.fetch_add(1, Ordering::SeqCst);
        let guard = ActiveGuard {
            counter: &self.active,
        };
        let held = call == self.held_call;
        let host_name = host.name.clone();
        Box::pin(async move {
            let _guard = guard;
            if held {
                self.started.notify_one();
                self.release.notified().await;
            }
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: format!(
                    "uname=Linux x86_64\nhost={host_name}\nsh=yes\nsetsid=yes\n\
                         setsid_wait=yes\nbase64=-d\nproc=yes\nmachine_id=machine-{host_name}\n\
                         boot_id=boot-{host_name}\npath=/usr/bin:/bin\nhome=/tmp\n\
                         uptime=1\nload=0.1 0.2 0.3\n"
                ),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn fleet_deadline_covers_a_shared_cold_probe_and_reuses_owner_result() {
    let transport = HeldCapabilityTransport::new(0);
    let owner = crate::jobs::JobClient::new(&transport);
    let target = host("held", 4);
    let owner_probe = owner.capabilities(&target);
    tokio::pin!(owner_probe);
    tokio::select! {
        result = &mut owner_probe => panic!("owner probe completed early: {result:?}"),
        () = transport.started.notified() => {}
    }

    let follower = crate::jobs::JobClient::with_contexts(&transport, owner.contexts());
    let sampler = Sampler::new(Duration::ZERO).with_deadline(Duration::from_secs(1));
    let result = super::fleet_samples(
        &follower,
        &sampler,
        slice::from_ref(&target),
        1,
        Duration::from_millis(50),
    )
    .await;
    assert_eq!(result[0].job_support, None);
    assert!(
        result[0]
            .job_support_error
            .as_deref()
            .is_some_and(|error| error.contains("timed out"))
    );
    assert!(result[0].reachable);
    assert_eq!(result[0].error, None);
    assert_eq!(result[0].slots, target.slots);
    assert_eq!(
        transport.calls(),
        2,
        "the waiter must not start a duplicate probe"
    );

    transport.release.notify_waiters();
    let capabilities = owner_probe.await.expect("owner probe");
    assert_eq!(capabilities.job_support(), JobSupport::Supported);
    assert_eq!(transport.active.load(Ordering::SeqCst), 0);

    let sampler = Sampler::new(Duration::ZERO).with_deadline(Duration::from_secs(1));
    let result = super::fleet_samples(
        &follower,
        &sampler,
        slice::from_ref(&target),
        1,
        Duration::ZERO,
    )
    .await;
    assert_eq!(result[0].job_support, Some(JobSupport::Supported));
    assert_eq!(result[0].job_support_error, None);
    assert_eq!(
        transport.calls(),
        3,
        "the eventual read must reuse the owner cache"
    );
}

#[tokio::test]
async fn fleet_zero_deadline_waits_for_a_delayed_capability_probe() {
    let transport = HeldCapabilityTransport::new(1);
    let client = crate::jobs::JobClient::new(&transport);
    let sampler = Sampler::new(Duration::ZERO).with_deadline(Duration::from_secs(1));
    let target = host("delayed", 4);
    let fleet = super::fleet_samples(
        &client,
        &sampler,
        slice::from_ref(&target),
        1,
        Duration::ZERO,
    );
    tokio::pin!(fleet);
    tokio::select! {
        result = &mut fleet => panic!("zero deadline returned before delayed probe: {result:?}"),
        () = transport.started.notified() => {}
    }

    transport.release.notify_waiters();
    let result = fleet.await;
    assert_eq!(result[0].job_support, Some(JobSupport::Supported));
    assert_eq!(result[0].job_support_error, None);
    assert_eq!(transport.calls(), 2);
    assert_eq!(transport.active.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_host_that_cannot_be_asked_has_no_capacity_rather_than_all_of_it() {
    // The failure this is written against: a face that treats "I could not
    // ask" as "nothing is running there" sends the next job to a machine
    // that is switched off.
    let transport = LocalTransport::new().with_unreachable("ghost");
    let client = crate::jobs::JobClient::new(&transport);
    let hosts = [host("sandbox", 4), host("ghost", 8)];
    let read = super::capacity(&client, &hosts, 4).await;

    assert_eq!(read.len(), 2);
    assert_eq!(read[0].host, "sandbox");
    assert_eq!(read[0].free(), 4, "an idle host has all of its slots");
    assert_eq!(read[1].host, "ghost");
    assert_eq!(read[1].free(), 0);
    let error = read[1]
        .occupancy
        .as_ref()
        .expect_err("ghost is unreachable");
    assert_eq!(error.kind, FleetErrorKind::Transport);
    assert_eq!(error.host.as_deref(), Some("ghost"));
    assert!(
        error.retryable,
        "a host never reached is worth asking again"
    );
}

#[tokio::test]
async fn a_sweep_counts_the_hosts_it_could_not_look_at() {
    // "No sessions anywhere" and "I could not look at that machine" are
    // different answers, and every face renders the difference.
    let transport = LocalTransport::new().with_unreachable("ghost");
    let client = crate::jobs::JobClient::new(&transport);
    let sweep = super::sessions(&client, &[host("ghost", 1)], 4, Duration::ZERO).await;
    assert!(sweep.sightings.is_empty());
    assert_eq!(sweep.unreachable, 1);
    assert_eq!(sweep.exited, 0);
    // Named, with why, as a jobs listing names them: the count said
    // the list was incomplete and not where to look.
    let [ghost] = sweep.unreachable_hosts.as_slice() else {
        panic!("exactly the silent host is named: {sweep:?}");
    };
    assert_eq!(ghost.host, "ghost");
    assert!(!ghost.error.is_empty(), "{ghost:?}");
    assert!(
        ghost.retryable,
        "a host never reached is worth asking again"
    );
}

/// A transport whose hosts answer the capability probe, and whose
/// `wedged*` hosts then never finish their `hang_from`th exec onwards: an
/// SSH session that connected to a machine whose multiplexer is stuck.
/// Every other host lists one tmux session, `pane`, and dumps it empty.
struct Wedged {
    hang_from: usize,
    calls: Mutex<HashMap<String, usize>>,
}

impl Wedged {
    fn new(hang_from: usize) -> Self {
        Self {
            hang_from,
            calls: Mutex::new(HashMap::new()),
        }
    }
}

impl transport::Transport for Wedged {
    fn exec<'a>(
        &'a self,
        host: &'a crate::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let call = {
            let mut calls = self.calls.lock().unwrap();
            let count = calls.entry(host.name.clone()).or_default();
            let call = *count;
            *count += 1;
            call
        };
        if host.name.starts_with("wedged") && call >= self.hang_from {
            return Box::pin(future::pending());
        }
        let name = &host.name;
        let stdout = match call {
            0 => format!(
                "uname=Linux x86_64\nhost={name}\nsh=yes\nsetsid=yes\n\
                     setsid_wait=yes\nbase64=-d\nproc=yes\nmachine_id=machine-{name}\n\
                     boot_id=boot-{name}\npath=/usr/bin:/bin\nhome=/tmp\n"
            ),
            1 => "tmux\t1\t0\t1\tpane\n".to_owned(),
            _ => "data=\n".to_owned(),
        };
        Box::pin(async move {
            Ok(ExecOutcome {
                exit: Some(0),
                stdout,
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

#[tokio::test]
async fn a_wedged_host_is_counted_unreachable_at_the_deadline_not_waited_for() {
    // The transport waits for the channel to close, and a host whose SSH
    // connects but whose tmux never answers never closes it: the sweep —
    // and the CLI, cockpit and server behind it — hung on that one host.
    let transport = Wedged::new(1);
    let client = crate::jobs::JobClient::new(&transport);
    let hosts = [host("fine", 1), host("wedged", 1)];
    let started = std_time::Instant::now();
    let sweep = time::timeout(
        Duration::from_secs(5),
        super::sessions(&client, &hosts, 2, Duration::from_millis(50)),
    )
    .await
    .expect("a 50 ms per-host deadline must end the sweep");
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(sweep.unreachable, 1, "{sweep:?}");
    assert_eq!(sweep.unreachable_hosts[0].host, "wedged", "{sweep:?}");
    assert!(sweep.unreachable_hosts[0].retryable, "{sweep:?}");
    assert_eq!(sweep.sightings.len(), 1, "{sweep:?}");
    assert_eq!(sweep.sightings[0].host, "fine");
    assert_eq!(sweep.sightings[0].session.name, "pane");
}

#[tokio::test]
async fn a_wedged_pane_read_is_a_typed_timeout_with_its_host() {
    // The listing answers and the pane dump never does: the deadline
    // covers the whole peek, not only the lookup in front of it.
    let transport = Wedged::new(2);
    let client = crate::jobs::JobClient::new(&transport);
    let error = time::timeout(
        Duration::from_secs(5),
        super::peek_session(
            &client,
            &host("wedged", 1),
            "pane",
            None,
            20,
            Duration::from_millis(50),
        ),
    )
    .await
    .expect("a 50 ms deadline must end the peek")
    .expect_err("a pane read that never finishes is not a pane");

    assert_eq!(error.kind, FleetErrorKind::Transport, "{error:?}");
    assert_eq!(error.host.as_deref(), Some("wedged"));
    // A read deadline, not a command timeout: the lookup and the dump are
    // idempotent reads, so asking again cannot repeat anything and the
    // face may offer a retry.
    assert!(error.retryable, "{error:?}");
    assert!(error.message.contains("50 ms"), "{error:?}");
}

#[tokio::test]
async fn a_session_nobody_is_holding_is_not_found_rather_than_assumed() {
    // The cockpit used to ask zellij by name without listing first, so a
    // session held by tmux — or by nothing at all — was a transport error
    // from a multiplexer that may not even be installed.
    let transport = LocalTransport::new();
    let client = crate::jobs::JobClient::new(&transport);
    let sandbox = host("sandbox", 1);
    match super::locate_session(&client, &sandbox, "no-such-session", None).await {
        Err(error) if error.kind == FleetErrorKind::NotFound => {
            assert!(error.message.contains("no-such-session"), "{error:?}");
        }
        // A machine with no multiplexer at all cannot answer the question,
        // and saying so is also correct. What must never happen is a
        // silent success.
        Err(error) => assert_eq!(error.kind, FleetErrorKind::Transport, "{error:?}"),
        Ok(backend) => panic!("no session exists, yet {backend:?} claimed one"),
    }
}

#[tokio::test]
async fn peek_rejects_invalid_session_names_before_any_transport_call() {
    let transport = PeekTransport::new(PeekAnswer::Empty, true);
    let client = crate::jobs::JobClient::new(&transport);
    let error = super::peek_session(
        &client,
        &host("edge", 1),
        "bad\nname",
        Some(Backend::Tmux),
        20,
        Duration::ZERO,
    )
    .await
    .expect_err("control characters must be refused before listing");

    assert_eq!(error.kind, FleetErrorKind::Refused);
    assert_eq!(error.host, None);
    assert_eq!(transport.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn peek_classifies_an_answered_malformed_pane_as_internal_with_host() {
    let transport = PeekTransport::new(PeekAnswer::MalformedBase64, true);
    let client = crate::jobs::JobClient::new(&transport);
    let error = super::peek_session(
        &client,
        &host("edge", 1),
        "pane",
        Some(Backend::Tmux),
        20,
        Duration::ZERO,
    )
    .await
    .expect_err("malformed pane data must fail");

    assert_eq!(error.kind, FleetErrorKind::Other);
    assert_eq!(error.host.as_deref(), Some("edge"));
    assert!(!error.retryable);
    assert!(error.message.contains("pane"), "{error:?}");
    assert_eq!(transport.calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn peek_classifies_a_failed_dump_as_internal_with_host() {
    let transport = PeekTransport::new(PeekAnswer::NonzeroDump, true);
    let client = crate::jobs::JobClient::new(&transport);
    let error = super::peek_session(
        &client,
        &host("edge", 1),
        "pane",
        Some(Backend::Tmux),
        20,
        Duration::ZERO,
    )
    .await
    .expect_err("a nonzero pane dump must fail");

    assert_eq!(error.kind, FleetErrorKind::Other);
    assert_eq!(error.host.as_deref(), Some("edge"));
    assert!(!error.retryable);
    assert!(error.message.contains("exit 70"), "{error:?}");
    assert_eq!(transport.calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn peek_preserves_retryable_transport_failure_and_host() {
    let transport = PeekTransport::new(PeekAnswer::Transport, true);
    let client = crate::jobs::JobClient::new(&transport);
    let error = super::peek_session(
        &client,
        &host("edge", 1),
        "pane",
        Some(Backend::Tmux),
        20,
        Duration::ZERO,
    )
    .await
    .expect_err("an unanswered pane read must fail");

    assert_eq!(error.kind, FleetErrorKind::Transport);
    assert_eq!(error.host.as_deref(), Some("edge"));
    assert!(error.retryable);
    assert_eq!(transport.calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn peek_preserves_a_valid_empty_pane_as_success() {
    let transport = PeekTransport::new(PeekAnswer::Empty, true);
    let client = crate::jobs::JobClient::new(&transport);
    let pane = super::peek_session(
        &client,
        &host("edge", 1),
        "pane",
        Some(Backend::Tmux),
        20,
        Duration::ZERO,
    )
    .await
    .expect("an explicitly empty pane is valid");

    assert_eq!(pane.host, "edge");
    assert_eq!(pane.session, "pane");
    assert_eq!(pane.backend, Backend::Tmux);
    assert!(pane.text.is_empty());
    assert_eq!(transport.calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn peek_reports_a_missing_session_as_not_found_with_host() {
    let transport = PeekTransport::new(PeekAnswer::Empty, false);
    let client = crate::jobs::JobClient::new(&transport);
    let error = super::peek_session(
        &client,
        &host("edge", 1),
        "missing",
        Some(Backend::Tmux),
        20,
        Duration::ZERO,
    )
    .await
    .expect_err("a session absent from the listing must be missing");

    assert_eq!(error.kind, FleetErrorKind::NotFound);
    assert_eq!(error.host.as_deref(), Some("edge"));
    assert!(!error.retryable);
    assert_eq!(transport.calls.load(Ordering::SeqCst), 2);
}

/// One name held by both multiplexers on one host.
const AMBIGUOUS_LISTING: &str = "now\t100\ntmux\t1\t0\t1\tpane\nzellij\tpane [Created 5s ago]\n";

#[tokio::test]
async fn an_unhinted_name_held_by_both_backends_is_refused_not_guessed() {
    // Listing order used to decide: tmux is listed first, so an unhinted
    // peek read the tmux pane even when the caller meant the zellij one.
    let transport = PeekTransport::with_listing(PeekAnswer::Empty, AMBIGUOUS_LISTING);
    let client = crate::jobs::JobClient::new(&transport);
    let error = super::locate_session(&client, &host("edge", 1), "pane", None)
        .await
        .expect_err("an ambiguous name must not resolve to either backend");

    assert_eq!(error.kind, FleetErrorKind::Refused);
    assert_eq!(error.host.as_deref(), Some("edge"));
    assert!(!error.retryable);
    assert!(error.message.contains("pane"), "{error:?}");
    assert!(error.message.contains("tmux"), "{error:?}");
    assert!(error.message.contains("zellij"), "{error:?}");
    assert!(error.message.contains("backend"), "{error:?}");
    // Context and listing only: the refusal reaches no pane.
    assert_eq!(transport.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_backend_hint_resolves_a_name_held_by_both_backends() {
    for want in [Backend::Tmux, Backend::Zellij] {
        let transport = PeekTransport::with_listing(PeekAnswer::Empty, AMBIGUOUS_LISTING);
        let client = crate::jobs::JobClient::new(&transport);
        let found = super::locate_session(&client, &host("edge", 1), "pane", Some(want))
            .await
            .expect("a hint selects exactly one backend");
        assert_eq!(found, want);
    }
}

#[test]
fn peek_wrapped_session_errors_retain_fleet_class_and_host() {
    let malformed = JobClientError::Session(SessionError::MalformedName {
        name: "bad\nname".to_owned(),
    });
    let error = FleetError::from(malformed);
    assert_eq!(error.kind, FleetErrorKind::Refused);
    assert_eq!(error.host, None);
    assert!(!error.retryable);

    let missing = JobClientError::Session(SessionError::NoSuchSession {
        name: "missing".to_owned(),
        host: "edge".to_owned(),
    });
    let error = FleetError::from(missing);
    assert_eq!(error.kind, FleetErrorKind::NotFound);
    assert_eq!(error.host.as_deref(), Some("edge"));
    assert!(!error.retryable);

    let malformed_pane = JobClientError::Session(SessionError::MalformedPeek {
        host: "edge".to_owned(),
        reason: "invalid base64".to_owned(),
    });
    let error = FleetError::from(malformed_pane);
    assert_eq!(error.kind, FleetErrorKind::Other);
    assert_eq!(error.host.as_deref(), Some("edge"));
    assert!(!error.retryable);

    let transport = JobClientError::Session(SessionError::Transport {
        host: "edge".to_owned(),
        name: "pane".to_owned(),
        source: TransportError::Unreachable {
            host: "edge".to_owned(),
            message: "offline".to_owned(),
        },
    });
    let error = FleetError::from(transport);
    assert_eq!(error.kind, FleetErrorKind::Transport);
    assert_eq!(error.host.as_deref(), Some("edge"));
    assert!(error.retryable);
}

#[test]
fn peek_remote_failure_keeps_its_host_when_classified_as_other() {
    let error = FleetError::from(JobClientError::RemoteFailed {
        operation: "peek".to_owned(),
        host: "edge".to_owned(),
        exit: 70,
        stderr: "pane dump failed".to_owned(),
    });

    assert_eq!(error.kind, FleetErrorKind::Other);
    assert_eq!(error.host.as_deref(), Some("edge"));
    assert!(!error.retryable);
    assert!(error.message.contains("peek on edge failed"));
}

#[test]
fn acknowledged_run_progress_keeps_failure_host_and_target_context() {
    let error = JobClientError::AcknowledgedRunProgress {
        run_id: RunId::parse("a".repeat(64)).expect("valid run ID"),
        member_id: "member-1".to_owned(),
        job_id: "job-1".to_owned(),
        host: "target".to_owned(),
        source: Box::new(JobClientError::Transport(TransportError::Unreachable {
            host: "authority".to_owned(),
            message: "connection refused".to_owned(),
        })),
    };
    assert_eq!(error.host(), Some("authority"));
    let boxed_source = error::Error::source(&error)
        .and_then(|source| source.downcast_ref::<Box<JobClientError>>())
        .expect("thiserror exposes the concrete boxed source as the cause");
    assert!(
        matches!(boxed_source.as_ref(), JobClientError::Transport(_)),
        "the boxed source must retain its typed transport cause"
    );

    let fleet = FleetError::from(error);
    assert_eq!(fleet.kind, FleetErrorKind::Transport);
    assert_eq!(fleet.host.as_deref(), Some("authority"));
    assert!(!fleet.retryable);
    assert!(
        fleet
            .message
            .contains("target target acknowledged job job-1")
    );
    assert!(fleet.message.contains("run "));
    assert!(fleet.message.contains("member member-1"));
    assert!(fleet.message.contains("reconcile before retrying"));
}

#[test]
fn partial_gang_launch_keeps_failure_class_and_host_without_retrying() {
    let error = JobClientError::PartialGangLaunch {
        submission_id: "sweep-1".to_owned(),
        acknowledged: vec![GangRankAcknowledgement {
            rank: 0,
            host: "rank-host".to_owned(),
            job_id: JobId::parse("sd-00000000000000000000000000").expect("valid job ID"),
            origin: SubmitOrigin::Created,
        }],
        source: Box::new(JobClientError::Transport(TransportError::Unreachable {
            host: "failure-host".to_owned(),
            message: "connection refused".to_owned(),
        })),
    };

    let fleet = FleetError::from(error);
    assert_eq!(fleet.kind, FleetErrorKind::Transport);
    assert_eq!(fleet.host.as_deref(), Some("failure-host"));
    assert!(!fleet.retryable);
    assert!(fleet.message.contains("submission sweep-1"));
    assert!(fleet.message.contains("rank 0 on rank-host"));
    assert!(fleet.message.contains("failure-host"));
}

#[test]
fn partial_gang_cleanup_keeps_its_existing_class_and_nested_failure_host() {
    use crate::jobs::JobClientError as E;

    let error = E::PartialGangLaunch {
        submission_id: "sweep-1".to_owned(),
        acknowledged: vec![GangRankAcknowledgement {
            rank: 0,
            host: "rank-host".to_owned(),
            job_id: JobId::parse("sd-00000000000000000000000000").expect("valid job ID"),
            origin: SubmitOrigin::Created,
        }],
        source: Box::new(E::GangCleanupUnresolved {
            submission_id: "sweep-1".to_owned(),
            source: Box::new(E::Transport(TransportError::Unreachable {
                host: "failure-host".to_owned(),
                message: "connection refused".to_owned(),
            })),
            unresolved: 1,
            first_job_id: "rank-0-job".to_owned(),
            reason: "cancel was not confirmed".to_owned(),
        }),
    };

    assert_eq!(error.host(), Some("failure-host"));
    let fleet = FleetError::from(error);
    assert_eq!(fleet.kind, FleetErrorKind::Other);
    assert_eq!(fleet.host.as_deref(), Some("failure-host"));
    assert!(!fleet.retryable);
    assert!(fleet.message.contains("cleanup unresolved for 1 rank(s)"));
    assert!(fleet.message.contains("connection refused"));
}

#[tokio::test]
async fn a_job_no_host_has_is_not_found_and_a_dead_host_does_not_end_the_search() {
    // The search skips a host it could not ask and keeps going: with the
    // dead machine first, a face that stopped there would report a job as
    // missing while the host holding it was never asked.
    let transport = LocalTransport::new().with_unreachable("ghost");
    let client = crate::jobs::JobClient::new(&transport);
    let hosts = [host("ghost", 1), host("sandbox", 1)];
    let id = JobId::mint();
    assert!(
        super::locate_job(
            &client,
            &hosts,
            &id,
            super::ReadBounds::new(4, std_time::Duration::ZERO)
        )
        .await
        .is_none(),
        "no host holds a job that was never submitted"
    );
}

#[tokio::test]
async fn a_missing_job_with_an_unreachable_host_is_not_confirmed_absent() {
    let transport = LocalTransport::new().with_unreachable("ghost");
    let client = crate::jobs::JobClient::new(&transport);
    let hosts = [host("ghost", 1), host("sandbox", 1)];
    let id = JobId::mint();

    let result = super::lookup_job(
        &client,
        &hosts,
        &id,
        super::ReadBounds::new(2, std_time::Duration::ZERO),
    )
    .await;

    assert!(matches!(result, JobLookup::Unavailable { .. }));
    assert!(
        !matches!(result, JobLookup::NotFound { .. }),
        "an unreachable host cannot support an authoritative absence"
    );
    assert!(
        super::locate_job(
            &client,
            &hosts,
            &id,
            super::ReadBounds::new(2, std_time::Duration::ZERO)
        )
        .await
        .is_none(),
        "compatibility lookup still returns None"
    );
}

#[tokio::test]
async fn all_reachable_hosts_missing_a_job_confirm_not_found() {
    let transport = LocalTransport::new();
    let client = crate::jobs::JobClient::new(&transport);
    let hosts = [
        host(&format!("lookup-empty-a-{}", process::id()), 1),
        host(&format!("lookup-empty-b-{}", process::id()), 1),
    ];
    let id = JobId::mint();

    match super::lookup_job(
        &client,
        &hosts,
        &id,
        super::ReadBounds::new(2, std_time::Duration::ZERO),
    )
    .await
    {
        JobLookup::NotFound { evidence } => {
            assert_eq!(evidence.queried, 2);
            assert_eq!(evidence.answered, 2);
            assert_eq!(evidence.failed, 0);
            assert!(evidence.failures.is_empty());
        }
        other => panic!("all hosts answered without the job: {other:?}"),
    }
}

#[tokio::test]
async fn a_found_job_succeeds_even_when_another_host_is_unavailable() {
    let transport = LocalTransport::new().with_unreachable("lookup-found-ghost");
    let client = crate::jobs::JobClient::new(&transport);
    let ghost = host("lookup-found-ghost", 1);
    let target = host(&format!("lookup-found-target-{}", process::id()), 1);
    let context = client.context(&target).await.unwrap();
    let id = JobId::mint();
    let job_dir = PathBuf::from(context.state_root.job_dir(&id));
    fs::create_dir_all(&job_dir).unwrap();
    fs::create_dir_all(context.state_root.active_dir()).unwrap();
    fs::write(context.state_root.active_entry(&id), b"").unwrap();
    fs::write(job_dir.join("status"), b"exited:0\n").unwrap();
    let target_name = target.name.clone();
    let hosts = [ghost, target];

    match super::lookup_job(
        &client,
        &hosts,
        &id,
        super::ReadBounds::new(2, std_time::Duration::ZERO),
    )
    .await
    {
        JobLookup::Found { location, evidence } => {
            assert_eq!(location.host.name, target_name);
            assert_eq!(location.status, JobStatus::Exited(0));
            assert_eq!(evidence.failed, 1);
            assert_eq!(evidence.failures[0].host, "lookup-found-ghost");
        }
        other => panic!("the target record was not found: {other:?}"),
    }
}

#[tokio::test]
async fn a_malformed_poll_is_unavailable_and_keeps_parse_evidence() {
    let transport = LocalTransport::new();
    let client = crate::jobs::JobClient::new(&transport);
    let target = host(&format!("lookup-malformed-{}", process::id()), 1);
    let context = client.context(&target).await.unwrap();
    let bad_id = "not-a-job";
    let job_dir = PathBuf::from(context.state_root.path())
        .join("jobs")
        .join(bad_id);
    fs::create_dir_all(&job_dir).unwrap();
    fs::create_dir_all(context.state_root.active_dir()).unwrap();
    fs::write(context.state_root.active_dir() + "/" + bad_id, b"").unwrap();

    let hosts = [target];
    let id = JobId::mint();
    let result = super::lookup_job(
        &client,
        &hosts,
        &id,
        super::ReadBounds::new(1, std_time::Duration::ZERO),
    )
    .await;
    match result {
        JobLookup::Unavailable { evidence } => {
            assert_eq!(evidence.answered, 0);
            assert_eq!(evidence.failed, 1);
            assert_eq!(evidence.failures.len(), 1);
            assert_eq!(evidence.failures[0].kind, FleetErrorKind::Transport);
            assert!(!evidence.failures[0].retryable);
            assert!(evidence.failures[0].message.contains("not a job id"));
        }
        other => panic!("malformed poll was treated as an answer: {other:?}"),
    }
}

#[tokio::test]
async fn job_lookup_failure_evidence_has_a_fixed_retention_bound() {
    let mut transport = LocalTransport::new();
    let mut hosts = Vec::new();
    for index in 0..(super::MAX_JOB_LOOKUP_FAILURES + 4) {
        let name = format!("lookup-failure-{index}-{}", process::id());
        transport = transport.with_unreachable(name.clone());
        hosts.push(host(&name, 1));
    }
    let client = crate::jobs::JobClient::new(&transport);
    let result = super::lookup_job(
        &client,
        &hosts,
        &JobId::mint(),
        super::ReadBounds::new(4, std_time::Duration::ZERO),
    )
    .await;

    match result {
        JobLookup::Unavailable { evidence } => {
            assert_eq!(evidence.failed, super::MAX_JOB_LOOKUP_FAILURES + 4);
            assert_eq!(evidence.failures.len(), super::MAX_JOB_LOOKUP_FAILURES);
            assert_eq!(evidence.omitted_failures, 4);
        }
        other => panic!("all poll failures were not retained as unavailable: {other:?}"),
    }
}

#[tokio::test]
async fn job_lookup_respects_the_requested_concurrency_bound() {
    let transport = LookupConcurrencyTransport::default();
    let client = crate::jobs::JobClient::new(&transport);
    let hosts: Vec<_> = (0..8)
        .map(|index| host(&format!("lookup-bound-{index}-{}", process::id()), 1))
        .collect();

    let result = super::lookup_job(
        &client,
        &hosts,
        &JobId::mint(),
        super::ReadBounds::new(2, std_time::Duration::ZERO),
    )
    .await;

    assert!(matches!(result, JobLookup::NotFound { .. }));
    assert_eq!(transport.peak.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn a_host_that_stalls_after_its_probe_is_unavailable_within_the_deadline() {
    // The poll used to be awaited with no deadline, so a host that
    // accepted the session and went quiet held the lookup, and every face
    // waiting on it, for as long as the channel stayed open.
    let transport = StalledPollTransport::default();
    let client = crate::jobs::JobClient::new(&transport);
    let hosts = [host("stall-poll", 1), host("answer-poll", 1)];
    let deadline = Duration::from_millis(300);
    let started = time::Instant::now();

    // The paused clock advances to the guard if the deadline regresses,
    // so a lost bound fails here instead of hanging the suite.
    let result = time::timeout(
        Duration::from_secs(60),
        super::lookup_job(
            &client,
            &hosts,
            &JobId::mint(),
            super::ReadBounds::new(2, deadline),
        ),
    )
    .await
    .expect("the lookup is bounded by its read deadline");

    let elapsed = started.elapsed();
    assert!(elapsed >= deadline && elapsed < deadline * 2, "{elapsed:?}");
    match result {
        JobLookup::Unavailable { evidence } => {
            assert_eq!(evidence.queried, 2);
            assert_eq!(evidence.answered, 1);
            assert_eq!(evidence.failed, 1);
            assert_eq!(evidence.failures[0].host, "stall-poll");
            assert_eq!(evidence.failures[0].kind, FleetErrorKind::Transport);
            assert!(evidence.failures[0].retryable);
        }
        other => panic!("a stalled host was not an unavailable lookup: {other:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn a_cancel_resolution_bounds_a_host_that_stalls_after_its_probe() {
    // The same deadline covers the polls a cancel resolves its targets
    // with, by id and by selector: a stalled host is one unreachable host
    // and the cancel is reported incomplete, never left waiting.
    let hosts = [host("stall-cancel", 1), host("answer-cancel", 1)];
    let bounds = super::ReadBounds::new(2, Duration::from_millis(300));

    for selector in [CancelSelector::Job(JobId::mint()), CancelSelector::AllMine] {
        // A fresh session per selector: the fixture answers only the first
        // command on a host as its capability probe.
        let transport = StalledPollTransport::default();
        let client = crate::jobs::JobClient::new(&transport);
        let resolution = time::timeout(
            Duration::from_secs(60),
            jobs::resolve_cancel(&client, &hosts, &selector, bounds),
        )
        .await
        .expect("the cancel resolution is bounded by its read deadline");
        assert!(resolution.targets.is_empty(), "{selector:?}");
        assert_eq!(
            resolution.unreachable_hosts(),
            ["stall-cancel"],
            "{selector:?}"
        );
        assert!(
            matches!(
                resolution.unreachable[0].error,
                JobClientError::Transport(TransportError::ReadTimedOut {
                    timeout_ms: 300,
                    ..
                })
            ),
            "{selector:?}: {:?}",
            resolution.unreachable[0].error
        );
    }
}

#[cfg(feature = "system")]
#[tokio::test(start_paused = true)]
async fn gang_watch_preparation_bounds_a_host_that_stalls_after_its_probe() {
    // The manifest, member and run reads a watch makes before its
    // approval ran with no deadline, so a host that accepted the session
    // and went quiet held watch start for as long as the channel stayed
    // open. Each read is now one bounded read.
    let deadline = Duration::from_millis(300);
    let bounds = super::ReadBounds::new(1, deadline);
    let legacy = super::GangWatchSpec {
        gang_id: "gang".to_owned(),
        run_id: None,
        on: "@all".to_owned(),
        interval_secs: 2,
        grace_secs: 1,
    };

    // The legacy path: the manifest read stalls, and a host that never
    // answered is unavailable, neither a smaller gang nor evidence that
    // the membership changed.
    let transport = StalledPollTransport::default();
    let client = crate::jobs::JobClient::new(&transport);
    let hosts = [host("stall-gang", 1)];
    let started = time::Instant::now();
    let result = time::timeout(
        Duration::from_secs(60),
        super::snapshot_gang_watch(&client, &hosts, &legacy, bounds),
    )
    .await
    .expect("the legacy snapshot is bounded by its read deadline");
    let elapsed = started.elapsed();
    assert!(elapsed >= deadline && elapsed < deadline * 2, "{elapsed:?}");
    match result {
        Err(super::GangWatchError::Polling(JobClientError::Transport(
            TransportError::ReadTimedOut {
                host,
                timeout_ms: 300,
            },
        ))) => assert_eq!(host, "stall-gang"),
        other => panic!("a stalled manifest read was not unavailable: {other:?}"),
    }

    // The strict member read the legacy path makes next.
    let transport = StalledPollTransport::default();
    let client = crate::jobs::JobClient::new(&transport);
    let error = time::timeout(
        Duration::from_secs(60),
        client.jobs_of_manifest_strict(&hosts, "gang", deadline),
    )
    .await
    .expect("the strict member read is bounded by its read deadline")
    .expect_err("a stalled member read is not an empty membership");
    assert!(
        matches!(
            &error,
            JobClientError::Transport(
                TransportError::ReadTimedOut { host, timeout_ms: 300 }
            ) if host == "stall-gang"
        ),
        "{error}"
    );

    // The authority path, by name and by exact run: the catalog and the
    // run record are read from the locator, and a stall there is a typed
    // polling failure the faces report as unavailable.
    let authority = TokenAuthority {
        locator: "stall-authority".to_owned(),
        machine_id: "machine-stall-authority".to_owned(),
        namespace: "fleet".to_owned(),
    };
    let inventory = [host("stall-authority", 1)];
    let exact = super::GangWatchSpec {
        run_id: Some(RunId::parse("c".repeat(64)).unwrap()),
        ..legacy.clone()
    };
    for spec in [legacy, exact] {
        let transport = StalledPollTransport::default();
        let client = crate::jobs::JobClient::with_authority(&transport, authority.clone());
        let started = time::Instant::now();
        let result = time::timeout(
            Duration::from_secs(60),
            super::snapshot_gang_watch_with_authority(
                &client, &authority, &inventory, &inventory, &spec, bounds,
            ),
        )
        .await
        .expect("the authority snapshot is bounded by its read deadline");
        let elapsed = started.elapsed();
        assert!(
            elapsed >= deadline && elapsed < deadline * 2,
            "{elapsed:?}: {result:?}"
        );
        match result {
            Err(super::GangWatchError::Polling(JobClientError::Transport(
                TransportError::ReadTimedOut {
                    host,
                    timeout_ms: 300,
                },
            ))) => assert_eq!(host, "stall-authority"),
            other => panic!("a stalled authority read was not a polling failure: {other:?}"),
        }
    }
}

#[test]
fn read_bounds_take_the_configured_fan_out_and_deadline() {
    let mut config = crate::Config::default();
    config.defaults.max_concurrent = 0;
    config.defaults.telemetry_timeout = Duration::from_millis(1500);

    let bounds = super::ReadBounds::of(&config);

    assert_eq!(bounds.concurrency, 1, "a zero fan-out would never poll");
    assert_eq!(bounds.deadline, Duration::from_millis(1500));
}

#[test]
fn unavailable_error_preserves_retryability_host_and_serialized_evidence() {
    let evidence = JobLookupEvidence {
        queried: 2,
        answered: 1,
        failed: 1,
        failures: vec![JobLookupFailure {
            host: "ghost".to_owned(),
            kind: FleetErrorKind::Transport,
            retryable: true,
            message: "simulated unreachable host".to_owned(),
            truncated: false,
        }],
        omitted_failures: 0,
    };

    let error = evidence.unavailable_error("sd-01JTESTTESTTESTTESTTESTTES");
    assert_eq!(error.kind, FleetErrorKind::Transport);
    assert_eq!(error.host.as_deref(), Some("ghost"));
    assert!(error.retryable);
    assert!(error.message.contains("ghost"));
    let json = serde_json::to_value(&evidence).unwrap();
    assert_eq!(json["failures"][0]["kind"], "transport");
    assert_eq!(json["failures"][0]["retryable"], true);
}

#[test]
fn unavailable_error_refuses_retry_when_evidence_is_incomplete_or_malformed() {
    let mut evidence = JobLookupEvidence {
        queried: 2,
        answered: 0,
        failed: 2,
        failures: vec![JobLookupFailure {
            host: "ghost".to_owned(),
            kind: FleetErrorKind::Transport,
            retryable: true,
            message: "simulated unreachable host".to_owned(),
            truncated: false,
        }],
        omitted_failures: 1,
    };
    assert!(!evidence.unavailable_error("job").retryable);

    evidence.omitted_failures = 0;
    evidence.failed = 1;
    evidence.failures[0].retryable = false;
    assert!(!evidence.unavailable_error("job").retryable);

    let huge_job = "j".repeat(super::MAX_JOB_LOOKUP_FAILURE_MESSAGE_BYTES * 2);
    let error = evidence.unavailable_error(&huge_job);
    assert!(error.message.len() <= super::MAX_JOB_LOOKUP_FAILURE_MESSAGE_BYTES);
}

#[tokio::test]
async fn ping_rejects_a_missing_or_nonzero_exit_status() {
    struct Answer(Option<i32>);
    impl transport::Transport for Answer {
        fn exec<'a>(
            &'a self,
            _host: &'a crate::Host,
            command: &'a str,
            stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            assert_eq!(command, "true");
            assert!(stdin.is_none());
            Box::pin(async move {
                Ok(ExecOutcome {
                    exit: self.0,
                    ..ExecOutcome::default()
                })
            })
        }
    }
    for exit in [None, Some(1)] {
        let error = super::ping(&Answer(exit), &host("failed-ping", 1))
            .await
            .unwrap_err();
        assert_eq!(error.kind, FleetErrorKind::Transport);
        assert_eq!(error.host.as_deref(), Some("failed-ping"));
        assert!(!error.retryable);
    }
}

#[tokio::test]
async fn a_ping_times_the_round_trip_and_names_the_host_that_did_not_answer() {
    let transport = LocalTransport::new().with_unreachable("ghost");
    let reachable = super::ping(&transport, &host("sandbox", 1))
        .await
        .expect("the local transport answers");
    // Only that it was measured: a machine fast enough to answer in under
    // a millisecond is not a failure.
    assert!(reachable.elapsed_ms < 60_000);

    let error = super::ping(&transport, &host("ghost", 1))
        .await
        .expect_err("a host that is not there does not answer");
    assert!(error.message.contains("ghost"), "{error:?}");
    assert!(error.retryable, "an unreachable ping is safe to retry");
    assert_eq!(error.host.as_deref(), Some("ghost"));
}

#[tokio::test]
async fn a_fleet_ping_keeps_the_hosts_order_and_says_which_rows_to_retry() {
    let transport = LocalTransport::new().with_unreachable("ghost");
    let hosts = [host("sandbox", 1), host("ghost", 1)];
    let rows = super::ping_all(&transport, &hosts, 1, Duration::ZERO).await;
    assert_eq!(rows.len(), 2, "{rows:?}");

    assert_eq!(rows[0].host, "sandbox");
    assert!(rows[0].ok, "{rows:?}");
    assert!(rows[0].elapsed_ms < 60_000);
    assert_eq!(rows[0].retryable, None);
    assert_eq!(rows[0].error, None);
    // Absent rather than null: the success row is the row it always was.
    let json = serde_json::to_value(&rows[0]).unwrap();
    assert!(json.get("retryable").is_none(), "{json}");
    assert!(json.get("error").is_none(), "{json}");

    assert_eq!(rows[1].host, "ghost");
    assert!(!rows[1].ok, "{rows:?}");
    assert_eq!(rows[1].retryable, Some(true), "{rows:?}");
    assert!(
        rows[1]
            .error
            .as_deref()
            .is_some_and(|e| e.contains("ghost")),
        "{rows:?}"
    );
    let json = serde_json::to_value(&rows[1]).unwrap();
    assert_eq!(json["retryable"], true, "{json}");
    assert!(json["error"].is_string(), "{json}");
}

/// A transport that connects and then never speaks: the handshake
/// completes, `true` never returns.
struct Silent;
impl transport::Transport for Silent {
    fn exec<'a>(
        &'a self,
        _host: &'a crate::Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        Box::pin(future::pending())
    }
}

#[tokio::test]
async fn a_host_that_never_answers_is_a_retryable_failure_at_the_bound() {
    // One silent host must not hold every face indefinitely when the
    // transport never gives up.
    let bound = Duration::from_millis(50);
    let started = std_time::Instant::now();
    let hosts = [host("mute1", 1), host("mute2", 1)];
    let rows = super::ping_all(&Silent, &hosts, 2, bound).await;
    let took = started.elapsed();
    assert!(
        took < Duration::from_secs(1),
        "two silent hosts under a 50 ms bound took {took:?}"
    );
    assert_eq!(rows.len(), 2, "{rows:?}");
    for (row, name) in rows.iter().zip(["mute1", "mute2"]) {
        assert_eq!(row.host, name, "{rows:?}");
        assert!(!row.ok, "{rows:?}");
        assert_eq!(
            row.retryable,
            Some(true),
            "a `true` that timed out repeats no work"
        );
        // Wall time to the failure, not zero: a slow refusal and a fast
        // one are different facts.
        assert!(row.elapsed_ms >= 50, "{rows:?}");
        let error = row.error.as_deref().unwrap_or_default();
        assert!(error.contains("no answer within 50 ms"), "{rows:?}");
        assert!(error.contains(name), "{rows:?}");
    }
}

#[tokio::test]
async fn a_zero_timeout_leaves_the_probe_unbounded() {
    // Zero means "no bound", as `RunOptions::timeout` reads it. Prove
    // the unbounded path still answers (rather than timing out at once)
    // with a transport that does answer, and prove a bounded silent
    // host fails; racing an unbounded `Silent` would hang the test.
    let transport = LocalTransport::new();
    let row = super::ping_report(&transport, &host("sandbox", 1), Duration::ZERO).await;
    assert!(row.ok, "{row:?}");

    let row = super::ping_report(&Silent, &host("mute", 1), Duration::from_millis(20)).await;
    assert!(!row.ok, "{row:?}");
    assert!(row.elapsed_ms >= 20, "{row:?}");
}

#[tokio::test]
async fn a_failed_ping_row_carries_the_time_it_took_to_fail() {
    struct Slow;
    impl transport::Transport for Slow {
        fn exec<'a>(
            &'a self,
            host: &'a crate::Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            Box::pin(async move {
                time::sleep(Duration::from_millis(30)).await;
                Err(TransportError::Unreachable {
                    host: host.name.clone(),
                    message: "connection refused".to_owned(),
                })
            })
        }
    }
    let row = super::ping_report(&Slow, &host("slow", 1), Duration::from_secs(5)).await;
    assert!(!row.ok, "{row:?}");
    assert_eq!(row.retryable, Some(true), "{row:?}");
    assert!(row.elapsed_ms >= 30, "{row:?}");
}

#[tokio::test]
async fn a_ping_row_says_whether_the_probe_ran_separately_from_whether_to_retry() {
    // The CLI sorts rows into `unreachable` and `failed` the way `run`
    // does: on whether the command ran, never on `retryable`. A refused
    // authentication is not retryable and did not run; a probe that ran
    // and returned 1 is not retryable and did run. Sorting on
    // `retryable` called both `failed`, and the same host was
    // `unreachable` (exit 3) to `run` and `failed` (exit 1) to `ping`.
    struct Refused;
    impl transport::Transport for Refused {
        fn exec<'a>(
            &'a self,
            host: &'a crate::Host,
            _command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            Box::pin(async move {
                Err(TransportError::AuthFailed {
                    host: host.name.clone(),
                    message: "publickey".to_owned(),
                })
            })
        }
    }
    struct ExitOne;
    impl transport::Transport for ExitOne {
        fn exec<'a>(
            &'a self,
            _host: &'a crate::Host,
            command: &'a str,
            _stdin: Option<&'a [u8]>,
        ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
            assert_eq!(command, "true");
            Box::pin(async move {
                Ok(ExecOutcome {
                    exit: Some(1),
                    stderr: "true: not today".to_owned(),
                    ..ExecOutcome::default()
                })
            })
        }
    }
    let row = super::ping_report(&Refused, &host("locked", 1), Duration::ZERO).await;
    assert!(!row.ok, "{row:?}");
    assert!(!row.ran, "a refused authentication never ran `true`");
    assert_eq!(row.retryable, Some(false), "{row:?}");
    assert_eq!(row.kind, Some(FleetErrorKind::Transport), "{row:?}");
    let json = serde_json::to_value(&row).unwrap();
    assert_eq!(json["ran"], false, "{json}");
    assert_eq!(json["kind"], "transport", "{json}");

    let row = super::ping_report(&ExitOne, &host("odd", 1), Duration::ZERO).await;
    assert!(!row.ok, "{row:?}");
    assert!(row.ran, "a probe that returned 1 did run");
    assert_eq!(row.retryable, Some(false), "{row:?}");
    assert_eq!(row.kind, Some(FleetErrorKind::Transport), "{row:?}");
    assert!(
        row.error
            .as_deref()
            .is_some_and(|e| e.contains("not today")),
        "{row:?}"
    );

    // A transport failure and the bound elapsing are the other side.
    let row = super::ping_report(&Silent, &host("mute", 1), Duration::from_millis(20)).await;
    assert!(!row.ran, "{row:?}");
    assert_eq!(row.retryable, Some(true), "{row:?}");
    let row = super::ping_report(
        &LocalTransport::new().with_unreachable("ghost"),
        &host("ghost", 1),
        Duration::ZERO,
    )
    .await;
    assert!(!row.ran, "{row:?}");
    assert_eq!(row.retryable, Some(true), "{row:?}");

    // And a success ran, with no failure fields.
    let row = super::ping_report(&LocalTransport::new(), &host("sandbox", 1), Duration::ZERO).await;
    assert!(row.ok && row.ran, "{row:?}");
    let json = serde_json::to_value(&row).unwrap();
    assert!(json.get("kind").is_none(), "{json}");
}

#[test]
fn fan_out_start_errors_keep_their_fleet_class() {
    let none = FleetError::from(ExecError::NoHosts);
    assert_eq!(none.kind, FleetErrorKind::NotFound);
    assert_eq!(none.message, "no hosts matched");
    assert_eq!(none.host, None);

    let capped = FleetError::from(ExecError::TooManyHosts { count: 9, cap: 4 });
    assert_eq!(capped.kind, FleetErrorKind::Refused);
    assert!(
        capped
            .message
            .starts_with("9 hosts exceeds the configured limit of 4")
    );

    let render = FleetError::from(ExecError::Render(RenderError::EmptyArgv));
    assert_eq!(render.kind, FleetErrorKind::Other);
    assert_eq!(
        render.message,
        "cannot render a script with an empty argv array"
    );
    assert!(!render.retryable);
}

#[test]
fn watch_kinds_display_as_their_wire_names() {
    assert_eq!(WatchKind::Sync.to_string(), "sync");
    assert_eq!(WatchKind::Gang.to_string(), "gang");
    for kind in [WatchKind::Sync, WatchKind::Gang] {
        let wire = serde_json::to_value(kind).unwrap();
        assert_eq!(wire.as_str(), Some(kind.to_string().as_str()));
    }
}
