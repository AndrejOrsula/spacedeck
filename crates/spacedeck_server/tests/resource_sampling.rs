//! Deterministic checks for the shared resource polling seam.
//!
//! The source below implements the same `ResourceSource` adapter used by the
//! production `Spacedeck` implementation. It records real poll/log adapter
//! calls, blocks selected hosts with notifications, and never starts an SSH
//! daemon or a fake watcher loop.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use spacedeck::Host;
use spacedeck::job::{JobId, LogSlice, PollReport};
use spacedeck::jobs::JobClientError;
use spacedeck::transport::TransportError;
use spacedeck_server::resources::{
    LogRequest, ResourceFuture, ResourcePoller, ResourceScope, ResourceSource,
};

const JOB_ID: &str = "sd-01JTESTTESTTESTTESTTESTTES";

#[derive(Clone)]
struct ScriptedSource {
    poll_calls: Arc<Mutex<Vec<String>>>,
    log_calls: Arc<Mutex<Vec<String>>>,
    active_polls: Arc<AtomicUsize>,
    max_active_polls: Arc<AtomicUsize>,
    active_logs: Arc<AtomicUsize>,
    max_active_logs: Arc<AtomicUsize>,
    release_slow_poll: Arc<tokio::sync::Notify>,
    release_slow_log: Arc<tokio::sync::Notify>,
    slow_poll: Arc<AtomicBool>,
    slow_log: Arc<AtomicBool>,
    fail_next_poll: Arc<AtomicBool>,
    uncertain_poll: Arc<AtomicBool>,
}

impl Default for ScriptedSource {
    fn default() -> Self {
        Self {
            poll_calls: Arc::new(Mutex::new(Vec::new())),
            log_calls: Arc::new(Mutex::new(Vec::new())),
            active_polls: Arc::new(AtomicUsize::new(0)),
            max_active_polls: Arc::new(AtomicUsize::new(0)),
            active_logs: Arc::new(AtomicUsize::new(0)),
            max_active_logs: Arc::new(AtomicUsize::new(0)),
            release_slow_poll: Arc::new(tokio::sync::Notify::new()),
            release_slow_log: Arc::new(tokio::sync::Notify::new()),
            slow_poll: Arc::new(AtomicBool::new(false)),
            slow_log: Arc::new(AtomicBool::new(false)),
            fail_next_poll: Arc::new(AtomicBool::new(false)),
            uncertain_poll: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl ScriptedSource {
    fn calls(&self, logs: bool) -> Vec<String> {
        let calls = if logs {
            &self.log_calls
        } else {
            &self.poll_calls
        };
        calls.lock().expect("calls mutex").clone()
    }

    fn record(calls: &Mutex<Vec<String>>, name: &str) {
        calls.lock().expect("calls mutex").push(name.to_owned());
    }

    fn update_max(maximum: &AtomicUsize, current: usize) {
        let mut old = maximum.load(Ordering::Relaxed);
        while current > old {
            match maximum.compare_exchange_weak(old, current, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(observed) => old = observed,
            }
        }
    }

    fn poll_error(host: &str) -> JobClientError {
        JobClientError::Transport(TransportError::ExecFailed {
            host: host.to_owned(),
            message: "scripted failure".to_owned(),
        })
    }
}

impl ResourceSource for ScriptedSource {
    fn poll_jobs(&self, host: Host) -> ResourceFuture<'_, Result<PollReport, JobClientError>> {
        let name = host.name.clone();
        let calls = Arc::clone(&self.poll_calls);
        let active = Arc::clone(&self.active_polls);
        let maximum = Arc::clone(&self.max_active_polls);
        let release = Arc::clone(&self.release_slow_poll);
        let slow = Arc::clone(&self.slow_poll);
        let fail = Arc::clone(&self.fail_next_poll);
        let uncertain = Arc::clone(&self.uncertain_poll);
        Box::pin(async move {
            Self::record(&calls, &name);
            let current = active.fetch_add(1, Ordering::SeqCst) + 1;
            Self::update_max(&maximum, current);
            if slow.load(Ordering::SeqCst) && name == "slow" {
                release.notified().await;
            }
            active.fetch_sub(1, Ordering::SeqCst);
            if fail.swap(false, Ordering::SeqCst) {
                return Err(Self::poll_error(&name));
            }
            if uncertain.load(Ordering::SeqCst) {
                return Ok(PollReport::parse_complete(&format!(
                    "boot_id\tboot\njob\t{JOB_ID}\trunning\t\tyes,yes\t\t\t\tno\t\tliveness=unknown:process_group_liveness_unknown\npoll_complete\t1\n"
                ))
                .expect("complete uncertain poll"));
            }
            Ok(PollReport::default())
        })
    }

    fn log_metadata(
        &self,
        host: Host,
        id: JobId,
        _stderr: bool,
    ) -> ResourceFuture<'_, Result<LogSlice, JobClientError>> {
        let host_name = host.name.clone();
        let id = id.clone();
        let calls = Arc::clone(&self.log_calls);
        let active = Arc::clone(&self.active_logs);
        let maximum = Arc::clone(&self.max_active_logs);
        let release = Arc::clone(&self.release_slow_log);
        let slow = Arc::clone(&self.slow_log);
        Box::pin(async move {
            Self::record(&calls, &host_name);
            let current = active.fetch_add(1, Ordering::SeqCst) + 1;
            Self::update_max(&maximum, current);
            if slow.load(Ordering::SeqCst) && host_name == "slow" {
                release.notified().await;
            }
            active.fetch_sub(1, Ordering::SeqCst);
            Ok(LogSlice {
                data: Vec::new(),
                next_offset: 0,
                size: u64::try_from(id.to_string().len()).expect("small id"),
                generation: 1,
            })
        })
    }
}

fn make_host(name: &str) -> Host {
    Host {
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
    }
}

fn scope(name: &str) -> ResourceScope {
    ResourceScope::new(name, "full")
}

fn log_request(host: &str) -> LogRequest {
    LogRequest {
        host: make_host(host),
        id: JobId::parse(JOB_ID).expect("valid test job id"),
        stderr: false,
    }
}

async fn wait_for_call(source: &ScriptedSource, logs: bool, expected: &str) {
    for _ in 0..128 {
        if source.calls(logs).iter().any(|name| name == expected) {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("adapter call {expected:?} did not start");
}

#[tokio::test]
async fn slow_first_host_does_not_serialize_the_bounded_job_fanout() {
    let source = ScriptedSource::default();
    source.slow_poll.store(true, Ordering::SeqCst);
    let poller = ResourcePoller::with_limits(Duration::from_secs(30), 16);
    let hosts = vec![make_host("slow"), make_host("fast-1"), make_host("fast-2")];
    let selected_scope = scope("all");
    let source_for_task = source.clone();
    let poller_for_task = poller.clone();
    let task = tokio::spawn(async move {
        poller_for_task
            .poll_jobs(&source_for_task, &selected_scope, &hosts, 2)
            .await
    });

    wait_for_call(&source, false, "fast-2").await;
    assert_eq!(source.max_active_polls.load(Ordering::SeqCst), 2);
    source.release_slow_poll.notify_one();
    let samples = task.await.expect("poll fanout task");
    assert_eq!(samples.len(), 3);
    assert_eq!(source.calls(false).len(), 3);
    assert_eq!(poller.stats().job_turnstiles, 0);
}

#[tokio::test]
async fn overlapping_subscribers_share_one_poll_per_host() {
    let source = ScriptedSource::default();
    source.slow_poll.store(true, Ordering::SeqCst);
    let poller = ResourcePoller::new(Duration::from_secs(30));
    let hosts = vec![make_host("slow")];
    let selected_scope = scope("all");
    let first = {
        let source = source.clone();
        let poller = poller.clone();
        let hosts = hosts.clone();
        let selected_scope = selected_scope.clone();
        tokio::spawn(async move { poller.poll_jobs(&source, &selected_scope, &hosts, 2).await })
    };
    wait_for_call(&source, false, "slow").await;
    let second = {
        let source = source.clone();
        let poller = poller.clone();
        let hosts = hosts.clone();
        let selected_scope = selected_scope.clone();
        tokio::spawn(async move { poller.poll_jobs(&source, &selected_scope, &hosts, 2).await })
    };
    tokio::task::yield_now().await;
    assert_eq!(source.calls(false).len(), 1);
    source.release_slow_poll.notify_one();
    first.await.expect("first subscriber");
    second.await.expect("second subscriber");
    assert_eq!(source.calls(false), vec!["slow"]);
    assert_eq!(poller.stats().job_turnstiles, 0);
}

#[tokio::test]
async fn cancelling_queued_subscribers_cleans_the_host_turnstile() {
    let source = ScriptedSource::default();
    source.slow_poll.store(true, Ordering::SeqCst);
    let poller = ResourcePoller::new(Duration::from_secs(30));
    let hosts = vec![make_host("slow")];
    let selected_scope = scope("all");
    let first = {
        let source = source.clone();
        let poller = poller.clone();
        let hosts = hosts.clone();
        let selected_scope = selected_scope.clone();
        tokio::spawn(async move { poller.poll_jobs(&source, &selected_scope, &hosts, 1).await })
    };
    wait_for_call(&source, false, "slow").await;
    let second = {
        let source = source.clone();
        let poller = poller.clone();
        let hosts = hosts.clone();
        let selected_scope = selected_scope.clone();
        tokio::spawn(async move { poller.poll_jobs(&source, &selected_scope, &hosts, 1).await })
    };
    for _ in 0..128 {
        if source.calls(false).len() == 1 && poller.stats().job_turnstiles == 1 {
            tokio::task::yield_now().await;
            break;
        }
        tokio::task::yield_now().await;
    }
    first.abort();
    second.abort();
    let _ = first.await;
    let _ = second.await;
    assert_eq!(poller.stats().job_turnstiles, 0);
}

#[tokio::test]
async fn overlapping_log_subscribers_share_metadata_and_bound_per_host_work() {
    let source = ScriptedSource::default();
    source.slow_log.store(true, Ordering::SeqCst);
    let poller = ResourcePoller::new(Duration::from_secs(30));
    let requests = vec![log_request("slow"), log_request("slow")];
    let selected_scope = scope("all");
    let first = {
        let source = source.clone();
        let poller = poller.clone();
        let requests = requests.clone();
        let selected_scope = selected_scope.clone();
        tokio::spawn(async move {
            poller
                .poll_logs(&source, &selected_scope, &requests, 2)
                .await
        })
    };
    wait_for_call(&source, true, "slow").await;
    let second = {
        let source = source.clone();
        let poller = poller.clone();
        let requests = requests.clone();
        let selected_scope = selected_scope.clone();
        tokio::spawn(async move {
            poller
                .poll_logs(&source, &selected_scope, &requests, 2)
                .await
        })
    };
    tokio::task::yield_now().await;
    assert_eq!(source.calls(true).len(), 1);
    assert_eq!(source.max_active_logs.load(Ordering::SeqCst), 1);
    source.release_slow_log.notify_one();
    assert_eq!(first.await.expect("first logs").len(), 2);
    assert_eq!(second.await.expect("second logs").len(), 2);
    assert_eq!(source.calls(true).len(), 1);
    assert_eq!(poller.stats().log_turnstiles, 0);
}

#[tokio::test]
async fn a_slow_log_host_does_not_fill_the_fanout_with_waiters() {
    let source = ScriptedSource::default();
    source.slow_log.store(true, Ordering::SeqCst);
    let poller = ResourcePoller::new(Duration::from_secs(30));
    let requests = vec![
        log_request("slow"),
        log_request("slow"),
        log_request("fast"),
    ];
    let selected_scope = scope("all");
    let source_for_task = source.clone();
    let poller_for_task = poller.clone();
    let requests_for_task = requests.clone();
    let scope_for_task = selected_scope.clone();
    let task = tokio::spawn(async move {
        poller_for_task
            .poll_logs(&source_for_task, &scope_for_task, &requests_for_task, 2)
            .await
    });

    wait_for_call(&source, true, "fast").await;
    assert_eq!(source.max_active_logs.load(Ordering::SeqCst), 2);
    source.release_slow_log.notify_one();
    let samples = task.await.expect("log fanout task");
    assert_eq!(samples.len(), requests.len());
    assert_eq!(source.calls(true).len(), 2);
    assert_eq!(poller.stats().log_turnstiles, 0);
}

#[tokio::test]
async fn shared_poller_bounds_work_across_disjoint_scopes() {
    let source = ScriptedSource::default();
    source.slow_poll.store(true, Ordering::SeqCst);
    let poller = ResourcePoller::with_limits_and_concurrency(Duration::from_secs(30), 16, 1);
    let slow_hosts = vec![make_host("slow")];
    let fast_hosts = vec![make_host("fast")];
    let slow_scope = scope("slow-selection");
    let fast_scope = scope("fast-selection");

    let slow = {
        let source = source.clone();
        let poller = poller.clone();
        let slow_scope = slow_scope.clone();
        tokio::spawn(async move { poller.poll_jobs(&source, &slow_scope, &slow_hosts, 1).await })
    };
    wait_for_call(&source, false, "slow").await;

    let fast = {
        let source = source.clone();
        let poller = poller.clone();
        let fast_scope = fast_scope.clone();
        tokio::spawn(async move { poller.poll_jobs(&source, &fast_scope, &fast_hosts, 1).await })
    };
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert_eq!(source.calls(false), vec!["slow"]);
    assert_eq!(source.max_active_polls.load(Ordering::SeqCst), 1);

    source.release_slow_poll.notify_one();
    slow.await.expect("slow scope poll");
    fast.await.expect("fast scope poll");
    assert_eq!(source.calls(false), vec!["slow", "fast"]);
    assert_eq!(poller.stats().job_turnstiles, 0);
}

#[tokio::test]
async fn a_zero_configured_read_bound_still_makes_serial_progress() {
    // Configuration accepts zero during deserialization, but an async fan-out
    // must still make progress. This is the server's lower-bound contract for
    // every read sweep that passes `defaults.max_concurrent` into the poller.
    let source = ScriptedSource::default();
    source.slow_poll.store(true, Ordering::SeqCst);
    let poller = ResourcePoller::new(Duration::from_secs(30));
    let hosts = vec![make_host("slow"), make_host("fast")];
    let selected_scope = scope("all");
    let source_for_task = source.clone();
    let poller_for_task = poller.clone();
    let hosts_for_task = hosts.clone();
    let scope_for_task = selected_scope.clone();
    let task = tokio::spawn(async move {
        poller_for_task
            .poll_jobs(&source_for_task, &scope_for_task, &hosts_for_task, 0)
            .await
    });

    wait_for_call(&source, false, "slow").await;
    tokio::task::yield_now().await;
    assert_eq!(source.max_active_polls.load(Ordering::SeqCst), 1);
    assert_eq!(source.calls(false), vec!["slow"]);
    source.release_slow_poll.notify_one();
    let samples = task.await.expect("serial zero-bound poll");
    assert_eq!(samples.len(), hosts.len());
    assert_eq!(source.calls(false), vec!["slow", "fast"]);
}

#[tokio::test]
async fn failures_are_retried_and_scopes_do_not_cross_cache_boundaries() {
    let source = ScriptedSource::default();
    let poller = ResourcePoller::with_limits(Duration::from_secs(30), 2);
    let hosts = vec![make_host("one")];

    source.fail_next_poll.store(true, Ordering::SeqCst);
    let failed = poller.poll_jobs(&source, &scope("all"), &hosts, 1).await;
    assert!(failed[0].result.is_err());

    let retried = poller.poll_jobs(&source, &scope("all"), &hosts, 1).await;
    assert!(retried[0].result.is_ok());
    assert_eq!(source.calls(false).len(), 2);

    poller
        .poll_jobs(&source, &scope("other-selection"), &hosts, 1)
        .await;
    assert_eq!(source.calls(false).len(), 3);

    for name in ["a", "b", "c", "d"] {
        poller
            .poll_jobs(&source, &scope(name), &[make_host(name)], 1)
            .await;
    }
    assert!(poller.stats().job_cache_entries <= 2);

    let request = log_request("one");
    let full_scope = ResourceScope::new("one", "full");
    let readonly_scope = ResourceScope::new("one", "readonly");
    poller
        .poll_logs(&source, &full_scope, std::slice::from_ref(&request), 1)
        .await;
    poller
        .poll_logs(&source, &readonly_scope, &[request], 1)
        .await;
    assert_eq!(source.calls(true).len(), 2);
    assert!(poller.stats().log_cache_entries <= 2);
}

#[tokio::test]
async fn a_complete_uncertain_poll_is_cached_as_data_not_a_failed_attempt() {
    let source = ScriptedSource::default();
    source.uncertain_poll.store(true, Ordering::SeqCst);
    let poller = ResourcePoller::with_limits(Duration::from_secs(30), 2);
    let hosts = vec![make_host("uncertain")];
    let selected_scope = scope("all");

    let first = poller.poll_jobs(&source, &selected_scope, &hosts, 1).await;
    let second = poller.poll_jobs(&source, &selected_scope, &hosts, 1).await;

    assert_eq!(source.calls(false), vec!["uncertain"]);
    let first = first[0].result.as_ref().expect("first uncertain report");
    let second = second[0].result.as_ref().expect("cached uncertain report");
    assert_eq!(first, second);
    assert_eq!(
        first.jobs[0].liveness_error.as_deref(),
        Some("process_group_liveness_unknown")
    );
}

#[test]
fn host_scope_normalizes_order_but_keeps_grants_separate() {
    let a = make_host("a");
    let b = make_host("b");
    let first = ResourceScope::for_hosts(&[a.clone(), b.clone()], "full");
    let second = ResourceScope::for_hosts(&[b, a], "full");
    let readonly = ResourceScope::for_hosts(&[make_host("a"), make_host("b")], "readonly");
    assert_eq!(first, second);
    assert_ne!(first, readonly);
}
