//! Cold capability probes share one in-flight operation per host configuration.

#![cfg(feature = "system")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::atomic::{AtomicUsize, Ordering};

use spacedeck_core::inventory::Host;
use spacedeck_core::jobs::{HostContext, JobClient, JobClientError};
use spacedeck_core::launch::PollScope;
use spacedeck_core::transport::{ExecOutcome, Transport, TransportError};
use tokio::sync::Notify;

#[derive(Debug)]
struct ProbeTransport {
    calls: AtomicUsize,
    started: Notify,
    release: Notify,
    block_first: bool,
    fail_first: bool,
}

impl ProbeTransport {
    fn new(block_first: bool, fail_first: bool) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            started: Notify::new(),
            release: Notify::new(),
            block_first,
            fail_first,
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl Transport for ProbeTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> spacedeck_core::transport::BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let host_name = host.name.clone();
        Box::pin(async move {
            if call == 0 {
                self.started.notify_one();
                if self.block_first {
                    self.release.notified().await;
                }
                if self.fail_first {
                    return Err(TransportError::Unreachable {
                        host: host_name,
                        message: "first probe failed".to_owned(),
                    });
                }
            }
            Ok(ExecOutcome {
                exit: Some(0),
                stdout: capability_answer(&host_name),
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

fn capability_answer(host: &str) -> String {
    capability_answer_with_boot(host, &format!("boot-{host}"))
}

fn capability_answer_with_boot(host: &str, boot_id: &str) -> String {
    format!(
        "uname=Linux x86_64\nhost={host}\nsh=yes\nsetsid=yes\nsetsid_wait=yes\n\
         base64=-d\nsha256=sha256sum\nproc=yes\nmachine_id=machine-{host}\n\
         boot_id={boot_id}\npath=/usr/bin:/bin\nhome=/home/test\n"
    )
}

fn host(name: &str) -> Host {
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

fn leaked_client(transport: &'static ProbeTransport) -> &'static JobClient<'static> {
    Box::leak(Box::new(JobClient::new(transport)))
}

async fn context(
    client: &'static JobClient<'static>,
    host: Host,
) -> Result<std::sync::Arc<HostContext>, JobClientError> {
    client.context(&host).await
}

async fn capabilities(
    client: &'static JobClient<'static>,
    host: Host,
) -> Result<std::sync::Arc<spacedeck_core::capability::Capabilities>, JobClientError> {
    client.capabilities(&host).await
}

#[tokio::test]
async fn concurrent_same_host_contexts_run_one_probe() {
    let transport: &'static ProbeTransport = Box::leak(Box::new(ProbeTransport::new(true, false)));
    let client = leaked_client(transport);
    let target = host("same");

    let first = tokio::spawn(context(client, target.clone()));
    transport.started.notified().await;
    let second = tokio::spawn(context(client, target));
    tokio::task::yield_now().await;

    assert_eq!(transport.calls(), 1);
    transport.release.notify_waiters();
    assert!(first.await.expect("first context task").is_ok());
    assert!(second.await.expect("second context task").is_ok());
    assert_eq!(transport.calls(), 1);
}

#[tokio::test]
async fn concurrent_raw_and_context_readers_run_one_probe() {
    let transport: &'static ProbeTransport = Box::leak(Box::new(ProbeTransport::new(true, false)));
    let client = leaked_client(transport);
    let target = host("mixed");

    let raw = tokio::spawn(capabilities(client, target.clone()));
    transport.started.notified().await;
    let context = tokio::spawn(context(client, target));
    tokio::task::yield_now().await;

    assert_eq!(transport.calls(), 1);
    transport.release.notify_waiters();
    assert!(raw.await.expect("raw capability task").is_ok());
    assert!(context.await.expect("context task").is_ok());
    assert_eq!(transport.calls(), 1);
}

#[tokio::test]
async fn a_blocked_first_host_does_not_block_another_host() {
    let transport: &'static ProbeTransport = Box::leak(Box::new(ProbeTransport::new(true, false)));
    let client = leaked_client(transport);

    let slow = tokio::spawn(context(client, host("slow")));
    transport.started.notified().await;
    let fast = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        context(client, host("fast")),
    )
    .await
    .expect("the first host's turnstile blocked another host")
    .expect("fast host context");
    assert_eq!(fast.capabilities.hostname, "fast");
    assert_eq!(transport.calls(), 2);

    transport.release.notify_waiters();
    assert!(slow.await.expect("slow context task").is_ok());
}

#[tokio::test]
async fn canceled_initializer_releases_its_host_turnstile() {
    let transport: &'static ProbeTransport = Box::leak(Box::new(ProbeTransport::new(true, false)));
    let client = leaked_client(transport);
    let target = host("cancel");

    let first = tokio::spawn(context(client, target.clone()));
    transport.started.notified().await;
    first.abort();
    assert!(
        first
            .await
            .expect_err("aborted initializer completed")
            .is_cancelled()
    );

    let recovered =
        tokio::time::timeout(std::time::Duration::from_secs(1), context(client, target))
            .await
            .expect("canceled initializer left the turnstile locked")
            .expect("recovery probe");
    assert_eq!(recovered.capabilities.hostname, "cancel");
    assert_eq!(transport.calls(), 2);
}

#[tokio::test]
async fn raw_capability_cache_retries_after_cancel_and_tracks_identity_changes() {
    let transport: &'static ProbeTransport = Box::leak(Box::new(ProbeTransport::new(true, false)));
    let client = leaked_client(transport);
    let mut target = host("raw-lifecycle");

    let first = tokio::spawn(capabilities(client, target.clone()));
    transport.started.notified().await;
    first.abort();
    assert!(
        first
            .await
            .expect_err("aborted raw initializer completed")
            .is_cancelled()
    );

    client
        .capabilities(&target)
        .await
        .expect("raw probe after cancellation");
    assert_eq!(transport.calls(), 2);

    target.addr = "replacement.example".to_owned();
    client
        .capabilities(&target)
        .await
        .expect("raw probe after host change");
    assert_eq!(transport.calls(), 3);

    client.forget(&target.name).await;
    client
        .capabilities(&target)
        .await
        .expect("raw probe after forget");
    assert_eq!(transport.calls(), 4);
}

#[tokio::test]
async fn failed_initializer_is_not_cached() {
    let transport = ProbeTransport::new(false, true);
    let client = JobClient::new(&transport);
    let target = host("retry");

    let first = client.context(&target).await;
    assert!(matches!(
        first,
        Err(JobClientError::Transport(
            TransportError::Unreachable { .. }
        ))
    ));
    let recovered = client.context(&target).await.expect("recovery probe");
    assert_eq!(recovered.capabilities.hostname, "retry");
    assert_eq!(transport.calls(), 2);
}

#[tokio::test]
async fn changed_host_configuration_replaces_cached_context() {
    let transport = ProbeTransport::new(false, false);
    let client = JobClient::new(&transport);
    let mut target = host("alias");

    client.context(&target).await.expect("initial probe");
    target.addr = "replacement.example".to_owned();
    client
        .context(&target)
        .await
        .expect("probe after configuration change");
    assert_eq!(transport.calls(), 2);
}

#[derive(Debug)]
struct BootChangeTransport {
    calls: AtomicUsize,
}

impl Transport for BootChangeTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> spacedeck_core::transport::BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let host_name = host.name.clone();
        Box::pin(async move {
            let stdout = match call {
                0 => capability_answer_with_boot(&host_name, "boot-old"),
                1 => "boot_id\tboot-new\npoll_complete\t0\n".to_owned(),
                _ => capability_answer_with_boot(&host_name, "boot-new"),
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

#[tokio::test]
async fn changed_boot_invalidates_raw_capability_cache() {
    let transport = BootChangeTransport {
        calls: AtomicUsize::new(0),
    };
    let client = JobClient::new(&transport);
    let target = host("boot-change");

    let initial = client.capabilities(&target).await.expect("initial probe");
    assert_eq!(initial.boot_id.as_deref(), Some("boot-old"));
    assert_eq!(transport.calls.load(Ordering::SeqCst), 1);

    let report = client
        .poll_scoped(&target, &[], PollScope::Active)
        .await
        .expect("changed boot poll");
    assert_eq!(report.boot_id, "boot-new");

    let refreshed = client
        .capabilities(&target)
        .await
        .expect("probe after changed boot");
    assert_eq!(refreshed.boot_id.as_deref(), Some("boot-new"));
    assert_eq!(transport.calls.load(Ordering::SeqCst), 3);
}

#[derive(Debug)]
struct UnknownBootTransport {
    calls: AtomicUsize,
}

impl Transport for UnknownBootTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> spacedeck_core::transport::BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let host_name = host.name.clone();
        Box::pin(async move {
            let stdout = if call == 1 {
                "boot_id\tunknown\npoll_complete\t0\n".to_owned()
            } else {
                capability_answer_with_boot(&host_name, "boot-old")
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

#[tokio::test]
async fn unknown_boot_does_not_invalidate_raw_capability_cache() {
    let transport = UnknownBootTransport {
        calls: AtomicUsize::new(0),
    };
    let client = JobClient::new(&transport);
    let target = host("unknown-boot");

    let initial = client.capabilities(&target).await.expect("initial probe");
    assert_eq!(initial.boot_id.as_deref(), Some("boot-old"));
    client
        .poll_scoped(&target, &[], PollScope::Active)
        .await
        .expect("unknown boot poll");

    let cached = client
        .capabilities(&target)
        .await
        .expect("cached capability after unknown boot");
    assert_eq!(cached.boot_id.as_deref(), Some("boot-old"));
    assert_eq!(transport.calls.load(Ordering::SeqCst), 2);
}
