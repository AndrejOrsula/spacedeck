use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use rmcp::handler::server::wrapper::Parameters;
use rmcp::{ClientHandler, ErrorData, RoleClient, RoleServer, ServerHandler};
use serde_json::Value;
use spacedeck::job::{JOB_META_V2_SCHEMA, JobId, JobMeta};
use spacedeck::manifest::ManifestKind;
use spacedeck::plan::PlanStore;
use spacedeck::run::{RunId, RunRecord};
use spacedeck::ssh::{SshConfigFile, SshTransport};
use spacedeck::sync::{SyncProfile, Transfer};
use spacedeck::token::{
    SubmissionCandidateHost, SubmissionMember, SubmissionOptions, TokenAuthority,
};
use spacedeck::transport::{BoxFuture, ExecOutcome, LocalTransport, Transport, TransportError};
use spacedeck::{Host, HostTransport, Inventory};

use super::tool_is_read_only;
use crate::answers::{self, CancelUnreachable, Gated, ResumeAnswer};
use crate::watch::WatchError;
use crate::{operations, resources, state, watch};
use rmcp::model::{
    CallToolResponse, CallToolResult, ClientCapabilities, ClientConfig, ContentBlock, ErrorCode,
    Implementation, InitializeRequestParams, ProtocolVersion, ResourceUpdatedNotificationParam,
    ServerCapabilities, ServerConfig, SubscribeRequestParams, UnsubscribeRequestParams,
};
use rmcp::service::{
    NotificationContext, QuitReason, RequestContext, RunningService, ServiceError,
};
use serde::de::DeserializeOwned;
use spacedeck::gang::{Assignment, GangPlan};
use spacedeck::inventory::LocalIdentity;
use spacedeck::jobs::{JobClient, run};
use spacedeck::manifest::Manifest;
use spacedeck::run::RunPermitState;
use spacedeck::sync::TransferOutcome;
use spacedeck::token::{
    AuthorityClaim, SubmissionAdmission, SubmissionRecord, TokenIdentity, TokenOwner,
};
use spacedeck::{capability, contract, gang, plan, token};
use std::collections::BTreeSet;
use std::fs::DirBuilder;
use std::io::ErrorKind;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{fs, io, iter, process};
use tokio::sync::Notify;
use tokio::task::{self, JoinHandle};
use tokio::{io as tokio_io, time};

#[test]
fn replay_lookup_variants_preserve_served_error_codes() {
    use spacedeck::audit::AuditLookupError;
    let cases = [
        (
            AuditLookupError::NotFound {
                id: "missing".to_owned(),
                path: "audit.jsonl".into(),
            },
            "not_found",
        ),
        (
            AuditLookupError::Ambiguous {
                id: "prefix".to_owned(),
                count: 2,
                ids: "prefix-a, prefix-b".to_owned(),
            },
            "invalid_arguments",
        ),
        (
            AuditLookupError::Read {
                path: "audit.jsonl".into(),
                source: io::Error::other("fixture read failure"),
            },
            "internal",
        ),
    ];
    for (error, code) in cases {
        let message = error.to_string();
        let mapped = rmcp::ErrorData::from(operations::replay_lookup_error(&error));
        assert_eq!(mapped.message, message);
        assert_eq!(mapped.data.as_ref().unwrap()["code"], code);
    }
}

#[test]
fn unavailable_watch_registry_keeps_the_mcp_internal_error_envelope() {
    let error = rmcp::ErrorData::from(watch::registry_error(WatchError::Unavailable));
    assert_eq!(error.data, Some(serde_json::json!({"code": "internal"})));
    assert_eq!(error.message, "watch state is unavailable");
}

#[tokio::test]
#[allow(deprecated)]
async fn legacy_subscription_operations_report_poisoned_watcher_registry() {
    for (operation, subscribe_first) in [("subscribe", false), ("unsubscribe", true)] {
        let base = scratch(&format!("legacy-{operation}-poison"));
        let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
        let (mut client, server) = legacy_session(
            &deck,
            legacy_client_info(&format!("{operation}-poison-test")),
        )
        .await;

        if subscribe_first {
            client
                .subscribe(SubscribeRequestParams::new("spacedeck://jobs"))
                .await
                .unwrap();
        }
        state::poison_legacy_watcher_registry(&deck);

        let result = if subscribe_first {
            client
                .unsubscribe(UnsubscribeRequestParams::new("spacedeck://jobs"))
                .await
        } else {
            client
                .subscribe(SubscribeRequestParams::new("spacedeck://jobs"))
                .await
        };
        let client_close = client.close().await;
        let server_close = server.await;
        let _ = fs::remove_dir_all(base);

        let error = result.expect_err(operation);
        let ServiceError::McpError(error) = error else {
            panic!("{operation} must return a JSON-RPC error, got {error}");
        };
        assert_eq!(error.code, ErrorCode::INTERNAL_ERROR);
        assert_eq!(error.message, "watch state is unavailable");
        assert_eq!(error.data, Some(serde_json::json!({"code": "internal"})));
        assert!(client_close.is_ok(), "client close: {client_close:?}");
        assert!(
            matches!(&server_close, Ok(Ok(_))),
            "server service and task join: {server_close:?}"
        );
    }
}

/// An MCP client and server joined by an in-memory pipe, as the legacy
/// subscription tests drive them.
async fn legacy_session<H: rmcp::ClientHandler>(
    deck: &super::Spacedeck,
    handler: H,
) -> (
    RunningService<rmcp::RoleClient, H>,
    JoinHandle<Result<QuitReason, task::JoinError>>,
) {
    use rmcp::ServiceExt as _;

    let server_deck = deck.clone();
    let (client_side, server_side) = tokio_io::duplex(1 << 16);
    let (server_read, server_write) = tokio_io::split(server_side);
    let server = tokio::spawn(async move {
        let running = server_deck
            .serve((server_read, server_write))
            .await
            .unwrap();
        running.waiting().await
    });
    let (client_read, client_write) = tokio_io::split(client_side);
    let client = handler.serve((client_read, client_write)).await.unwrap();
    (client, server)
}

#[allow(deprecated)]
fn legacy_client_info(name: &str) -> ClientConfig {
    let mut info = ClientConfig::new(
        ClientCapabilities::default(),
        Implementation::new(name, "0.0.1"),
    );
    info.protocol_version = ProtocolVersion::V_2025_11_25;
    info
}

#[test]
fn refused_legacy_watcher_registrations_say_why() {
    let full = super::legacy_watcher_error(state::LegacyWatcherError::Capacity);
    assert_eq!(full.code, ErrorCode::INTERNAL_ERROR);
    assert_eq!(
        full.message,
        format!(
            "resource subscription limit reached ({})",
            state::MAX_LEGACY_WATCHERS
        )
    );
    assert_eq!(full.data, None);
    let exhausted = super::legacy_watcher_error(state::LegacyWatcherError::GenerationExhausted);
    assert_eq!(exhausted.code, ErrorCode::INTERNAL_ERROR);
    assert_eq!(
        exhausted.message,
        "resource subscription generation exhausted"
    );
    assert_eq!(
        exhausted.data,
        Some(serde_json::json!({"code": "internal"}))
    );
}

struct NotificationProbeClient {
    received: Arc<Notify>,
    updates: Arc<AtomicUsize>,
}

impl ClientHandler for NotificationProbeClient {
    async fn on_resource_updated(
        &self,
        _params: ResourceUpdatedNotificationParam,
        _context: NotificationContext<RoleClient>,
    ) {
        self.updates.fetch_add(1, Ordering::SeqCst);
        self.received.notify_one();
    }
}

struct ReachabilityTransport {
    reachable: Arc<AtomicBool>,
}

impl Transport for ReachabilityTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let reachable = self.reachable.load(Ordering::SeqCst);
        Box::pin(async move {
            if reachable {
                Ok(ExecOutcome {
                    exit: Some(0),
                    stdout: "uptime=1\nmem_total=2\n".to_owned(),
                    stderr: String::new(),
                    truncated: false,
                })
            } else {
                Err(TransportError::Unreachable {
                    host: host.name.clone(),
                    message: "fixture offline".to_owned(),
                })
            }
        })
    }
}

struct NotificationProbeServer {
    delivered: Arc<AtomicBool>,
    completed: Arc<Notify>,
    delay: Duration,
}

impl ServerHandler for NotificationProbeServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_resources()
                .enable_resources_subscribe()
                .build(),
        )
    }

    async fn subscribe(
        &self,
        request: SubscribeRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<(), ErrorData> {
        let peer = context.peer;
        let delivered = Arc::clone(&self.delivered);
        let completed = Arc::clone(&self.completed);
        let delay = self.delay;
        tokio::spawn(async move {
            time::sleep(delay).await;
            let sent = super::legacy_update_delivered(&peer, request.uri).await;
            delivered.store(sent, Ordering::SeqCst);
            completed.notify_one();
        });
        Ok(())
    }
}

async fn notification_probe_session(
    delay: Duration,
) -> (
    RunningService<RoleClient, NotificationProbeClient>,
    Arc<AtomicBool>,
    Arc<Notify>,
    Arc<AtomicUsize>,
    Arc<Notify>,
    JoinHandle<()>,
) {
    use rmcp::ServiceExt as _;

    let delivered = Arc::new(AtomicBool::new(false));
    let received = Arc::new(Notify::new());
    let updates = Arc::new(AtomicUsize::new(0));
    let completed = Arc::new(Notify::new());
    let (client_side, server_side) = tokio_io::duplex(1 << 16);
    let (server_read, server_write) = tokio_io::split(server_side);
    let server_delivered = Arc::clone(&delivered);
    let server_completed = Arc::clone(&completed);
    let server = tokio::spawn(async move {
        NotificationProbeServer {
            delivered: server_delivered,
            completed: server_completed,
            delay,
        }
        .serve((server_read, server_write))
        .await
        .unwrap()
        .waiting()
        .await
        .unwrap();
    });
    let (client_read, client_write) = tokio_io::split(client_side);
    let client = NotificationProbeClient {
        received: Arc::clone(&received),
        updates: Arc::clone(&updates),
    }
    .serve((client_read, client_write))
    .await
    .unwrap();
    (client, delivered, received, updates, completed, server)
}

#[tokio::test]
#[allow(deprecated)]
async fn legacy_update_delivery_reports_a_notification_the_client_received() {
    let (mut client, delivered, received, updates, completed, server) =
        notification_probe_session(Duration::ZERO).await;
    client
        .subscribe(SubscribeRequestParams::new("spacedeck://jobs"))
        .await
        .unwrap();

    time::timeout(Duration::from_secs(1), received.notified())
        .await
        .expect("client received resource update");
    time::timeout(Duration::from_secs(1), completed.notified())
        .await
        .expect("server completed notification send");
    assert!(delivered.load(Ordering::SeqCst));
    assert_eq!(updates.load(Ordering::SeqCst), 1);

    client.close().await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
#[allow(deprecated)]
async fn legacy_update_delivery_reports_a_closed_client_as_not_delivered() {
    let (mut client, delivered, _received, _updates, completed, server) =
        notification_probe_session(Duration::from_millis(50)).await;
    client
        .subscribe(SubscribeRequestParams::new("spacedeck://jobs"))
        .await
        .unwrap();
    client.close().await.unwrap();

    time::timeout(Duration::from_secs(1), completed.notified())
        .await
        .expect("server completed attempted notification");
    server.await.unwrap();
    assert!(!delivered.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
#[allow(deprecated)]
async fn legacy_subscriber_continues_after_a_resource_update_is_delivered() {
    let base = scratch("legacy-subscribe-continues");
    let (mut config, inventory) = Inventory::from_toml(&format!(
        "[hosts.h1]\naddr = \"h1\"\n[defaults]\nstate_root = {base:?}\n"
    ))
    .expect("one-host inventory");
    config.defaults.sampler_ttl = Duration::ZERO;
    let reachable = Arc::new(AtomicBool::new(true));
    let deck = super::Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(ReachabilityTransport {
            reachable: Arc::clone(&reachable),
        }),
        PlanStore::at(base.join("plans")),
        None,
        None,
        None,
    );
    let received = Arc::new(Notify::new());
    let updates = Arc::new(AtomicUsize::new(0));
    let (mut client, server) = legacy_session(
        &deck,
        NotificationProbeClient {
            received: Arc::clone(&received),
            updates: Arc::clone(&updates),
        },
    )
    .await;
    client
        .subscribe(SubscribeRequestParams::new("spacedeck://fleet/status"))
        .await
        .unwrap();
    for _ in 0..10 {
        task::yield_now().await;
    }
    time::advance(resources::WATCH_INTERVAL).await;
    for _ in 0..10 {
        task::yield_now().await;
    }
    assert_eq!(updates.load(Ordering::SeqCst), 0, "baseline is silent");
    reachable.store(false, Ordering::SeqCst);
    time::advance(resources::WATCH_INTERVAL).await;
    for _ in 0..10 {
        task::yield_now().await;
    }
    assert_eq!(updates.load(Ordering::SeqCst), 1, "first change notified");
    reachable.store(true, Ordering::SeqCst);
    time::advance(resources::WATCH_INTERVAL).await;
    for _ in 0..10 {
        task::yield_now().await;
    }
    assert_eq!(updates.load(Ordering::SeqCst), 2, "watcher stayed alive");
    drop(received);
    client.close().await.unwrap();
    server.await.unwrap().unwrap();
    let _ = fs::remove_dir_all(base);
}

/// Answers every command at once and counts them, so a watcher's polling is
/// visible without a target.
pub(crate) struct CountingTransport {
    pub(crate) calls: Arc<AtomicUsize>,
}

impl Transport for CountingTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        _command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            Err(TransportError::Unreachable {
                host: host.name.clone(),
                message: "fixture offline".to_owned(),
            })
        })
    }
}

/// A legacy subscription looks at its resource once per watch interval, and
/// not before: the first look is what later changes are measured against.
#[tokio::test(start_paused = true)]
#[allow(deprecated)]
async fn a_legacy_subscription_polls_its_resource_after_each_watch_interval() {
    let base = scratch("legacy-subscribe-cadence");
    let (config, inventory) = Inventory::from_toml(&format!(
        "[defaults]\nstate_root = {:?}\n\n[hosts.h1]\naddr = \"h1\"\n",
        base.to_string_lossy()
    ))
    .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let deck = super::Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(CountingTransport {
            calls: Arc::clone(&calls),
        }),
        PlanStore::at(base.join("plans")),
        None,
        None,
        None,
    );
    let (mut client, server) = legacy_session(&deck, legacy_client_info("cadence-test")).await;
    client
        .subscribe(SubscribeRequestParams::new("spacedeck://fleet/status"))
        .await
        .unwrap();
    assert_eq!(deck.watcher_count(), 1);

    time::sleep(resources::WATCH_INTERVAL.saturating_sub(Duration::from_millis(1))).await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "the watcher looked before its interval"
    );
    time::sleep(Duration::from_secs(1)).await;
    let first_look = calls.load(Ordering::SeqCst);
    assert!(first_look > 0, "the watcher never looked at the fleet");

    let client_close = client.close().await;
    let server_close = server.await;
    let _ = fs::remove_dir_all(base);
    assert!(client_close.is_ok(), "client close: {client_close:?}");
    assert!(
        matches!(&server_close, Ok(Ok(_))),
        "server service and task join: {server_close:?}"
    );
}

/// `sync_plan` is a real `rsync --dry-run`: it reports what would move and
/// where, moves nothing, and keeps the profile's own rsync arguments out of
/// the public argv.
#[tokio::test]
async fn sync_plan_dry_runs_a_local_push_and_redacts_profile_rsync_arguments() {
    let base = ScratchRoot::new("sync-plan-local");
    let source = base.join("source");
    fs::create_dir_all(&source).unwrap();
    fs::write(source.join("payload.txt"), "payload\n").unwrap();
    let destination = base.join("destination");
    let (config, inventory) = Inventory::from_toml(&format!(
        "[hosts.local]\nlocal = true\n\n[sync.push]\ndirection = \"push\"\nsources = [{:?}]\n\
         to = \"@all:{}\"\nrsync_args = [\"--bwlimit=4321\"]\n",
        format!("{}/", source.display()),
        destination.display()
    ))
    .unwrap();
    let deck = super::Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(ResumeTransport::new(&[])),
        PlanStore::at(base.join("plans")),
        None,
        None,
        None,
    );

    let plan = deck
        .sync_plan(Parameters(super::SyncPlanArgs {
            profile: "push".to_owned(),
            hosts: None,
        }))
        .await
        .unwrap()
        .0;

    assert_eq!(plan.profile, "push");
    assert_eq!(plan.direction, "push");
    assert_eq!(plan.hosts, ["local"]);
    assert_eq!(plan.transfers.len(), 1);
    let transfer = &plan.transfers[0];
    assert_eq!(transfer.host, "local");
    assert_eq!(transfer.destination, destination.display().to_string());
    assert_eq!(transfer.would_transfer, Some(1), "{transfer:?}");
    assert_eq!(
        transfer
            .argv
            .iter()
            .filter(|argument| *argument == "<redacted-rsync-arg>")
            .count(),
        1,
        "{:?}",
        transfer.argv
    );
    assert!(
        !transfer
            .argv
            .iter()
            .any(|argument| argument.contains("4321")),
        "{:?}",
        transfer.argv
    );
    assert_eq!(
        transfer.argv.last().map(String::as_str),
        Some(destination.to_string_lossy().as_ref()),
        "{:?}",
        transfer.argv
    );
    assert!(!destination.exists(), "a plan moved files");

    let Err(error) = deck
        .sync_plan(Parameters(super::SyncPlanArgs {
            profile: "absent".to_owned(),
            hosts: None,
        }))
        .await
    else {
        panic!("a plan for an unknown profile was answered");
    };
    assert!(error.message.contains("absent"), "{error:?}");
}

/// A pull has two paths after the separator whatever its sources, and its
/// profile's rsync arguments are kept out of the public argv all the same.
#[tokio::test]
async fn sync_plan_redacts_profile_rsync_arguments_of_a_local_pull() {
    let base = ScratchRoot::new("sync-plan-local-pull");
    let source = base.join("source");
    fs::create_dir_all(&source).unwrap();
    fs::write(source.join("payload.txt"), "payload\n").unwrap();
    let into = base.join("pulled");
    let (config, inventory) = Inventory::from_toml(&format!(
        "[hosts.local]\nlocal = true\n\n[sync.pull]\ndirection = \"pull\"\nfrom = \"@all:{}/\"\n\
         into = {:?}\nrsync_args = [\"--bwlimit=4321\", \"--timeout=77\"]\n",
        source.display(),
        into.display().to_string()
    ))
    .unwrap();
    let deck = super::Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(ResumeTransport::new(&[])),
        PlanStore::at(base.join("plans")),
        None,
        None,
        None,
    );

    let plan = deck
        .sync_plan(Parameters(super::SyncPlanArgs {
            profile: "pull".to_owned(),
            hosts: None,
        }))
        .await
        .unwrap()
        .0;

    assert_eq!(plan.direction, "pull");
    assert_eq!(plan.transfers.len(), 1);
    let argv = &plan.transfers[0].argv;
    assert_eq!(
        argv.iter()
            .filter(|argument| *argument == "<redacted-rsync-arg>")
            .count(),
        2,
        "{argv:?}"
    );
    assert!(
        !argv
            .iter()
            .any(|argument| argument.contains("4321") || argument.contains("timeout=77")),
        "{argv:?}"
    );
    assert!(!into.join("payload.txt").exists(), "a plan moved files");
}

#[test]
fn public_sync_argv_redacts_private_flags_and_rejects_mismatched_shapes() {
    let mut profile = SyncProfile::copy("h1", vec!["/source".to_owned()], "/destination");
    profile.rsync_args = vec!["--bwlimit=4321".to_owned()];
    let transfer = Transfer {
        host: "h1".to_owned(),
        argv: vec![
            "rsync".to_owned(),
            "-a".to_owned(),
            "--bwlimit=4321".to_owned(),
            "--".to_owned(),
            "/source".to_owned(),
            "h1:/destination".to_owned(),
        ],
        destination: "/destination".to_owned(),
        destination_is_remote: true,
        mkpath: false,
        local: None,
    };

    assert_eq!(
        super::public_transfer_argv(&profile, &transfer, true),
        [
            "rsync",
            "-a",
            "<redacted-rsync-arg>",
            "--",
            "/source",
            "h1:/destination"
        ]
    );

    profile.rsync_args = vec!["--secret=not-the-argv-value".to_owned()];
    assert_eq!(
        super::public_transfer_argv(&profile, &transfer, true),
        ["<redacted-transfer-argv>"]
    );

    profile.rsync_args = vec!["--first".to_owned(), "--second".to_owned()];
    let oversized_private_span = Transfer {
        argv: vec![
            "rsync".to_owned(),
            "--".to_owned(),
            "/source".to_owned(),
            "h1:/destination".to_owned(),
        ],
        ..transfer.clone()
    };
    assert!(
        super::private_rsync_span(&profile, &oversized_private_span).is_none(),
        "private args cannot extend before argv"
    );

    profile.rsync_args = vec!["rsync".to_owned(), "--private".to_owned()];
    let boundary_private_span = Transfer {
        argv: vec![
            "rsync".to_owned(),
            "--private".to_owned(),
            "--".to_owned(),
            "/source".to_owned(),
            "h1:/destination".to_owned(),
        ],
        ..transfer
    };
    assert_eq!(
        super::private_rsync_span(&profile, &boundary_private_span),
        Some((2, 2)),
        "an exact prefix-sized private span is valid"
    );
}

#[test]
fn dry_run_transfers_preserves_the_typed_closed_host_refusal() {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_secs();
    let edge = |hours: u64| {
        let minute = ((now / 60) + hours * 60) % (24 * 60);
        format!("{:02}:{:02}", minute / 60, minute % 60)
    };
    let (_, inventory) = Inventory::from_toml(&format!(
        "[hosts.h1]\naddr = \"h1.example\"\nwindow = {{ tz = \"UTC\", open = {:?}, close = {:?} }}\n",
        edge(2),
        edge(3)
    ))
    .expect("one-host inventory with a future opening");
    let profile = SyncProfile::copy("h1", vec!["/source".to_owned()], "/destination");

    let error = super::dry_run_transfers(&profile, "push", inventory.hosts())
        .expect_err("a plan outside the host window is refused");

    assert_eq!(error.code, ErrorCode::INVALID_PARAMS);
    assert_eq!(
        error.data.as_ref().unwrap()["code"],
        "no_eligible_host",
        "{error:?}"
    );
    assert!(
        error.message.contains("outside its host window"),
        "{error:?}"
    );
}

const GANG_MANIFEST: &str = r#"
[manifest]
name = "resume-gang"
kind = "gang"
on = "@all"
workers = 2
min_workers = 2

[job]
command = ["true"]
slots_per_job = 1
"#;

const ELASTIC_GANG_MANIFEST: &str = r#"
[manifest]
name = "resume-elastic"
kind = "gang"
on = "h1"
workers = 4
min_workers = 2

[job]
command = ["true"]
slots_per_job = 1
"#;

const HISTORICAL_RANK_ON_MANIFEST: &str = r#"
[manifest]
name = "resume-historical"
kind = "gang"
on = "h1"
workers = 2
min_workers = 2

[job]
command = ["true"]
slots_per_job = 1

[rank."1"]
on = "gone"
"#;

/// A local transport with deterministic capability answers and a call log.
///
/// `LocalTransport` is still used for the operation itself, so these tests
/// exercise the same rendered scripts as a target. Capability probes use
/// one stable synthetic identity on every fresh probe, while operation
/// results still come from the target transport.
#[derive(Clone)]
struct ResumeTransport {
    local: LocalTransport,
    local_host: Arc<HostTransport>,
    calls: Arc<Mutex<Vec<String>>>,
    uncertain_poll: Arc<AtomicBool>,
    synthetic_poll: Arc<AtomicBool>,
    synthetic_job_id: Arc<Mutex<String>>,
}

impl ResumeTransport {
    fn new(unreachable: &[&str]) -> Self {
        Self {
            local: unreachable
                .iter()
                .fold(LocalTransport::new(), |transport, host| {
                    transport.with_unreachable(*host)
                }),
            local_host: Arc::new(HostTransport::from_ssh(SshTransport::new(
                SshConfigFile::default(),
                "spacedeck-fixture".to_owned(),
            ))),
            calls: Arc::new(Mutex::new(Vec::new())),
            uncertain_poll: Arc::new(AtomicBool::new(false)),
            synthetic_poll: Arc::new(AtomicBool::new(false)),
            synthetic_job_id: Arc::new(Mutex::new("sd-01JTESTTESTTESTTESTTESTTAB".to_owned())),
        }
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    fn clear_calls(&self) {
        self.calls.lock().unwrap().clear();
    }

    fn set_uncertain_poll(&self, uncertain: bool) {
        self.uncertain_poll.store(uncertain, Ordering::Release);
    }

    fn set_synthetic_poll(&self, synthetic: bool) {
        self.synthetic_poll.store(synthetic, Ordering::Release);
    }

    fn set_synthetic_job_id(&self, job_id: &JobId) {
        *self.synthetic_job_id.lock().unwrap() = job_id.as_str().to_owned();
    }
}

impl Transport for ResumeTransport {
    fn exec<'a>(
        &'a self,
        host: &'a Host,
        command: &'a str,
        stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let host = host.clone();
        let command = command.to_owned();
        let stdin = stdin.map(<[u8]>::to_vec);
        let local = self.local.clone();
        let local_host = Arc::clone(&self.local_host);
        let calls = Arc::clone(&self.calls);
        let uncertain_poll = Arc::clone(&self.uncertain_poll);
        let synthetic_poll = Arc::clone(&self.synthetic_poll);
        let synthetic_job_id = Arc::clone(&self.synthetic_job_id);
        Box::pin(async move {
            calls.lock().unwrap().push(host.name.clone());
            if local.unreachable.iter().any(|name| name == &host.name) {
                return Err(TransportError::Unreachable {
                    host: host.name,
                    message: "synthetic unreachable host".to_owned(),
                });
            }
            let is_capability_probe =
                command == capability::bootstrap_wire_command(capability::PROBE_SCRIPT);
            if !host.local && is_capability_probe {
                return Ok(ExecOutcome {
                        exit: Some(0),
                        stdout: "uname=Linux x86_64\nhost=resume-test\nsh=yes\nsetsid=yes\n\
                                  setsid_wait=yes\nbase64=-d\nsha256=sha256sum\nproc=yes\nhas_python3=yes\n\
                                  machine_id=resume-test-machine\nboot_id=\nhome=/tmp\n"
                            .to_owned(),
                        stderr: String::new(),
                        truncated: false,
                    });
            }
            let mut outcome = if host.local {
                local_host.exec(&host, &command, stdin.as_deref()).await?
            } else {
                local.exec(&host, &command, stdin.as_deref()).await?
            };
            if synthetic_poll.load(Ordering::Acquire)
                && (outcome.stdout.contains("poll_complete") || outcome.exit == Some(2))
            {
                let liveness = if uncertain_poll.load(Ordering::Acquire) {
                    "liveness=unknown:process_group_liveness_unknown"
                } else {
                    "liveness=ok"
                };
                let job_id = synthetic_job_id.lock().unwrap().clone();
                let boot_id = outcome
                    .stdout
                    .lines()
                    .find_map(|line| line.strip_prefix("boot_id\t"))
                    .unwrap_or("resume-test-machine");
                outcome.stdout = format!(
                    "boot_id\t{boot_id}\njob\t{job_id}\trunning\t\tyes,yes\t\tresume-matrix\t\tno\t\t{liveness}\tv2:{RESUME_RUN_ID}\npoll_complete\t1\n"
                );
                outcome.stderr.clear();
                outcome.exit = Some(if uncertain_poll.load(Ordering::Acquire) {
                    75
                } else {
                    0
                });
            }
            if uncertain_poll.load(Ordering::Acquire) && outcome.stdout.contains("poll_complete") {
                outcome.stdout = outcome.stdout.replace(
                    "liveness=ok",
                    "liveness=unknown:process_group_liveness_unknown",
                );
                outcome.exit = Some(75);
            }
            Ok(outcome)
        })
    }

    fn approval_identity(&self, host: &Host) -> Result<serde_json::Value, TransportError> {
        if host.local {
            self.local_host.approval_identity(host)
        } else {
            self.local.approval_identity(host)
        }
    }
}

fn resume_deck(base: &Path, transport: ResumeTransport, hosts: &[&str]) -> super::Spacedeck {
    let mut text = format!("[defaults]\nstate_root = {:?}\n\n", base.to_string_lossy());
    for host in hosts {
        write!(
            text,
            "[hosts.{host}]\naddr = \"{host}\"\nstate_root = {:?}\nslots = 2\n\n",
            base.join(host).to_string_lossy()
        )
        .unwrap();
    }
    let (config, inventory) = Inventory::from_toml(&text).unwrap();
    super::Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(transport),
        PlanStore::at(base.join("plans")),
        None,
        None,
        None,
    )
}

fn coordinated_resume_deck(
    base: &Path,
    transport: ResumeTransport,
    hosts: &[&str],
) -> super::Spacedeck {
    assert!(base.is_absolute(), "fixture state root must be absolute");
    create_private_test_dir(base);
    let authority_root = base.join("h1");
    create_private_test_dir(&authority_root);
    create_private_test_dir(&authority_root.join(local_machine_id()));
    let mut text = format!("[defaults]\nstate_root = {:?}\n\n", base.to_string_lossy());
    for host in hosts {
        if *host == "h1" {
            write!(
                    text,
                    "[hosts.h1]\nlocal = true\npeer_addr = \"127.0.0.1\"\nstate_root = {:?}\nslots = 2\n\n",
                    authority_root.to_string_lossy()
                )
                .unwrap();
        } else {
            write!(
                    text,
                    "[hosts.{host}]\naddr = \"{host}\"\npeer_addr = \"192.0.2.{}\"\nstate_root = {:?}\nslots = 2\n\n",
                    hosts.iter().position(|candidate| *candidate == *host).unwrap() + 1,
                    base.join(host).to_string_lossy()
                )
                .unwrap();
        }
    }
    let (mut config, inventory) = Inventory::from_toml(&text).unwrap();
    config.token_authority =
        Some(TokenAuthority::try_new("h1", local_machine_id(), "mcp-resume-tests").unwrap());
    super::Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(transport),
        PlanStore::at(base.join("plans")),
        None,
        None,
        None,
    )
}

const RESUME_RUN_ID: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

async fn resume_candidate_identities(
    client: &JobClient<'_>,
    inventory: &[Host],
) -> Vec<SubmissionCandidateHost> {
    let mut candidates = Vec::with_capacity(inventory.len());
    for host in inventory {
        let (machine_id, state_root) = match client.context(host).await {
            Ok(context) => (
                context
                    .capabilities
                    .machine_id
                    .as_deref()
                    .unwrap_or("resume-test-machine")
                    .to_owned(),
                context.state_root.path().to_owned(),
            ),
            Err(_) => (
                "resume-test-machine".to_owned(),
                host.state_root
                    .as_deref()
                    .unwrap_or("/tmp/spacedeck-mcp-resume")
                    .to_owned()
                    + "/resume-test-machine",
            ),
        };
        let candidate = SubmissionCandidateHost::try_new(
            host.name.clone(),
            host.addr.clone(),
            machine_id,
            state_root,
        )
        .unwrap();
        let candidate = if host.local {
            let approval = client.transport().approval_identity(host).unwrap();
            assert_eq!(approval["backend"], "local");
            let uid = u32::try_from(approval["uid"].as_u64().unwrap()).unwrap();
            let hostname = approval["hostname"].as_str().unwrap().to_owned();
            candidate
                .with_local_identity(LocalIdentity { uid, hostname })
                .unwrap()
        } else {
            candidate
        };
        candidates.push(candidate);
    }
    candidates
}

async fn register_resume_run(
    deck: &super::Spacedeck,
    manifest_id: &str,
    kind: ManifestKind,
    snapshot: &str,
    members: Vec<SubmissionMember>,
    submitted: &[(&str, &str)],
) -> RunRecord {
    let authority = TokenAuthority::try_new("h1", local_machine_id(), "mcp-resume-tests").unwrap();
    let client = deck.job_client();
    let inventory = deck.inventory().hosts().to_vec();
    let pin = client
        .measure_run_authority_pin(Some(&authority), &inventory)
        .await
        .unwrap();
    let candidates = resume_candidate_identities(&client, &inventory).await;
    let (run_id, fingerprint, submission_identity, created_at_ms) =
        claim_resume_run_identity(&client, &authority, &inventory).await;
    let (run_members, admitted_members) = resume_run_members(kind, snapshot, members, submitted);
    let mut record = RunRecord::try_new(
        run_id.clone(),
        manifest_id,
        kind,
        fingerprint,
        created_at_ms,
        SubmissionOptions {
            allow_degraded: false,
            drain_to_completion: true,
            max_parallel: run_members.len().max(1),
            max_tenants: None,
            retention_days: 7,
            log_cap_bytes: 1024,
            env_passthrough: Vec::new(),
        },
        run::run_snapshot_digest(snapshot.as_bytes()),
        pin,
        candidates,
        run_members,
        Some(submission_identity),
    )
    .unwrap();
    client
        .create_run_with_authority(Some(&authority), &inventory, &record, snapshot.as_bytes())
        .await
        .unwrap();
    register_resume_run_permits(
        &client,
        &authority,
        &inventory,
        &mut record,
        &admitted_members,
        submitted,
    )
    .await;
    register_resume_submission_progress(
        &client,
        &authority,
        &inventory,
        &record,
        snapshot,
        &admitted_members,
    )
    .await;
    record
}

async fn claim_resume_run_identity(
    client: &JobClient<'_>,
    authority: &TokenAuthority,
    inventory: &[Host],
) -> (RunId, String, TokenIdentity, u64) {
    let run_id = RunId::parse(RESUME_RUN_ID).unwrap();
    let fingerprint = "b".repeat(64);
    let raw_token = format!("spacedeck-internal-run-{}", run_id.as_str());
    let identity = authority.token(&raw_token).unwrap();
    let owner = match client
        .claim_token_with_authority(
            authority,
            inventory,
            &raw_token,
            run_id.as_str(),
            &fingerprint,
        )
        .await
        .unwrap()
    {
        AuthorityClaim::Won(owner) => owner,
        claim => panic!("fresh isolated fixture must win its token claim: {claim:?}"),
    };
    let created_at_ms = owner
        .created_at_ms
        .expect("a new authority claim carries its creation timestamp");
    (run_id, fingerprint, identity, created_at_ms)
}

fn resume_run_members(
    kind: ManifestKind,
    snapshot: &str,
    members: Vec<SubmissionMember>,
    submitted: &[(&str, &str)],
) -> (Vec<SubmissionMember>, Vec<SubmissionMember>) {
    match kind {
        ManifestKind::Matrix => {
            let immutable = members
                .iter()
                .map(|member| SubmissionMember::new(member.id.clone(), member.ordinal))
                .collect();
            let admitted = submitted
                .iter()
                .map(|(member_id, host)| {
                    let mut member = members
                        .iter()
                        .find(|member| member.id == *member_id)
                        .expect("submitted matrix member is in the immutable plan")
                        .clone();
                    member.host = Some((*host).to_owned());
                    member
                })
                .collect();
            (immutable, admitted)
        }
        ManifestKind::Gang => {
            let manifest = Manifest::from_toml(snapshot).unwrap();
            let plan = GangPlan::from_manifest(&manifest).unwrap();
            let immutable = plan
                .ranks
                .iter()
                .map(|rank| SubmissionMember::new(format!("gang-rank:{}", rank.rank), rank.rank))
                .collect();
            (immutable, members)
        }
    }
}

async fn register_resume_run_permits(
    client: &JobClient<'_>,
    authority: &TokenAuthority,
    inventory: &[Host],
    record: &mut RunRecord,
    admitted_members: &[SubmissionMember],
    submitted: &[(&str, &str)],
) {
    for member in admitted_members {
        let host = member
            .host
            .as_deref()
            .expect("admitted fixture member has a host");
        let job_id = token::stable_job_id(record.run_id.as_str(), &member.id, record.created_at_ms);
        let expected = record.clone();
        let mut reserved = expected.clone();
        reserved
            .reserve_member(
                &member.id,
                job_id.as_str(),
                host,
                record.options.max_parallel,
            )
            .unwrap();
        persist_resume_run_transition(client, authority, inventory, &expected, &reserved).await;
        *record = reserved;
        if submitted
            .iter()
            .any(|(id, submitted_host)| *id == member.id && *submitted_host == host)
        {
            let expected = record.clone();
            let mut next = expected.clone();
            next.mark_submitted(&member.id, job_id.as_str()).unwrap();
            persist_resume_run_transition(client, authority, inventory, &expected, &next).await;
            *record = next;
        }
    }
}

async fn persist_resume_run_transition(
    client: &JobClient<'_>,
    authority: &TokenAuthority,
    inventory: &[Host],
    expected: &RunRecord,
    next: &RunRecord,
) {
    client
        .compare_exchange_run_with_authority(
            Some(authority),
            inventory,
            &expected.manifest_id,
            &expected.run_id,
            expected,
            next,
        )
        .await
        .unwrap();
}

async fn register_resume_submission_progress(
    client: &JobClient<'_>,
    authority: &TokenAuthority,
    inventory: &[Host],
    run: &RunRecord,
    snapshot: &str,
    admitted_members: &[SubmissionMember],
) {
    let identity = run.token_identity.as_ref().unwrap();
    let owner = TokenOwner::try_new_at(
        run.run_id.as_str(),
        Some(&run.fingerprint),
        Some(run.created_at_ms),
    )
    .unwrap();
    let candidate_hosts: Vec<_> = run
        .candidates
        .iter()
        .map(|candidate| candidate.name.clone())
        .collect();
    let mut progress = SubmissionRecord::try_new_with_candidates_and_identities(
        run.run_id.as_str(),
        run.manifest_id.clone(),
        run.kind,
        run.fingerprint.clone(),
        run.created_at_ms,
        run.options.clone(),
        candidate_hosts.clone(),
        run.candidates.clone(),
        run.members.clone(),
    )
    .unwrap();
    progress.mark_hook_running().unwrap();
    progress.mark_hook_completed().unwrap();
    match run.kind {
        ManifestKind::Matrix => {
            for permit in &run.permits {
                progress
                    .mark_member_admitted(&permit.member_id, &permit.host, &candidate_hosts)
                    .unwrap();
                if permit.state == RunPermitState::Submitted {
                    progress.mark_member_launched(&permit.member_id).unwrap();
                }
            }
        }
        ManifestKind::Gang => {
            let admission = resume_gang_submission_admission(snapshot, admitted_members, inventory);
            progress.mark_launch_ready(admission).unwrap();
            for permit in &run.permits {
                if permit.state == RunPermitState::Submitted {
                    progress.mark_member_launched(&permit.member_id).unwrap();
                }
            }
        }
    }
    client
        .store_submission_record_with_identity(authority, inventory, identity, &owner, &progress)
        .await
        .unwrap();
}

fn matrix_members(hosts: &[Option<&str>]) -> Vec<SubmissionMember> {
    hosts
        .iter()
        .enumerate()
        .map(|(ordinal, host)| SubmissionMember {
            id: format!("matrix:{ordinal}"),
            ordinal: u32::try_from(ordinal).unwrap(),
            host: host.map(str::to_owned),
            local_rank: 0,
            slots: 1,
        })
        .collect()
}

fn local_machine_id() -> String {
    for path in ["/etc/machine-id", "/var/lib/dbus/machine-id"] {
        if let Ok(value) = fs::read_to_string(path) {
            let value = value.trim();
            if !value.is_empty() {
                return value.to_owned();
            }
        }
    }
    HostTransport::from_ssh(SshTransport::new(
        SshConfigFile::default(),
        "spacedeck-fixture".to_owned(),
    ))
    .local_identity()
    .expect("local target identity")
    .hostname
}

fn create_private_test_dir(path: &Path) {
    let mut builder = DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        builder.mode(0o700);
    }
    builder.create(path).unwrap_or_else(|error| {
        panic!(
            "exclusively create private fixture directory {}: {error}",
            path.display()
        )
    });
}

fn resume_root(base: &Path, host: &str) -> PathBuf {
    let local_root = base.join(host).join(local_machine_id());
    if host == "h1" && local_root.is_dir() {
        local_root
    } else {
        base.join(host).join("resume-test-machine")
    }
}

fn resume_gang_submission_admission(
    snapshot: &str,
    members: &[SubmissionMember],
    inventory: &[Host],
) -> SubmissionAdmission {
    let manifest = Manifest::from_toml(snapshot).unwrap();
    let plan = GangPlan::from_manifest(&manifest).unwrap();
    let mut assignments: Vec<_> = members
        .iter()
        .map(|member| {
            let host = member.host.clone().unwrap();
            Assignment {
                rank: member.ordinal,
                host,
                local_rank: member.local_rank,
                slots: member.slots,
            }
        })
        .collect();
    assignments.sort_by_key(|assignment| assignment.rank);
    let addresses: BTreeMap<_, _> = assignments
        .iter()
        .map(|assignment| {
            let host = inventory
                .iter()
                .find(|host| host.name == assignment.host)
                .expect("admitted member host is in fixture inventory");
            (
                assignment.rank,
                gang::peer_address(host).expect("fixture peer address"),
            )
        })
        .collect();
    let coord_addr = addresses[&0].clone();
    let peers: Vec<_> = assignments
        .iter()
        .map(|assignment| format!("{}:{}", addresses[&assignment.rank], plan.coord_port))
        .collect();
    let mut material = format!(
        "{}\0{}\0{}\0",
        assignments.len(),
        coord_addr,
        plan.coord_port
    );
    for assignment in &assignments {
        let _ = write!(
            material,
            "{}\0{}\0{}\0{}\0",
            assignment.rank, assignment.host, assignment.local_rank, assignment.slots
        );
    }
    for peer in &peers {
        material.push_str(peer);
        material.push('\0');
    }
    let fingerprint = token::fingerprint(material.as_bytes());
    let hosts = assignments
        .iter()
        .map(|assignment| assignment.host.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let token_members = assignments
        .iter()
        .map(|assignment| {
            SubmissionMember::on_host(
                format!("gang-rank:{}", assignment.rank),
                assignment.rank,
                assignment.host.clone(),
            )
            .with_admission_facts(assignment.local_rank, assignment.slots)
        })
        .collect();
    let mut admission = SubmissionAdmission::try_new(hosts, token_members, fingerprint).unwrap();
    admission.world_size = u32::try_from(assignments.len()).unwrap();
    admission.coord_addr = coord_addr;
    admission.coord_port = plan.coord_port;
    admission.peers = peers;
    admission
}

fn write_manifest(base: &Path, host: &str) {
    let path = resume_root(base, host).join("manifests/resume-gang/manifest.toml");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, GANG_MANIFEST).unwrap();
}

#[derive(Clone, Copy)]
struct CoordinatedRankFixture<'a> {
    rank: u32,
    host: &'a str,
    manifest_id: &'a str,
    gang_id: &'a str,
    world_size: u32,
}

fn write_coordinated_rank_for(
    base: &Path,
    state_host: &str,
    fixture: CoordinatedRankFixture<'_>,
    run: &RunRecord,
) -> JobId {
    let CoordinatedRankFixture {
        rank,
        host,
        manifest_id,
        gang_id,
        world_size,
    } = fixture;
    let member_id = format!("gang-rank:{rank}");
    let id = token::stable_job_id(run.run_id.as_str(), &member_id, run.created_at_ms);
    let path = resume_root(base, state_host).join(format!("jobs/{id}"));
    fs::create_dir_all(&path).unwrap();
    fs::write(path.join("status"), "exited:0\n").unwrap();
    let meta = JobMeta {
        run_id: Some(run.run_id.clone()),
        schema: JOB_META_V2_SCHEMA.to_owned(),
        job_id: id.clone(),
        manifest_id: Some(manifest_id.to_owned()),
        gang_id: Some(gang_id.to_owned()),
        rank: Some(rank),
        tag: None,
        host: host.to_owned(),
        owner: "test".to_owned(),
        submitted_at: "2026-09-08T00:00:00Z".to_owned(),
        slots: Vec::new(),
        log_cap_bytes: 1024,
        axes: BTreeMap::from([("world_size".to_owned(), world_size.to_string())]),
        workflow: None,
        workflow_stage: None,
        workflow_external_work: None,
    };
    fs::write(path.join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
    id
}

fn write_coordinated_matrix_job(
    base: &Path,
    state_host: &str,
    seed: &str,
    member_ordinal: u32,
    run: &RunRecord,
) -> JobId {
    let member_id = format!("matrix:{member_ordinal}");
    let id = token::stable_job_id(run.run_id.as_str(), &member_id, run.created_at_ms);
    let path = resume_root(base, state_host).join(format!("jobs/{id}"));
    fs::create_dir_all(&path).unwrap();
    fs::write(path.join("status"), "running\n").unwrap();
    let meta = JobMeta {
        run_id: Some(run.run_id.clone()),
        schema: JOB_META_V2_SCHEMA.to_owned(),
        job_id: id.clone(),
        manifest_id: Some("resume-matrix".to_owned()),
        gang_id: None,
        rank: None,
        tag: None,
        host: state_host.to_owned(),
        owner: "test".to_owned(),
        submitted_at: "2026-09-08T00:00:00Z".to_owned(),
        slots: Vec::new(),
        log_cap_bytes: 1024,
        axes: BTreeMap::from([("seed".to_owned(), seed.to_owned())]),
        workflow: None,
        workflow_stage: None,
        workflow_external_work: None,
    };
    fs::write(path.join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
    id
}

/// Every tool the read-only token may call.
///
/// Written down rather than derived, because deriving it from the same
/// annotation the rail reads would assert nothing. A tool added without an
/// annotation is treated as mutating and fails this list loudly, which is
/// the safe direction; a *mutating* tool that gains `read_only_hint` by
/// copy-paste is the failure this exists to catch.
const READ_ONLY: &[&str] = &[
    "config_check",
    "doctor",
    "fleet_status",
    "free_slots",
    "gpus_idle",
    "history",
    "job_logs",
    "job_status",
    "ledger",
    "list_sessions",
    "peek_session",
    "ping",
    "plans_list",
    "sync_plan",
    "watch_status",
    "workflow_query",
];

#[test]
fn the_read_only_rail_opens_exactly_the_tools_that_only_read() {
    let mut open: Vec<String> = super::tool_manifest()
        .iter()
        .map(|tool| tool.name.to_string())
        .filter(|name| tool_is_read_only(name))
        .collect();
    open.sort();
    assert_eq!(open, READ_ONLY);
}

#[test]
fn a_tool_nobody_has_heard_of_is_not_read_only() {
    // The rail asks this question of whatever name arrived on the wire.
    // An unknown tool must fall on the mutating side: the call fails
    // either way, and failing as "not for this token" is the honest order
    // to fail in.
    assert!(!tool_is_read_only("rm_minus_rf"));
    assert!(!tool_is_read_only(""));
}

#[test]
fn sync_plan_schema_only_advertises_preview_inputs() {
    let tool = super::tool_manifest()
        .into_iter()
        .find(|tool| tool.name == "sync_plan")
        .expect("sync_plan is published");
    let properties = tool
        .input_schema
        .get("properties")
        .and_then(serde_json::Value::as_object)
        .expect("sync_plan input properties");
    assert!(properties.contains_key("profile"));
    assert!(properties.contains_key("hosts"));
    for rejected in ["plan", "plan_only", "plan_token"] {
        assert!(
            !properties.contains_key(rejected),
            "sync_plan must not advertise {rejected}"
        );
    }
    let required = tool
        .input_schema
        .get("required")
        .and_then(serde_json::Value::as_array)
        .expect("sync_plan required properties");
    assert_eq!(required, &[serde_json::json!("profile")]);
}

#[test]
fn a_client_that_declares_nothing_declares_nothing() {
    let capabilities = ClientCapabilities::default();
    assert!(super::declared_capabilities(&capabilities).is_empty());
}

#[test]
fn safety_handshake_advertises_coordinated_run_support() {
    assert_eq!(
        super::safety_capability()["features"]["coordinated_runs"],
        Value::Bool(true)
    );
    assert_eq!(
        Value::Object(super::safety_capability()),
        serde_json::to_value(answers::capabilities()).expect("REST capability contract serializes")
    );
}

#[test]
fn the_capabilities_a_client_declares_are_named_the_way_the_wire_names_them() {
    // Built from the wire's own JSON rather than from a struct literal:
    // these types are `non_exhaustive`, and a test that goes through the
    // deserializer is testing what a client actually sends.
    let capabilities: ClientCapabilities = serde_json::from_value(
        serde_json::json!({"elicitation": {"form": {}}, "roots": {"listChanged": false}}),
    )
    .expect("the wire shape of a client's capabilities");
    // Sorted, dotted where the capability has a shape beneath it, and
    // `sampling` absent because it was not offered. Capability recording
    // does not enable elicitation during plan confirmation.
    assert_eq!(
        super::declared_capabilities(&capabilities),
        ["elicitation", "elicitation.form", "roots"]
    );
}

fn assert_unknown_field_is_rejected<T>(mut value: serde_json::Value)
where
    T: DeserializeOwned,
{
    let serde_json::Value::Object(object) = &mut value else {
        panic!("test request must be an object");
    };
    object.insert(
        "unexpected_safety_field".to_owned(),
        serde_json::Value::Bool(true),
    );
    assert!(
        serde_json::from_value::<T>(value).is_err(),
        "unknown field was accepted"
    );
}

#[test]
fn mutating_requests_reject_unknown_fields() {
    assert_unknown_field_is_rejected::<super::RunArgs>(serde_json::json!({
        "hosts": "@all",
        "command": ["true"]
    }));
    assert_unknown_field_is_rejected::<super::SubmitArgs>(serde_json::json!({
        "manifest": "manifest",
        "idempotency_token": "token"
    }));
    assert_unknown_field_is_rejected::<super::WakeArgs>(serde_json::json!({
        "hosts": "@all"
    }));
    assert_unknown_field_is_rejected::<super::ReplayArgs>(serde_json::json!({
        "record_id": "record"
    }));
    assert_unknown_field_is_rejected::<super::JobCancelArgs>(serde_json::json!({
        "job_id": "job"
    }));
    assert_unknown_field_is_rejected::<super::SyncArgs>(serde_json::json!({
        "profile": "profile"
    }));
    assert_unknown_field_is_rejected::<super::CopyArgs>(serde_json::json!({
        "hosts": "@all",
        "sources": ["source"],
        "destination": "destination"
    }));
    let legacy = serde_json::from_value::<super::CopyArgs>(serde_json::json!({
        "hosts": "@all",
        "sources": ["source"],
        "destination": "destination"
    }))
    .unwrap();
    assert!(!legacy.mkpath, "omitted mkpath keeps the old wire default");
    let enabled = serde_json::from_value::<super::CopyArgs>(serde_json::json!({
        "hosts": "@all",
        "sources": ["source"],
        "destination": "destination",
        "mkpath": true
    }))
    .unwrap();
    assert!(enabled.mkpath);
    assert_unknown_field_is_rejected::<super::FetchArgs>(serde_json::json!({
        "hosts": "@all",
        "remote": "remote",
        "into": "{host}"
    }));
    assert_unknown_field_is_rejected::<super::PlansRevokeArgs>(serde_json::json!({
        "plan_token": "token"
    }));
    assert_unknown_field_is_rejected::<super::ResumeArgs>(serde_json::json!({
        "manifest_id": "manifest"
    }));
    let run_id = "a".repeat(64);
    let selected = serde_json::from_value::<super::ResumeArgs>(serde_json::json!({
        "manifest_id": "manifest",
        "run_id": run_id
    }))
    .expect("resume publishes its optional run selector");
    assert_eq!(selected.run_id.as_deref(), Some(run_id.as_str()));
}

/// A read that ignored a misspelled argument answered a different
/// question, so the read tools refuse unknown fields as the mutating ones
/// do, and say so in the schema an agent reads first.
#[test]
fn read_requests_reject_unknown_fields() {
    let empty = serde_json::json!({});
    assert_unknown_field_is_rejected::<super::HostsArgs>(empty.clone());
    assert_unknown_field_is_rejected::<super::GpusIdleArgs>(empty.clone());
    assert_unknown_field_is_rejected::<super::DoctorArgs>(empty.clone());
    assert_unknown_field_is_rejected::<super::LedgerArgs>(empty.clone());
    assert_unknown_field_is_rejected::<super::FreeSlotsArgs>(empty.clone());
    assert_unknown_field_is_rejected::<super::JobStatusArgs>(empty.clone());
    assert_unknown_field_is_rejected::<super::ListSessionsArgs>(empty.clone());
    assert_unknown_field_is_rejected::<super::ConfigCheckArgs>(empty.clone());
    assert_unknown_field_is_rejected::<super::HistoryArgs>(empty);
    assert_unknown_field_is_rejected::<super::PeekSessionArgs>(serde_json::json!({
        "host": "a",
        "session": "s"
    }));
    assert_unknown_field_is_rejected::<super::JobLogsArgs>(serde_json::json!({
        "job_id": "sd-x"
    }));
    let typo = serde_json::from_value::<super::JobStatusArgs>(serde_json::json!({
        "job": "sd-x"
    }))
    .unwrap_err()
    .to_string();
    assert!(typo.contains("job_id"), "{typo}");
    // `on`, the command line's spelling, is the alias of `hosts` on every
    // read tool, as REST accepts it.
    let on =
        serde_json::from_value::<super::JobStatusArgs>(serde_json::json!({"on": "a"})).unwrap();
    assert_eq!(on.hosts.as_deref(), Some("a"));
    for tool in super::tool_manifest() {
        if !super::tool_is_read_only(&tool.name) {
            continue;
        }
        assert_eq!(
            tool.input_schema.get("additionalProperties"),
            Some(&serde_json::Value::Bool(false)),
            "{} accepts fields it does not declare",
            tool.name
        );
    }
}

/// MCP 2025-06-18 declares `outputSchema` as `{type: "object", ...}`. An
/// answer that is one of several shapes derives a root of `anyOf` alone,
/// which a strict client may reject; every tool's root says `object`.
#[test]
fn every_output_schema_is_an_object_at_the_root() {
    for tool in super::tool_manifest() {
        let Some(schema) = tool.output_schema.as_ref() else {
            continue;
        };
        assert_eq!(
            schema.get("type"),
            Some(&serde_json::json!("object")),
            "{}'s outputSchema root is not an object: {schema:?}",
            tool.name
        );
    }
}

/// An argument that does not deserialize stays a tool execution error, as
/// the MCP specification asks, with the code leading its text and no
/// `structuredContent`, which would have to match the tool's
/// `outputSchema`.
#[test]
fn argument_failures_become_coded_refusals() {
    let answer = CallToolResult::error(vec![ContentBlock::text(
        "failed to deserialize parameters: missing field `hosts`",
    )]);
    let Ok(CallToolResponse::Complete(result)) = super::coded_tool_result(Ok(answer.into())) else {
        panic!("an argument refusal is a tool result");
    };
    assert_eq!(result.is_error, Some(true));
    assert!(result.structured_content.is_none());
    let text = &result.content[0].as_text().unwrap().text;
    assert_eq!(
        text,
        "invalid_arguments: failed to deserialize parameters: missing field `hosts`"
    );

    // REV2-S4: a partial answer is `ok: false` without a top-level `code`,
    // and stays a result rather than an error: a partial cancel,
    // and a resume that could not read a host it was told to leave out.
    let partial_cancel = super::cancel_answer(
        Vec::new(),
        vec![CancelUnreachable {
            host: "down".to_owned(),
            error: "could not reach down".to_owned(),
            retryable: true,
        }],
    );
    for partial in [
        serde_json::to_value(&partial_cancel).unwrap(),
        serde_json::json!({"schema": "spacedeck/v1", "ok": false, "placed": [],
                               "unread_excluded": ["down"]}),
    ] {
        assert_eq!(partial["ok"], false);
        let Ok(CallToolResponse::Complete(result)) =
            super::coded_tool_result(Ok(CallToolResult::structured(partial.clone()).into()))
        else {
            panic!("a partial answer is a tool result");
        };
        assert_ne!(result.is_error, Some(true), "{partial}");
    }

    let bare =
        super::coded_tool_result(Err(rmcp::ErrorData::internal_error("boom", None))).unwrap_err();
    assert_eq!(bare.data, Some(serde_json::json!({"code": "internal"})));
    let kept = super::coded_tool_result(Err(rmcp::ErrorData::invalid_params(
        "gone",
        Some(serde_json::json!({"code": "not_found", "host": "a"})),
    )))
    .unwrap_err();
    assert_eq!(
        kept.data,
        Some(serde_json::json!({"code": "not_found", "host": "a"}))
    );
}

/// REV1-S8: a failed transfer row says why, as a `run` row does.
#[test]
fn a_failed_transfer_row_says_why_and_whether_to_retry() {
    use spacedeck::contract::HostStatus;
    let outcome = |exit: i32, stderr: &str, verify_exit: Option<i32>| TransferOutcome {
        host: "a".to_owned(),
        exit,
        stdout: String::new(),
        stderr: stderr.to_owned(),
        verify_exit,
        truncated: false,
    };
    assert_eq!(
        super::transfer_verdict(&outcome(0, "", None)),
        (HostStatus::Ok, None, None)
    );
    let (status, error, retryable) = super::transfer_verdict(&outcome(
        255,
        "ssh: connect to host 127.0.0.1 port 1: Connection refused\nrsync: connection unexpectedly closed\n",
        None,
    ));
    assert_eq!(status, HostStatus::Unreachable);
    assert!(error.unwrap().contains("Connection refused"));
    assert_eq!(retryable, Some(true));
    let (status, error, retryable) =
        super::transfer_verdict(&outcome(23, "rsync: some files vanished", None));
    assert_eq!(status, HostStatus::Failed);
    assert_eq!(error.as_deref(), Some("rsync: some files vanished"));
    assert_eq!(retryable, None);
    let (status, error, _) = super::transfer_verdict(&outcome(0, "", Some(4)));
    assert_eq!(status, HostStatus::Failed);
    assert_eq!(error.as_deref(), Some("the verify hook exited 4"));
}

/// REV2-S6: a sync summary counts its unreachable hosts, as `run`'s does.
#[test]
fn a_sync_summary_counts_the_hosts_it_could_not_reach() {
    let outcome = |exit: i32, stderr: &str| TransferOutcome {
        host: "h".to_owned(),
        exit,
        stdout: String::new(),
        stderr: stderr.to_owned(),
        verify_exit: None,
        truncated: false,
    };
    let absent = || {
        outcome(
            23,
            "rsync: [sender] link_stat \"/srv/logs\" failed: No such file or directory (2)\n\
                 rsync error: some files/attrs were not transferred (see previous errors) (code 23)\n",
        )
    };
    let counts = super::sync_counts(&[
        outcome(0, ""),
        outcome(12, "rsync: protocol error\n"),
        outcome(255, "ssh: connect to host h port 22: Connection refused\n"),
        absent(),
    ]);
    assert_eq!(
        (
            counts.total,
            counts.ok,
            counts.failed,
            counts.unreachable,
            counts.source_absent
        ),
        (4, 2, 2, 1, 1),
        "a source missing beside a host that had one is an idle host, as the CLI counts it"
    );

    let counts = super::sync_counts(&[absent(), absent()]);
    assert_eq!(
        (counts.ok, counts.failed, counts.source_absent),
        (0, 2, 2),
        "a source missing everywhere is a wrong path, not an idle fleet"
    );
}

#[test]
fn a_client_speaking_a_protocol_this_server_does_not_know_is_recorded_as_the_latest() {
    // The trail must not carry a version string the client invented: what
    // was negotiated is what rmcp will speak. For an invented version that is
    // the newest one that still has an `initialize` handshake, which since
    // rmcp 3.9 is no longer `LATEST`.
    let latest = ProtocolVersion::LATEST.to_string();
    let info: InitializeRequestParams = serde_json::from_value(serde_json::json!({
        "protocolVersion": latest,
        "capabilities": {},
        "clientInfo": {"name": "a-client", "version": "9.9.9"},
    }))
    .expect("the wire shape of an initialize request");
    let known = super::client_record(&info);
    assert_eq!(known.name, "a-client");
    assert_eq!(known.version, "9.9.9");
    assert_eq!(known.protocol, latest);

    let invented: InitializeRequestParams = serde_json::from_value(serde_json::json!({
        "protocolVersion": "1999-01-01",
        "capabilities": {},
        "clientInfo": {"name": "a-client", "version": "9.9.9"},
    }))
    .expect("a client may send any string here");
    assert_eq!(
        super::client_record(&invented).protocol,
        ProtocolVersion::LATEST_WITH_INITIALIZE.to_string()
    );
}

#[tokio::test]
async fn partial_gang_resume_refuses_before_gate_or_workload_calls() {
    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-mcp-resume-partial-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let transport = ResumeTransport::new(&[]);
    let observed = transport.clone();
    let deck = coordinated_resume_deck(&base, transport, &["h1"]);
    write_manifest(&base, "h1");
    let members = (0..2)
        .map(|rank| SubmissionMember {
            id: format!("gang-rank:{rank}"),
            ordinal: rank,
            host: Some("h1".to_owned()),
            local_rank: rank,
            slots: 1,
        })
        .collect();
    let run_id = register_resume_run(
        &deck,
        "resume-gang",
        ManifestKind::Gang,
        GANG_MANIFEST,
        members,
        &[("gang-rank:0", "h1")],
    )
    .await;
    let rank_id = write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 0,
            host: "h1",
            manifest_id: "resume-gang",
            gang_id: "resume-gang",
            world_size: 2,
        },
        &run_id,
    );
    observed.clear_calls();

    let Err(error) = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-gang".to_owned(),
            hosts: Some("@all".to_owned()),
            plan: None,
            plan_token: None,
        }))
        .await
    else {
        panic!("a partial gang must be refused");
    };
    assert_eq!(error.code, ErrorCode::INVALID_PARAMS);
    assert!(error.message.contains("partial gang resume is refused"));
    assert!(deck.plans().pending(plan::now_secs()).unwrap().is_empty());
    assert!(observed.calls().iter().all(|host| host == "h1"), "{error}");
    assert!(
        !resume_root(&base, "h1")
            .join(format!(
                "jobs/{}",
                token::stable_job_id(run_id.run_id.as_str(), "gang-rank:1", run_id.created_at_ms)
            ))
            .exists()
    );
    assert!(
        resume_root(&base, "h1")
            .join(format!("jobs/{rank_id}"))
            .exists()
    );
    let _ = fs::remove_dir_all(base);
}

#[tokio::test]
async fn unreachable_inventory_host_refuses_gang_resume() {
    let base = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-mcp-resume-unreachable-{}",
        process::id()
    ));
    let _ = fs::remove_dir_all(&base);
    let transport = ResumeTransport::new(&["down"]);
    let observed = transport.clone();
    let deck = coordinated_resume_deck(&base, transport, &["h1", "down"]);
    write_manifest(&base, "h1");
    let members = (0..2)
        .map(|rank| SubmissionMember {
            id: format!("gang-rank:{rank}"),
            ordinal: rank,
            host: Some("h1".to_owned()),
            local_rank: rank,
            slots: 1,
        })
        .collect();
    let run_id = register_resume_run(
        &deck,
        "resume-gang",
        ManifestKind::Gang,
        GANG_MANIFEST,
        members,
        &[("gang-rank:0", "h1"), ("gang-rank:1", "h1")],
    )
    .await;
    write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 0,
            host: "h1",
            manifest_id: "resume-gang",
            gang_id: "resume-gang",
            world_size: 2,
        },
        &run_id,
    );
    write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 1,
            host: "h1",
            manifest_id: "resume-gang",
            gang_id: "resume-gang",
            world_size: 2,
        },
        &run_id,
    );
    observed.clear_calls();

    let Err(error) = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-gang".to_owned(),
            hosts: Some("@all".to_owned()),
            plan: None,
            plan_token: None,
        }))
        .await
    else {
        panic!("an unreachable inventory host must make the snapshot uncertain");
    };
    assert_eq!(error.code, ErrorCode::INTERNAL_ERROR);
    assert!(error.message.contains("down"), "{error}");
    assert!(deck.plans().pending(plan::now_secs()).unwrap().is_empty());
    assert!(observed.calls().len() >= 4, "{error}");
    let _ = fs::remove_dir_all(base);
}

#[tokio::test]
async fn complete_gang_resume_is_a_zero_mutation_preview() {
    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-mcp-resume-complete-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    let transport = ResumeTransport::new(&[]);
    let observed = transport.clone();
    let deck = coordinated_resume_deck(&base, transport, &["h1", "h2"]);
    write_manifest(&base, "h1");
    write_manifest(&base, "h2");
    let members = (0..2)
        .map(|rank| SubmissionMember {
            id: format!("gang-rank:{rank}"),
            ordinal: rank,
            host: Some("h1".to_owned()),
            local_rank: rank,
            slots: 1,
        })
        .collect();
    let run_id = register_resume_run(
        &deck,
        "resume-gang",
        ManifestKind::Gang,
        GANG_MANIFEST,
        members,
        &[("gang-rank:0", "h1"), ("gang-rank:1", "h1")],
    )
    .await;
    write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 0,
            host: "h1",
            manifest_id: "resume-gang",
            gang_id: "resume-gang",
            world_size: 2,
        },
        &run_id,
    );
    write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 1,
            host: "h1",
            manifest_id: "resume-gang",
            gang_id: "resume-gang",
            world_size: 2,
        },
        &run_id,
    );
    observed.clear_calls();

    let answer = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-gang".to_owned(),
            hosts: Some("@all".to_owned()),
            plan: None,
            plan_token: None,
        }))
        .await
        .expect("a complete gang should return its preview")
        .0;
    let super::answers::Gated::Done(super::answers::ResumeAnswer::Preview(preview)) = answer else {
        panic!("complete gang resume was not a preview: {answer:?}");
    };
    assert_eq!(preview.manifest_id, "resume-gang");
    assert_eq!(preview.run_id, run_id.run_id.as_str());
    assert_eq!(preview.total, 2);
    assert_eq!(preview.already_placed, 2);
    assert_eq!(preview.remaining, 0);
    assert_eq!(preview.placed_now, 0);
    assert!(deck.plans().pending(plan::now_secs()).unwrap().is_empty());
    assert!(
        observed
            .calls()
            .iter()
            .all(|host| host == "h1" || host == "h2")
    );
    let _ = fs::remove_dir_all(base);
}

#[tokio::test]
async fn elastic_admitted_gang_is_complete_below_requested_workers() {
    let base = scratch("resume-gang-elastic");
    let transport = ResumeTransport::new(&[]);
    let observed = transport.clone();
    let deck = coordinated_resume_deck(&base, transport, &["h1"]);
    write_named_manifest(&base, "h1", "resume-elastic", ELASTIC_GANG_MANIFEST);
    let members = (0..2)
        .map(|rank| SubmissionMember {
            id: format!("gang-rank:{rank}"),
            ordinal: rank,
            host: Some("h1".to_owned()),
            local_rank: rank,
            slots: 1,
        })
        .collect();
    let run_id = register_resume_run(
        &deck,
        "resume-elastic",
        ManifestKind::Gang,
        ELASTIC_GANG_MANIFEST,
        members,
        &[("gang-rank:0", "h1"), ("gang-rank:1", "h1")],
    )
    .await;
    write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 0,
            host: "h1",
            manifest_id: "resume-elastic",
            gang_id: "resume-elastic",
            world_size: 2,
        },
        &run_id,
    );
    write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 1,
            host: "h1",
            manifest_id: "resume-elastic",
            gang_id: "resume-elastic",
            world_size: 2,
        },
        &run_id,
    );
    observed.clear_calls();

    let answer = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-elastic".to_owned(),
            hosts: Some("h1".to_owned()),
            plan: None,
            plan_token: None,
        }))
        .await
        .expect("the complete admitted quorum should preview");
    let super::answers::Gated::Done(super::answers::ResumeAnswer::Preview(preview)) = answer.0
    else {
        panic!("elastic gang resume was not a preview");
    };
    assert_eq!(preview.total, 2);
    assert_eq!(preview.run_id, run_id.run_id.as_str());
    assert_eq!(preview.already_placed, 2);
    assert_eq!(preview.remaining, 0);
    assert!(observed.calls().iter().all(|host| host == "h1"));
    let _ = fs::remove_dir_all(base);
}

#[tokio::test]
async fn partial_elastic_gang_counts_only_admitted_missing_ranks() {
    let base = scratch("resume-gang-elastic-partial");
    let deck = coordinated_resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
    write_named_manifest(&base, "h1", "resume-elastic", ELASTIC_GANG_MANIFEST);
    let members = (0..2)
        .map(|rank| SubmissionMember {
            id: format!("gang-rank:{rank}"),
            ordinal: rank,
            host: Some("h1".to_owned()),
            local_rank: rank,
            slots: 1,
        })
        .collect();
    let run_id = register_resume_run(
        &deck,
        "resume-elastic",
        ManifestKind::Gang,
        ELASTIC_GANG_MANIFEST,
        members,
        &[("gang-rank:0", "h1")],
    )
    .await;
    write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 0,
            host: "h1",
            manifest_id: "resume-elastic",
            gang_id: "resume-elastic",
            world_size: 2,
        },
        &run_id,
    );

    let result = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-elastic".to_owned(),
            hosts: Some("h1".to_owned()),
            plan: None,
            plan_token: None,
        }))
        .await;
    let Err(error) = result else {
        panic!("an incomplete admitted quorum must refuse resume");
    };

    assert_eq!(error.code, ErrorCode::INVALID_PARAMS);
    assert!(error.message.contains("partial gang resume is refused"));
    assert!(error.message.contains("1 rank(s) without"), "{error}");
    assert!(!error.message.contains("3 rank(s) without"), "{error}");
    let _ = fs::remove_dir_all(base);
}

#[tokio::test]
async fn narrowed_gang_read_ignores_unrelated_unreachable_inventory_hosts() {
    let base = scratch("resume-gang-unrelated-unreachable");
    let transport = ResumeTransport::new(&["down"]);
    let observed = transport.clone();
    let deck = coordinated_resume_deck(&base, transport, &["h1", "down"]);
    write_named_manifest(&base, "h1", "resume-elastic", ELASTIC_GANG_MANIFEST);
    let members = (0..2)
        .map(|rank| SubmissionMember {
            id: format!("gang-rank:{rank}"),
            ordinal: rank,
            host: Some("h1".to_owned()),
            local_rank: rank,
            slots: 1,
        })
        .collect();
    let run_id = register_resume_run(
        &deck,
        "resume-elastic",
        ManifestKind::Gang,
        ELASTIC_GANG_MANIFEST,
        members,
        &[("gang-rank:0", "h1"), ("gang-rank:1", "h1")],
    )
    .await;
    write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 0,
            host: "h1",
            manifest_id: "resume-elastic",
            gang_id: "resume-elastic",
            world_size: 2,
        },
        &run_id,
    );
    write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 1,
            host: "h1",
            manifest_id: "resume-elastic",
            gang_id: "resume-elastic",
            world_size: 2,
        },
        &run_id,
    );
    observed.clear_calls();

    let answer = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-elastic".to_owned(),
            hosts: Some("h1".to_owned()),
            plan: None,
            plan_token: None,
        }))
        .await
        .expect("an unrelated unreachable host must not block a narrowed read");
    assert!(matches!(
        answer.0,
        super::answers::Gated::Done(super::answers::ResumeAnswer::Preview(_))
    ));
    assert!(!observed.calls().iter().any(|host| host == "down"));
    let _ = fs::remove_dir_all(base);
}

#[tokio::test]
async fn missing_historical_rank_host_set_does_not_block_gang_resume() {
    let base = scratch("resume-gang-historical-rank-on");
    let deck = coordinated_resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
    write_named_manifest(
        &base,
        "h1",
        "resume-historical",
        HISTORICAL_RANK_ON_MANIFEST,
    );
    let members = (0..2)
        .map(|rank| SubmissionMember {
            id: format!("gang-rank:{rank}"),
            ordinal: rank,
            host: Some("h1".to_owned()),
            local_rank: rank,
            slots: 1,
        })
        .collect();
    let run_id = register_resume_run(
        &deck,
        "resume-historical",
        ManifestKind::Gang,
        HISTORICAL_RANK_ON_MANIFEST,
        members,
        &[("gang-rank:0", "h1"), ("gang-rank:1", "h1")],
    )
    .await;
    write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 0,
            host: "h1",
            manifest_id: "resume-historical",
            gang_id: "resume-historical",
            world_size: 2,
        },
        &run_id,
    );
    write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 1,
            host: "h1",
            manifest_id: "resume-historical",
            gang_id: "resume-historical",
            world_size: 2,
        },
        &run_id,
    );

    let answer = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-historical".to_owned(),
            hosts: Some("h1".to_owned()),
            plan: None,
            plan_token: None,
        }))
        .await
        .expect("an unresolved historical rank set is ignored for reads");
    assert!(matches!(
        answer.0,
        super::answers::Gated::Done(super::answers::ResumeAnswer::Preview(_))
    ));
    let _ = fs::remove_dir_all(base);
}

#[tokio::test]
async fn conflicting_rank_metadata_refuses_coordinated_gang_resume() {
    let base = scratch("resume-gang-corrupt-rank");
    let deck = coordinated_resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
    write_manifest(&base, "h1");
    let members = (0..2)
        .map(|rank| SubmissionMember {
            id: format!("gang-rank:{rank}"),
            ordinal: rank,
            host: Some("h1".to_owned()),
            local_rank: rank,
            slots: 1,
        })
        .collect();
    let run_id = register_resume_run(
        &deck,
        "resume-gang",
        ManifestKind::Gang,
        GANG_MANIFEST,
        members,
        &[("gang-rank:0", "h1"), ("gang-rank:1", "h1")],
    )
    .await;
    let rank0 = write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 0,
            host: "h1",
            manifest_id: "resume-gang",
            gang_id: "resume-gang",
            world_size: 2,
        },
        &run_id,
    );
    write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 1,
            host: "h1",
            manifest_id: "resume-gang",
            gang_id: "resume-gang",
            world_size: 2,
        },
        &run_id,
    );

    let path = resume_root(&base, "h1").join(format!("jobs/{rank0}/meta.json"));
    let mut meta: JobMeta = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    meta.axes.insert("rank".to_owned(), "1".to_owned());
    fs::write(&path, serde_json::to_vec(&meta).unwrap()).unwrap();

    let Err(error) = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-gang".to_owned(),
            hosts: Some("h1".to_owned()),
            plan: None,
            plan_token: None,
        }))
        .await
    else {
        panic!("conflicting rank metadata must refuse");
    };
    assert_eq!(error.code, ErrorCode::INTERNAL_ERROR);
    assert!(
        error.message.contains("conflicting rank metadata"),
        "{error}"
    );
    let _ = fs::remove_dir_all(base);
}

const MATRIX_MANIFEST: &str = r#"
[manifest]
name = "resume-matrix"
on = "@all"

[matrix]
seed = ["1", "2"]

[job]
command = ["true"]
slots_per_job = 1
"#;

fn write_named_manifest(base: &Path, host: &str, name: &str, text: &str) {
    let path = resume_root(base, host).join(format!("manifests/{name}/manifest.toml"));
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

fn scratch(name: &str) -> PathBuf {
    let base = spacedeck_test_support::scratch_root()
        .join(format!("spacedeck-mcp-{name}-{}", process::id()));
    let _ = fs::remove_dir_all(&base);
    base
}

struct ScratchRoot(PathBuf);

impl ScratchRoot {
    fn new(name: &str) -> Self {
        Self(scratch(name))
    }
}

impl Deref for ScratchRoot {
    type Target = Path;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Drop for ScratchRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn cancel_args(manifest_id: &str) -> super::JobCancelArgs {
    super::JobCancelArgs {
        job_id: None,
        manifest_id: Some(manifest_id.to_owned()),
        gang_id: None,
        hosts: Some("@all".to_owned()),
        grace_secs: None,
        plan: None,
        plan_token: None,
    }
}

/// The classification for a read that could not reach a host.
fn assert_unreachable(error: &rmcp::ErrorData, hosts: &[&str]) {
    assert_eq!(error.code, ErrorCode::INTERNAL_ERROR, "{error}");
    let data = error.data.as_ref().expect("structured error data");
    assert_eq!(data["code"], "unreachable", "{data}");
    assert_eq!(data["hosts"], serde_json::json!(hosts), "{data}");
    if hosts.len() == 1 {
        assert_eq!(data["host"], hosts[0], "{data}");
    } else {
        assert!(
            data.get("host").is_none_or(serde_json::Value::is_null),
            "{data}"
        );
    }
    // The fixture's hosts refuse the connection, which is worth retrying.
    assert_eq!(data["retryable"], true, "{data}");
}

#[tokio::test]
async fn bounded_lines_pass_lines_up_to_the_cap_and_refuse_a_longer_one() {
    use tokio::io::AsyncReadExt as _;
    let mut fine = super::BoundedLines::new(&b"abcd\nefgh\n"[..], 4);
    let mut read = Vec::new();
    fine.read_to_end(&mut read).await.unwrap();
    assert_eq!(read, b"abcd\nefgh\n");

    let mut long = super::BoundedLines::new(&b"abcd\nefghi\n"[..], 4);
    let error = long.read_to_end(&mut Vec::new()).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData, "{error}");
}

// rmcp reads a stdio line with no bound: the session must end on an
// overlong line rather than buffer it, and a read error is how it ends.
#[tokio::test]
async fn an_overlong_stdio_line_ends_the_session_instead_of_growing_it() {
    use rmcp::ServiceExt as _;
    use tokio::io::AsyncWriteExt as _;
    let base = scratch("stdio-overlong");
    let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
    let (mut client_side, server_side) = tokio_io::duplex(1 << 16);
    let (server_read, server_write) = tokio_io::split(server_side);
    let serving = tokio::spawn(async move {
        if let Ok(running) = deck
            .serve((super::BoundedLines::new(server_read, 1024), server_write))
            .await
        {
            let _ = running.waiting().await;
        }
    });
    // The client never sends the newline that would end this line. A
    // reader without the bound would wait on it for ever.
    let writing = tokio::spawn(async move {
        let chunk = vec![b'x'; 4096];
        while client_side.write_all(&chunk).await.is_ok() {}
    });
    time::timeout(Duration::from_secs(30), serving)
        .await
        .expect("the session ended on the overlong line")
        .unwrap();
    writing.abort();
    let _ = fs::remove_dir_all(base);
}

/// A manifest whose only host is down is `unreachable`, never
/// "matched no running job".
#[tokio::test]
async fn cancel_with_every_host_unanswered_is_unreachable_not_empty() {
    let base = scratch("cancel-unreachable");
    let deck = resume_deck(&base, ResumeTransport::new(&["down"]), &["down"]);
    let Err(error) = deck
        .job_cancel(Parameters(cancel_args("resume-matrix")))
        .await
    else {
        panic!("a cancel that asked nobody must not succeed");
    };
    assert_unreachable(&error, &["down"]);
    let _ = fs::remove_dir_all(base);
}

/// Every host answered and nothing matched: still the caller's error.
#[tokio::test]
async fn cancel_with_every_host_answering_and_nothing_matched_stays_invalid() {
    let base = scratch("cancel-nothing");
    let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
    let Err(error) = deck
        .job_cancel(Parameters(cancel_args("resume-matrix")))
        .await
    else {
        panic!("a cancel that matched nothing must be refused");
    };
    assert_eq!(error.code, ErrorCode::INVALID_PARAMS, "{error}");
    assert!(error.message.contains("matched no running job"), "{error}");
    let _ = fs::remove_dir_all(base);
}

/// The Done answer is partial when a row failed or a host was not asked,
/// and keeps every row it collected.
#[test]
fn a_cancel_answer_with_a_failed_row_or_an_unanswered_host_is_partial() {
    let row = |outcome: &str, error: Option<&str>| super::answers::CancelledJob {
        host: "h1".to_owned(),
        job_id: JobId::parse("sd-01JTESTTESTTESTTESTTESTTES").unwrap(),
        outcome: outcome.to_owned(),
        stopped: outcome == "Terminated",
        error: error.map(str::to_owned),
        retryable: error.map(|_| true),
    };
    let complete = super::cancel_answer(vec![row("Terminated", None)], Vec::new());
    assert!(complete.ok);
    let json = serde_json::to_value(&complete).unwrap();
    assert!(json.get("unreachable").is_none(), "{json}");
    assert!(json["cancelled"][0].get("error").is_none(), "{json}");
    assert_eq!(json["summary"]["failed"], 0, "{json}");

    let failed = super::cancel_answer(
        vec![
            row("Terminated", None),
            row("failed", Some("connection reset")),
        ],
        Vec::new(),
    );
    assert!(!failed.ok);
    assert_eq!(
        failed.cancelled.len(),
        2,
        "rows before the failure are kept"
    );
    assert_eq!(failed.summary.total, 2);
    assert_eq!(failed.summary.failed, 1);

    let unanswered = super::cancel_answer(
        vec![row("Terminated", None)],
        vec![super::answers::CancelUnreachable {
            host: "down".to_owned(),
            error: "synthetic unreachable host".to_owned(),
            retryable: true,
        }],
    );
    assert!(!unanswered.ok);
    assert_eq!(unanswered.summary.unreachable, 1);
    let json = serde_json::to_value(&unanswered).unwrap();
    assert_eq!(json["unreachable"][0]["host"], "down", "{json}");
    assert_eq!(json["unreachable"][0]["retryable"], true, "{json}");

    // An answered row that did not stop is partial too, and counted apart
    // from `failed`, which keeps meaning "could not ask".
    let unkillable = super::cancel_answer(
        vec![row("Terminated", None), row("Unkillable", None)],
        Vec::new(),
    );
    assert!(!unkillable.ok);
    assert_eq!(unkillable.summary.failed, 0);
    assert_eq!(unkillable.summary.not_stopped, 1);
    assert_eq!(failed.summary.not_stopped, 1, "a failed row did not stop");
}

/// The command line's rule, outcome by outcome: only a definite end is a
/// stop.
#[test]
fn only_a_definite_end_counts_as_a_stopped_cancel() {
    use spacedeck::jobs::CancelOutcome as O;
    for outcome in [O::Terminated, O::Killed, O::AlreadyGone] {
        assert!(super::cancel_stopped(outcome), "{outcome:?}");
    }
    for outcome in [
        O::Unkillable,
        O::StaleBoot,
        O::NoProcessGroup,
        O::NoSuchJob,
        O::Indeterminate,
    ] {
        assert!(!super::cancel_stopped(outcome), "{outcome:?}");
    }
}

/// The active listing says how many hosts it could not see, and which.
#[tokio::test]
async fn job_status_listings_count_the_hosts_they_could_not_read() {
    let base = scratch("status-unreachable");
    let deck = resume_deck(&base, ResumeTransport::new(&["down"]), &["h1", "down"]);
    let status = |manifest_id: Option<&str>| super::JobStatusArgs {
        job_id: None,
        manifest_id: manifest_id.map(str::to_owned),
        gang_id: None,
        hosts: Some("@all".to_owned()),
    };

    let active = deck.job_status(Parameters(status(None))).await.unwrap().0;
    let json = serde_json::to_value(&active).unwrap();
    assert_eq!(json["unreachable"], 1, "{json}");
    assert_eq!(
        json["unreachable_hosts"],
        serde_json::json!(["down"]),
        "{json}"
    );
    // The sweep travels with the listing. A host that could not be polled
    // is counted once, as unreachable, and not again as a failed prune.
    assert_eq!(json["prune_failed"], serde_json::json!([]), "{json}");

    // Every host polled: the count is still there, the list is not.
    let active = deck
        .job_status(Parameters(super::JobStatusArgs {
            hosts: Some("h1".to_owned()),
            ..status(None)
        }))
        .await
        .unwrap()
        .0;
    let json = serde_json::to_value(&active).unwrap();
    assert_eq!(json["ok"], true, "{json}");
    assert_eq!(json["unreachable"], 0, "{json}");
    assert!(json.get("unreachable_hosts").is_none(), "{json}");

    let manifest = deck
        .job_status(Parameters(status(Some("resume-matrix"))))
        .await
        .unwrap()
        .0;
    let json = serde_json::to_value(&manifest).unwrap();
    assert_eq!(json["manifest_id"], "resume-matrix", "{json}");
    assert_eq!(json["unreachable"], 1, "{json}");
    assert_eq!(
        json["unreachable_hosts"],
        serde_json::json!(["down"]),
        "{json}"
    );
    let _ = fs::remove_dir_all(base);
}

/// A manifest listing says which retained records it could not
/// read. It carried `unreachable` alone, so a record on a host that
/// answered but whose `meta.json` does not parse — possibly a job of this
/// manifest — vanished from a list that looked complete.
#[tokio::test]
async fn job_status_for_a_manifest_counts_the_records_it_could_not_read() {
    let base = scratch("status-unreadable");
    let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
    let status = || super::JobStatusArgs {
        job_id: None,
        manifest_id: Some("resume-matrix".to_owned()),
        gang_id: None,
        hosts: Some("@all".to_owned()),
    };

    // Every record read: the count is there, the list is not.
    write_launching(&base, "h1", "resume-matrix", None);
    let json =
        serde_json::to_value(deck.job_status(Parameters(status())).await.unwrap().0).unwrap();
    assert_eq!(json["jobs"].as_array().unwrap().len(), 1, "{json}");
    assert_eq!(json["unreadable"], 0, "{json}");
    assert!(json.get("unreadable_records").is_none(), "{json}");

    let id = "sd-01JTESTTESTTESTTESTTESTTAB";
    let dir = resume_root(&base, "h1").join(format!("jobs/{id}"));
    fs::write(dir.join("meta.json"), "{ not json").unwrap();
    let json =
        serde_json::to_value(deck.job_status(Parameters(status())).await.unwrap().0).unwrap();
    assert_eq!(json["jobs"].as_array().unwrap().len(), 0, "{json}");
    assert_eq!(json["unreachable"], 0, "{json}");
    assert_eq!(json["unreadable"], 1, "{json}");
    let records = json["unreadable_records"].as_array().unwrap();
    assert_eq!(records.len(), 1, "{json}");
    assert_eq!(records[0]["host"], "h1", "{json}");
    assert_eq!(records[0]["job_id"], id, "{json}");
    assert!(
        records[0]["path"]
            .as_str()
            .unwrap()
            .ends_with(&format!("jobs/{id}")),
        "{json}"
    );
    let _ = fs::remove_dir_all(base);
}

/// A matrix resume that could not read every host refuses as
/// `unreachable`, rather than placing points that may still be running.
#[tokio::test]
async fn matrix_resume_with_an_unanswered_host_is_unreachable() {
    let base = scratch("resume-matrix-unreachable");
    let deck = coordinated_resume_deck(&base, ResumeTransport::new(&["down"]), &["h1", "down"]);
    write_named_manifest(&base, "h1", "resume-matrix", MATRIX_MANIFEST);
    let run_id = register_resume_run(
        &deck,
        "resume-matrix",
        ManifestKind::Matrix,
        MATRIX_MANIFEST,
        matrix_members(&[None, None]),
        &[],
    )
    .await;
    let Err(error) = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-matrix".to_owned(),
            hosts: Some("@all".to_owned()),
            plan: None,
            plan_token: None,
        }))
        .await
    else {
        panic!("a resume that could not read every host must refuse");
    };
    assert_eq!(error.code, ErrorCode::INTERNAL_ERROR);
    let data = error.data.as_ref().expect("structured error data");
    assert_eq!(data["code"], "unreachable", "{data}");
    assert_eq!(data["host"], "down", "{data}");
    assert!(data.get("hosts").is_none(), "{data}");
    assert_eq!(data["retryable"], true, "{data}");
    assert!(deck.plans().pending(plan::now_secs()).unwrap().is_empty());
    let _ = fs::remove_dir_all(base);
}

/// Explicit narrowing may exclude an unreachable immutable run
/// candidate, but the identity check refuses when that candidate remains
/// selected or when no narrowing was supplied. The excluded host is named
/// in the plan because its retained jobs were not read.
#[tokio::test]
async fn matrix_resume_narrowed_past_a_dead_host_proceeds() {
    let base = scratch("resume-matrix-narrowed");
    let deck = coordinated_resume_deck(&base, ResumeTransport::new(&["down"]), &["h1", "down"]);
    write_named_manifest(&base, "h1", "resume-matrix", MATRIX_MANIFEST);
    let run_id = register_resume_run(
        &deck,
        "resume-matrix",
        ManifestKind::Matrix,
        MATRIX_MANIFEST,
        matrix_members(&[None, None]),
        &[],
    )
    .await;

    let answer = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-matrix".to_owned(),
            hosts: Some("h1".to_owned()),
            plan: Some(true),
            plan_token: None,
        }))
        .await
        .unwrap_or_else(|error| panic!("a narrowed resume must get past the refusal: {error}"));
    let Gated::Plan(plan) = answer.0 else {
        panic!("a plan-only resume answers with a plan");
    };
    assert_eq!(plan.hosts, vec!["h1".to_owned()], "{}", plan.summary);
    assert_eq!(plan.run_id.as_deref(), Some(run_id.run_id.as_str()));
    // Left out by choice, and named rather than silently skipped.
    assert!(
        plan.summary
            .contains("did not answer and were not read (down)"),
        "{}",
        plan.summary
    );

    // Keeping the dead candidate in the narrowing makes the identity check refuse.
    let Err(error) = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-matrix".to_owned(),
            hosts: Some("h1,down".to_owned()),
            plan: Some(true),
            plan_token: None,
        }))
        .await
    else {
        panic!("a narrowing that keeps the dead host must refuse");
    };
    let data = error.data.as_ref().expect("structured error data");
    assert_eq!(data["code"], "unreachable", "{data}");

    // Without narrowing, the identity check returns the direct transport
    // failure rather than the aggregate retained-job read error.
    let Err(error) = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-matrix".to_owned(),
            hosts: None,
            plan: Some(true),
            plan_token: None,
        }))
        .await
    else {
        panic!("an unnarrowed resume with a dead host must refuse");
    };
    assert_eq!(error.code, ErrorCode::INTERNAL_ERROR);
    let data = error.data.as_ref().expect("structured error data");
    assert_eq!(data["code"], "unreachable", "{data}");
    assert_eq!(data["host"], "down", "{data}");
    assert!(data.get("hosts").is_none(), "{data}");
    assert_eq!(data["retryable"], true, "{data}");
    assert!(
        error.message.contains("synthetic unreachable host"),
        "{error}"
    );
    let _ = fs::remove_dir_all(base);
}

/// A matrix whose stored `on` is narrower than the inventory.
const CONFINED_MANIFEST: &str = r#"
[manifest]
name = "resume-matrix"
on = "h1,h2"

[matrix]
seed = ["1", "2"]

[job]
command = ["true"]
slots_per_job = 1
"#;

/// `hosts` intersects the stored `on` and never widens it. Without
/// `hosts` the candidates are the stored set, not the inventory; a `hosts`
/// inside it narrows the candidates; one outside it is refused, where it
/// used to replace the stored `on` and place entirely outside it.
#[tokio::test]
async fn matrix_resume_hosts_intersect_the_stored_on_and_never_widen_it() {
    let base = scratch("resume-matrix-intersect");
    let deck = coordinated_resume_deck(&base, ResumeTransport::new(&[]), &["h1", "h2", "h3"]);
    // Stored everywhere, so each narrowed search finds it: without a token
    // authority the search follows `hosts`.
    for host in ["h1", "h2", "h3"] {
        write_named_manifest(&base, host, "resume-matrix", CONFINED_MANIFEST);
    }
    let run_id = register_resume_run(
        &deck,
        "resume-matrix",
        ManifestKind::Matrix,
        CONFINED_MANIFEST,
        matrix_members(&[None, None]),
        &[],
    )
    .await;
    let plan_hosts = |answer: Gated<ResumeAnswer>| {
        let Gated::Plan(plan) = answer else {
            panic!("a plan-only resume answers with a plan");
        };
        plan.hosts
    };

    let unnarrowed = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-matrix".to_owned(),
            hosts: None,
            plan: Some(true),
            plan_token: None,
        }))
        .await
        .unwrap();
    assert_eq!(plan_hosts(unnarrowed.0), vec!["h1", "h2"]);

    let narrowed = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-matrix".to_owned(),
            hosts: Some("h2,h3".to_owned()),
            plan: Some(true),
            plan_token: None,
        }))
        .await
        .unwrap();
    assert_eq!(plan_hosts(narrowed.0), vec!["h2"]);

    let Err(error) = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-matrix".to_owned(),
            hosts: Some("h3".to_owned()),
            plan: Some(true),
            plan_token: None,
        }))
        .await
    else {
        panic!("a narrowing outside the stored `on` must refuse");
    };
    let data = error.data.as_ref().expect("structured error data");
    assert_eq!(data["code"], "matched_nothing", "{data}");
    // Not known, so not sent.
    assert!(data.get("retryable").is_none(), "{data}");
    assert!(error.message.contains("h3"), "{error}");
    let _ = fs::remove_dir_all(base);
}

/// A plan made with an explicit `hosts` is confirmed by the same
/// call carrying its token. The narrowing binds the approved candidates,
/// so the confirmation must rebuild exactly the payload the plan bound.
#[tokio::test]
async fn matrix_resume_narrowed_by_hosts_confirms_with_the_same_arguments() {
    let base = scratch("resume-matrix-confirm-hosts");
    let deck = coordinated_resume_deck(&base, ResumeTransport::new(&[]), &["h1", "h2", "h3"]);
    for host in ["h1", "h2", "h3"] {
        write_named_manifest(&base, host, "resume-matrix", CONFINED_MANIFEST);
    }
    let run_id = register_resume_run(
        &deck,
        "resume-matrix",
        ManifestKind::Matrix,
        CONFINED_MANIFEST,
        matrix_members(&[None, None]),
        &[],
    )
    .await;
    let args = |plan: Option<bool>, plan_token: Option<String>| super::ResumeArgs {
        run_id: Some(run_id.run_id.to_string()),
        manifest_id: "resume-matrix".to_owned(),
        hosts: Some("h2,h3".to_owned()),
        plan,
        plan_token,
    };
    let Gated::Plan(plan) = deck
        .resume(Parameters(args(Some(true), None)))
        .await
        .unwrap()
        .0
    else {
        panic!("a plan-only resume answers with a plan");
    };
    assert_eq!(plan.hosts, vec!["h2".to_owned()], "{}", plan.summary);
    assert_eq!(plan.run_id.as_deref(), Some(run_id.run_id.as_str()));

    let answer = deck
        .resume(Parameters(args(None, Some(plan.plan_token))))
        .await
        .unwrap_or_else(|error| panic!("the same arguments must confirm: {error}"));
    let Gated::Done(ResumeAnswer::Placed(placed)) = answer.0 else {
        panic!("a confirmed resume places");
    };
    assert_eq!(placed.remaining, 2);
    assert_eq!(placed.run_id, run_id.run_id.as_str());
    let _ = fs::remove_dir_all(base);
}

#[tokio::test]
async fn matrix_resume_plan_surfaces_liveness_without_binding_it() {
    let base = ScratchRoot::new("resume-matrix-liveness-plan");
    let transport = ResumeTransport::new(&[]);
    let observed = transport.clone();
    let deck = coordinated_resume_deck(&base, transport, &["h1"]);
    write_named_manifest(&base, "h1", "resume-matrix", MATRIX_MANIFEST);
    let run_id = register_resume_run(
        &deck,
        "resume-matrix",
        ManifestKind::Matrix,
        MATRIX_MANIFEST,
        matrix_members(&[Some("h1"), None]),
        &[("matrix:0", "h1")],
    )
    .await;
    let job_id = write_coordinated_matrix_job(&base, "h1", "1", 0, &run_id);
    observed.set_synthetic_job_id(&job_id);
    observed.set_synthetic_poll(true);
    observed.set_uncertain_poll(true);

    let answer = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-matrix".to_owned(),
            hosts: None,
            plan: Some(true),
            plan_token: None,
        }))
        .await
        .expect("a resume plan with one retained job should answer");
    let Gated::Plan(plan) = answer.0 else {
        panic!("a plan-only resume answers with a plan");
    };
    assert_eq!(plan.liveness_errors.len(), 1, "{}", plan.summary);
    assert_eq!(plan.run_id.as_deref(), Some(run_id.run_id.as_str()));
    assert_eq!(plan.liveness_errors[0].host, "h1");
    assert_eq!(plan.liveness_errors[0].job_id, job_id);
    assert_eq!(
        plan.liveness_errors[0].liveness_error,
        "process_group_liveness_unknown"
    );
    assert!(
        plan.summary
            .contains("Liveness uncertain for retained job(s):"),
        "{}",
        plan.summary
    );
    assert!(
        plan.summary
            .contains(&format!("{job_id} on h1: process_group_liveness_unknown")),
        "{}",
        plan.summary
    );
    assert_eq!(plan.jobs.len(), 1, "{}", plan.summary);
    assert_eq!(plan.jobs[0].axes["seed"], "2", "{}", plan.summary);
    let serde_json::Value::Array(command) =
        serde_json::to_value(&plan.jobs[0].command).expect("matrix command preview serializes")
    else {
        panic!("matrix resume preview should preserve argv form");
    };
    assert_eq!(command[0], "true", "{}", plan.summary);
    let plan_json = serde_json::to_string(&plan).unwrap();
    assert!(!plan_json.contains("/private"), "{plan_json}");
    assert!(!plan_json.contains("SECRET"), "{plan_json}");

    // The next read is definite and therefore has a different public
    // summary. The same token must still confirm: liveness is diagnostic
    // output, never part of the approval binding or payload.
    observed.set_uncertain_poll(false);
    let confirmed = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-matrix".to_owned(),
            hosts: None,
            plan: None,
            plan_token: Some(plan.plan_token),
        }))
        .await
        .expect("volatile liveness diagnostics must not invalidate approval");
    let Gated::Done(ResumeAnswer::Placed(placed)) = confirmed.0 else {
        panic!("confirmed resume should place the remaining point");
    };
    assert_eq!(placed.already_placed, 1);
    assert_eq!(placed.run_id, run_id.run_id.as_str());
}

/// A finished job whose own `on` names a host no longer in the
/// inventory does not fail a resume plan. Core reads past it; the MCP
/// approval pool resolved every planned job's `on` strictly, so the plan
/// failed with a host-set error although nothing needed that host.
#[tokio::test]
async fn matrix_resume_plan_survives_a_finished_job_whose_on_names_a_removed_host() {
    let base = scratch("resume-matrix-removed-on");
    let deck = coordinated_resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
    let snapshot = "[manifest]\nname = \"resume-matrix\"\non = \"h1\"\n\n[matrix]\nseed = [\"1\"]\n\n\
             [job]\ncommand = [\"true\"]\non = \"gone\"\nslots_per_job = 1\n";
    write_named_manifest(&base, "h1", "resume-matrix", snapshot);
    let run_id = register_resume_run(
        &deck,
        "resume-matrix",
        ManifestKind::Matrix,
        snapshot,
        matrix_members(&[Some("h1")]),
        &[("matrix:0", "h1")],
    )
    .await;
    let id = token::stable_job_id(run_id.run_id.as_str(), "matrix:0", run_id.created_at_ms);
    let path = resume_root(&base, "h1").join(format!("jobs/{id}"));
    fs::create_dir_all(&path).unwrap();
    fs::write(path.join("status"), "exited:0\n").unwrap();
    fs::write(path.join("manifest"), "resume-matrix\n").unwrap();
    let meta = JobMeta {
        run_id: Some(run_id.run_id.clone()),
        schema: JOB_META_V2_SCHEMA.to_owned(),
        job_id: id,
        manifest_id: Some("resume-matrix".to_owned()),
        gang_id: None,
        rank: None,
        tag: None,
        host: "h1".to_owned(),
        owner: "test".to_owned(),
        submitted_at: "2026-09-08T00:00:00Z".to_owned(),
        slots: Vec::new(),
        log_cap_bytes: 1024,
        axes: iter::once(("seed".to_owned(), "1".to_owned())).collect(),
        workflow: None,
        workflow_stage: None,
        workflow_external_work: None,
    };
    fs::write(path.join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();

    let answer = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-matrix".to_owned(),
            hosts: None,
            plan: Some(true),
            plan_token: None,
        }))
        .await
        .unwrap_or_else(|error| panic!("a finished job's removed host must not fail: {error}"));
    let Gated::Plan(plan) = answer.0 else {
        panic!("a plan-only resume answers with a plan");
    };
    assert_eq!(plan.hosts, vec!["h1".to_owned()], "{}", plan.summary);
    assert!(
        plan.summary.contains("0 of 1 job(s) left"),
        "{}",
        plan.summary
    );
    let _ = fs::remove_dir_all(base);
}

/// A stored manifest not found while a host did not answer is
/// `unreachable`, not "no stored manifest".
#[tokio::test]
async fn resume_of_a_manifest_not_found_while_a_host_was_down_is_unreachable() {
    let base = scratch("resume-missing-unreachable");
    let deck = coordinated_resume_deck(&base, ResumeTransport::new(&["down"]), &["h1", "down"]);
    let members = (0..2)
        .map(|rank| SubmissionMember {
            id: format!("gang-rank:{rank}"),
            ordinal: rank,
            host: Some("down".to_owned()),
            local_rank: rank,
            slots: 1,
        })
        .collect();
    let run_id = register_resume_run(
        &deck,
        "resume-gang",
        ManifestKind::Gang,
        GANG_MANIFEST,
        members,
        &[("gang-rank:0", "down"), ("gang-rank:1", "down")],
    )
    .await;
    let Err(error) = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-gang".to_owned(),
            hosts: Some("@all".to_owned()),
            plan: None,
            plan_token: None,
        }))
        .await
    else {
        panic!("a manifest that may be on the unanswered host is not a resume");
    };
    assert_unreachable(&error, &["down"]);
    let _ = fs::remove_dir_all(base);
}

/// A gang resume whose rank read could not ask every host names
/// every one of them as `unreachable`. The strict read stopped at the first
/// failure and named only that host.
#[tokio::test]
async fn gang_resume_with_unanswered_rank_hosts_names_every_one() {
    let base = scratch("resume-gang-unreachable");
    let deck = coordinated_resume_deck(
        &base,
        ResumeTransport::new(&["down1", "down2"]),
        &["h1", "down1", "down2"],
    );
    write_manifest(&base, "h1");
    let members = vec![
        SubmissionMember {
            id: "gang-rank:0".to_owned(),
            ordinal: 0,
            host: Some("h1".to_owned()),
            local_rank: 0,
            slots: 1,
        },
        SubmissionMember {
            id: "gang-rank:1".to_owned(),
            ordinal: 1,
            host: Some("down1".to_owned()),
            local_rank: 0,
            slots: 1,
        },
    ];
    let run_id = register_resume_run(
        &deck,
        "resume-gang",
        ManifestKind::Gang,
        GANG_MANIFEST,
        members,
        &[("gang-rank:0", "h1"), ("gang-rank:1", "down1")],
    )
    .await;
    write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 0,
            host: "h1",
            manifest_id: "resume-gang",
            gang_id: "resume-gang",
            world_size: 2,
        },
        &run_id,
    );
    for hosts in [None, Some("@all".to_owned())] {
        let Err(error) = deck
            .resume(Parameters(super::ResumeArgs {
                run_id: Some(run_id.run_id.to_string()),
                manifest_id: "resume-gang".to_owned(),
                hosts,
                plan: None,
                plan_token: None,
            }))
            .await
        else {
            panic!("unanswered hosts inside the selection must refuse");
        };
        assert_unreachable(&error, &["down1", "down2"]);
    }
    let _ = fs::remove_dir_all(base);
}

#[tokio::test]
async fn excluded_unanswered_hosts_do_not_make_a_partial_gang_complete() {
    let base = scratch("resume-gang-excluded-partial");
    let deck = coordinated_resume_deck(
        &base,
        ResumeTransport::new(&["down2", "down1"]),
        &["h1", "down2", "down1"],
    );
    write_manifest(&base, "h1");
    let members = vec![
        SubmissionMember {
            id: "gang-rank:0".to_owned(),
            ordinal: 0,
            host: Some("h1".to_owned()),
            local_rank: 0,
            slots: 1,
        },
        SubmissionMember {
            id: "gang-rank:1".to_owned(),
            ordinal: 1,
            host: Some("down1".to_owned()),
            local_rank: 0,
            slots: 1,
        },
    ];
    let run_id = register_resume_run(
        &deck,
        "resume-gang",
        ManifestKind::Gang,
        GANG_MANIFEST,
        members,
        &[("gang-rank:0", "h1"), ("gang-rank:1", "down1")],
    )
    .await;
    write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 0,
            host: "h1",
            manifest_id: "resume-gang",
            gang_id: "resume-gang",
            world_size: 2,
        },
        &run_id,
    );
    let Err(error) = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-gang".to_owned(),
            hosts: Some("h1".to_owned()),
            plan: None,
            plan_token: None,
        }))
        .await
    else {
        panic!("missing original rank remains a refusal");
    };
    assert!(error.message.contains("partial gang resume is refused"));
    assert!(error.message.contains("down1, down2"));
    let data = error.data.as_ref().unwrap();
    assert_eq!(data["code"], "invalid_arguments");
    assert_eq!(
        data["unread_excluded"],
        serde_json::json!(["down1", "down2"])
    );
    let _ = fs::remove_dir_all(base);
}

#[tokio::test]
async fn gang_resume_narrowing_counts_answered_excluded_ranks() {
    let base = scratch("resume-gang-excluded-unanswered");
    let deck = coordinated_resume_deck(
        &base,
        ResumeTransport::new(&["down"]),
        &["h1", "h2", "down"],
    );
    write_manifest(&base, "h1");
    let members = vec![
        SubmissionMember {
            id: "gang-rank:0".to_owned(),
            ordinal: 0,
            host: Some("h1".to_owned()),
            local_rank: 0,
            slots: 1,
        },
        SubmissionMember {
            id: "gang-rank:1".to_owned(),
            ordinal: 1,
            host: Some("h2".to_owned()),
            local_rank: 0,
            slots: 1,
        },
    ];
    let run_id = register_resume_run(
        &deck,
        "resume-gang",
        ManifestKind::Gang,
        GANG_MANIFEST,
        members,
        &[("gang-rank:0", "h1"), ("gang-rank:1", "h2")],
    )
    .await;
    write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 0,
            host: "h1",
            manifest_id: "resume-gang",
            gang_id: "resume-gang",
            world_size: 2,
        },
        &run_id,
    );
    write_coordinated_rank_for(
        &base,
        "h2",
        CoordinatedRankFixture {
            rank: 1,
            host: "h2",
            manifest_id: "resume-gang",
            gang_id: "resume-gang",
            world_size: 2,
        },
        &run_id,
    );
    let answer = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-gang".to_owned(),
            hosts: Some("h1".to_owned()),
            plan: Some(true),
            plan_token: None,
        }))
        .await
        .expect("excluded unanswered host does not hide the two observed ranks");
    let Gated::Done(ResumeAnswer::Preview(preview)) = answer.0 else {
        panic!("complete gang is an observed preview, not a new placement");
    };
    assert_eq!(preview.already_placed, 2);
    assert_eq!(preview.remaining, 0);
    assert_eq!(preview.placed_now, 0);
    assert_eq!(preview.unread_excluded, ["down"]);
    let _ = fs::remove_dir_all(base);
}

/// A gang resume over a rank record whose metadata does not parse refuses
/// with the record's host, id and directory, not as a host that is down.
#[tokio::test]
async fn gang_resume_over_an_unreadable_record_names_the_directory() {
    let base = scratch("resume-gang-unreadable");
    let deck = coordinated_resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
    write_manifest(&base, "h1");
    let members = (0..2)
        .map(|rank| SubmissionMember {
            id: format!("gang-rank:{rank}"),
            ordinal: rank,
            host: Some("h1".to_owned()),
            local_rank: rank,
            slots: 1,
        })
        .collect();
    let run_id = register_resume_run(
        &deck,
        "resume-gang",
        ManifestKind::Gang,
        GANG_MANIFEST,
        members,
        &[("gang-rank:0", "h1"), ("gang-rank:1", "h1")],
    )
    .await;
    let id = write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 0,
            host: "h1",
            manifest_id: "resume-gang",
            gang_id: "resume-gang",
            world_size: 2,
        },
        &run_id,
    );
    write_coordinated_rank_for(
        &base,
        "h1",
        CoordinatedRankFixture {
            rank: 1,
            host: "h1",
            manifest_id: "resume-gang",
            gang_id: "resume-gang",
            world_size: 2,
        },
        &run_id,
    );
    let dir = resume_root(&base, "h1").join(format!("jobs/{id}"));
    fs::write(dir.join("meta.json"), "{ not json").unwrap();
    let Err(error) = deck
        .resume(Parameters(super::ResumeArgs {
            run_id: Some(run_id.run_id.to_string()),
            manifest_id: "resume-gang".to_owned(),
            hosts: Some("h1".to_owned()),
            plan: None,
            plan_token: None,
        }))
        .await
    else {
        panic!("an unreadable rank record must refuse the resume");
    };
    let data = error.data.as_ref().expect("structured error data");
    assert_eq!(data["code"], "internal", "{data}");
    assert_eq!(data["retryable"], false, "{data}");
    assert_eq!(data["host"], "h1", "{data}");
    assert_eq!(data["records"][0]["job_id"], id.as_str(), "{data}");
    assert_eq!(
        data["records"][0]["path"],
        dir.to_string_lossy().as_ref(),
        "{data}"
    );
    assert!(error.message.contains("meta.json"), "{error}");
    let _ = fs::remove_dir_all(base);
}

/// A job still launching on `host`: no process group recorded yet, so a
/// poll counts it as live and a cancel has nothing definite to signal.
fn write_launching(base: &Path, host: &str, manifest: &str, gang: Option<&str>) {
    let id = JobId::parse("sd-01JTESTTESTTESTTESTTESTTAB").unwrap();
    let path = resume_root(base, host).join(format!("jobs/{id}"));
    fs::create_dir_all(&path).unwrap();
    fs::write(path.join("status"), "launching\n").unwrap();
    // What a poll reads the selector from, as a launch writes them.
    fs::write(path.join("manifest"), format!("{manifest}\n")).unwrap();
    fs::write(path.join("gang"), format!("{}\n", gang.unwrap_or(""))).unwrap();
    let active = resume_root(base, host).join("active");
    fs::create_dir_all(&active).unwrap();
    fs::write(active.join(id.as_str()), "").unwrap();
    let meta = JobMeta {
        run_id: None,
        schema: contract::SCHEMA.to_owned(),
        job_id: id,
        manifest_id: Some(manifest.to_owned()),
        gang_id: gang.map(str::to_owned),
        rank: gang.map(|_| 0),
        tag: None,
        host: host.to_owned(),
        owner: "test".to_owned(),
        submitted_at: "2026-09-08T00:00:00Z".to_owned(),
        slots: Vec::new(),
        log_cap_bytes: 1024,
        axes: BTreeMap::new(),
        workflow: None,
        workflow_stage: None,
        workflow_external_work: None,
    };
    fs::write(path.join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
}

/// A gang listing says which hosts it could not read, so a short
/// rank list is not taken for the whole gang.
#[tokio::test]
async fn job_status_for_a_gang_counts_the_hosts_it_could_not_read() {
    let base = scratch("status-gang-unreachable");
    let deck = resume_deck(&base, ResumeTransport::new(&["down"]), &["h1", "down"]);
    write_launching(&base, "h1", "resume-gang", Some("stored-gang"));
    let gang = deck
        .job_status(Parameters(super::JobStatusArgs {
            job_id: None,
            manifest_id: None,
            gang_id: Some("stored-gang".to_owned()),
            hosts: Some("@all".to_owned()),
        }))
        .await
        .unwrap()
        .0;
    let json = serde_json::to_value(&gang).unwrap();
    assert_eq!(json["gang_id"], "stored-gang", "{json}");
    assert_eq!(json["ranks"].as_array().unwrap().len(), 1, "{json}");
    assert_eq!(json["unreachable"], 1, "{json}");
    assert_eq!(
        json["unreachable_hosts"],
        serde_json::json!(["down"]),
        "{json}"
    );

    // Every host read: the count is still there, the list is not.
    let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
    let gang = deck
        .job_status(Parameters(super::JobStatusArgs {
            job_id: None,
            manifest_id: None,
            gang_id: Some("stored-gang".to_owned()),
            hosts: Some("@all".to_owned()),
        }))
        .await
        .unwrap()
        .0;
    let json = serde_json::to_value(&gang).unwrap();
    assert_eq!(json["unreachable"], 0, "{json}");
    assert!(json.get("unreachable_hosts").is_none(), "{json}");
    let _ = fs::remove_dir_all(base);
}

/// The poll writer and parser trim surrounding label whitespace. MCP
/// keeps the caller's raw gang id in its answer while matching that
/// normalized poll label, so a copied id with trailing whitespace still
/// finds the rank.
#[tokio::test]
async fn job_status_for_a_gang_matches_a_normalized_poll_label() {
    let base = scratch("status-gang-normalized-label");
    let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
    write_launching(&base, "h1", "resume-gang", Some("stored-gang"));
    let id = "sd-01JTESTTESTTESTTESTTESTTAB";
    let gang_path = resume_root(&base, "h1").join(format!("jobs/{id}/gang"));
    fs::write(gang_path, "stored-gang \n").unwrap();

    let answer = deck
        .job_status(Parameters(super::JobStatusArgs {
            job_id: None,
            manifest_id: None,
            gang_id: Some("stored-gang ".to_owned()),
            hosts: Some("@all".to_owned()),
        }))
        .await
        .unwrap()
        .0;
    let json = serde_json::to_value(&answer).unwrap();
    assert_eq!(json["gang_id"], "stored-gang ", "{json}");
    assert_eq!(json["ranks"].as_array().unwrap().len(), 1, "{json}");
    assert_eq!(json["ranks"][0]["job_id"], id, "{json}");
    let _ = fs::remove_dir_all(base);
}

/// A partial cancel's plan names the host it could not ask, in the
/// sentence approved and in the payload the token is bound to — so the
/// token does not confirm a cancel over a different set of unanswered
/// hosts.
#[tokio::test]
async fn a_partial_cancel_plan_binds_and_names_the_unanswered_host() {
    let base = scratch("cancel-plan-partial");
    write_launching(&base, "h1", "resume-matrix", None);
    let plan_args = || {
        let mut args = cancel_args("resume-matrix");
        args.plan = Some(true);
        args
    };
    let confirm = |token: String| {
        let mut args = cancel_args("resume-matrix");
        args.plan_token = Some(token);
        args
    };

    let deck = resume_deck(&base, ResumeTransport::new(&["down"]), &["h1", "down"]);
    let super::answers::Gated::Plan(plan) =
        deck.job_cancel(Parameters(plan_args())).await.unwrap().0
    else {
        panic!("a plan request answers with a plan");
    };
    assert!(plan.summary.contains("down"), "{}", plan.summary);
    assert_eq!(plan.hosts, vec!["h1".to_owned()], "{plan:?}");

    // The host came back: the fleet the approval described is gone, and
    // the token was bound to the unanswered list, so it is refused.
    let back = resume_deck(&base, ResumeTransport::new(&[]), &["h1", "down"]);
    let refused = back.job_cancel(Parameters(confirm(plan.plan_token))).await;
    assert!(
        refused.is_err(),
        "a token bound to an unanswered host confirmed a call that had none"
    );

    // Unchanged fleet: the same plan confirms.
    let super::answers::Gated::Plan(plan) =
        deck.job_cancel(Parameters(plan_args())).await.unwrap().0
    else {
        panic!("a plan request answers with a plan");
    };
    let done = deck
        .job_cancel(Parameters(confirm(plan.plan_token)))
        .await
        .unwrap()
        .0;
    assert!(matches!(done, super::answers::Gated::Done(_)));
    let _ = fs::remove_dir_all(base);
}

/// The partial cancel itself stops what it reached and says which
/// host it could not ask; and a target that did not definitely stop is
/// not `ok`, as the command line's row and exit code already say.
#[tokio::test]
async fn a_partial_cancel_is_not_ok_and_counts_what_did_not_stop() {
    let base = scratch("cancel-partial");
    let deck = resume_deck(&base, ResumeTransport::new(&["down"]), &["h1", "down"]);
    write_launching(&base, "h1", "resume-matrix", None);
    let answer = deck
        .job_cancel(Parameters(cancel_args("resume-matrix")))
        .await
        .unwrap()
        .0;
    let json = serde_json::to_value(&answer).unwrap();
    assert_eq!(json["ok"], false, "{json}");
    assert_eq!(json["cancelled"].as_array().unwrap().len(), 1, "{json}");
    assert_eq!(json["unreachable"][0]["host"], "down", "{json}");
    assert_eq!(json["summary"]["unreachable"], 1, "{json}");

    // The same job with every host answering: a job that recorded no
    // process group was not signalled, so the answer is still not `ok`.
    let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
    let answer = deck
        .job_cancel(Parameters(cancel_args("resume-matrix")))
        .await
        .unwrap()
        .0;
    let json = serde_json::to_value(&answer).unwrap();
    let row = &json["cancelled"][0];
    assert_ne!(row["outcome"], "Terminated", "{json}");
    assert_eq!(row["stopped"], false, "{json}");
    assert_eq!(json["ok"], false, "{json}");
    assert_eq!(json["summary"]["not_stopped"], 1, "{json}");
    assert!(json.get("unreachable").is_none(), "{json}");
    let _ = fs::remove_dir_all(base);
}

/// A structured result whose serialized size is exactly `bytes`, padded
/// through its text block.
fn result_of_size(bytes: usize) -> CallToolResult {
    let mut result = CallToolResult::structured(serde_json::json!({"ok": true}));
    result.content = vec![ContentBlock::text(String::new())];
    let padding = bytes - super::serialized_len(&result);
    result.content = vec![ContentBlock::text("X".repeat(padding))];
    assert_eq!(super::serialized_len(&result), bytes);
    result
}

/// The text block repeats the answer up to the budget and not one byte
/// past it, and the structured content is never touched.
#[test]
fn an_answer_over_the_budget_keeps_its_structure_and_names_it_in_the_text() {
    let budget = super::ANSWER_BUDGET_BYTES;
    let Ok(CallToolResponse::Complete(kept)) =
        super::coded_tool_result(Ok(result_of_size(budget).into()))
    else {
        panic!("a tool result stays one");
    };
    assert_eq!(super::serialized_len(&kept), budget, "at the budget");

    let Ok(CallToolResponse::Complete(shortened)) =
        super::coded_tool_result(Ok(result_of_size(budget + 1).into()))
    else {
        panic!("a tool result stays one");
    };
    assert_eq!(
        shortened.structured_content,
        Some(serde_json::json!({"ok": true}))
    );
    assert_eq!(shortened.content.len(), 1);
    let notice: Value =
        serde_json::from_str(&shortened.content[0].as_text().unwrap().text).unwrap();
    assert_eq!(
        notice,
        serde_json::json!({
            "notice": "text_omitted",
            "read": "structuredContent",
            "result_bytes": budget + 1,
            "limit_bytes": budget,
        })
    );
}

/// A refusal has only its text, so no size takes that away.
#[test]
fn a_result_without_structure_keeps_its_text_at_any_size() {
    let text = "Y".repeat(super::ANSWER_BUDGET_BYTES + 1);
    let Ok(CallToolResponse::Complete(result)) = super::coded_tool_result(Ok(
        CallToolResult::error(vec![ContentBlock::text(text.clone())]).into(),
    )) else {
        panic!("a tool result stays one");
    };
    assert_eq!(result.content[0].as_text().unwrap().text, text);
}

fn unknown_gang_watch(control_id: &str) -> watch::WatchStartRequest {
    watch::WatchStartRequest {
        control_id: control_id.to_owned(),
        kind: watch::WatchKind::Gang,
        profile: None,
        gang_id: Some("never-stored".to_owned()),
        run_id: None,
        hosts: Some("@all".to_owned()),
        grace_secs: Some(1),
        interval_secs: Some(1),
        on_worker_exit: None,
        plan: true,
        plan_token: None,
        snapshot: None,
    }
}

/// A gang nobody stored cannot be watched: with or without a run authority
/// the answer is `not_found` by the gang's name, after the hosts were read,
/// and no plan is minted for it.
#[tokio::test]
async fn a_gang_watch_for_a_gang_nobody_stored_is_not_found() {
    let base = scratch("watch-unknown-gang");
    let legacy = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
    let Err(error) = watch::start(&legacy, unknown_gang_watch("legacy-gang-watch-0001")).await
    else {
        panic!("a watch started for a gang no host stores");
    };
    assert_eq!(error.code, contract::ErrorCode::NotFound, "{error:?}");
    assert_eq!(
        error.message,
        "no stored gang manifest \"never-stored\" on the requested hosts"
    );
    let _ = fs::remove_dir_all(&base);

    let base = scratch("watch-unknown-gang-authority");
    let transport = ResumeTransport::new(&[]);
    let calls = Arc::clone(&transport.calls);
    let coordinated = coordinated_resume_deck(&base, transport, &["h1"]);
    let Err(error) = watch::start(
        &coordinated,
        unknown_gang_watch("authority-gang-watch-0001"),
    )
    .await
    else {
        panic!("a watch started for a gang the authority does not know");
    };
    assert_eq!(error.code, contract::ErrorCode::NotFound, "{error:?}");
    assert_eq!(
        error.message,
        "no stored gang manifest \"never-stored\" on the requested hosts"
    );
    assert!(
        !calls.lock().unwrap().is_empty(),
        "the refusal came before the authority was read"
    );
    let _ = fs::remove_dir_all(base);
}

#[tokio::test]
async fn stdio_accepts_json_rpc_message_above_16_mib() {
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
    use tokio::sync::oneshot;

    let base = scratch("stdio-over-16mib");
    let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
    let (mut client_to_server, server_read) = tokio_io::duplex(1 << 20);
    let (server_write, server_to_client) = tokio_io::duplex(1 << 20);
    let (_shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serving = tokio::spawn(async move {
        super::serve_stdio_with_io(deck, server_read, server_write, async move {
            let _ = shutdown_rx.await;
        })
        .await
        .map_err(|e| e.to_string())
    });

    let mut reader = BufReader::new(server_to_client);
    client_to_server
        .write_all(
            br#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}"#,
        )
        .await
        .unwrap();
    client_to_server.write_all(b"\n").await.unwrap();
    client_to_server.flush().await.unwrap();
    let mut init_line = String::new();
    time::timeout(Duration::from_secs(5), reader.read_line(&mut init_line))
        .await
        .unwrap()
        .unwrap();
    assert!(init_line.contains("\"result\""), "{init_line}");

    client_to_server
        .write_all(br#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#)
        .await
        .unwrap();
    client_to_server.write_all(b"\n").await.unwrap();

    let pad = "a".repeat(17 * 1024 * 1024);
    let big_ping = format!(
        "{{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"ping\",\"params\":{{\"_meta\":{{\"pad\":\"{pad}\"}}}}}}\n"
    );
    let writer = tokio::spawn(async move {
        client_to_server
            .write_all(big_ping.as_bytes())
            .await
            .unwrap();
        client_to_server.flush().await.unwrap();
        client_to_server
    });
    let mut ping_line = String::new();
    time::timeout(Duration::from_secs(15), reader.read_line(&mut ping_line))
        .await
        .expect("server must respond to >16 MiB message instead of dropping it")
        .unwrap();
    let ping_reply: Value = serde_json::from_str(&ping_line).unwrap();
    assert_eq!(ping_reply["id"], 2, "{ping_reply}");
    assert!(ping_reply["result"].is_object(), "{ping_reply}");
    assert!(ping_reply.get("error").is_none(), "{ping_reply}");

    let client_to_server = writer.await.unwrap();
    drop(client_to_server);
    drop(reader);
    time::timeout(Duration::from_secs(5), serving)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let _ = fs::remove_dir_all(base);
}

#[tokio::test]
async fn stdio_shutdown_completes_when_stdout_writer_is_permanently_stalled() {
    use std::io;
    use std::pin::Pin;
    use std::sync::atomic::AtomicBool;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncWrite, AsyncWriteExt as _};
    use tokio::sync::{Notify, oneshot};

    struct StallAfterInit {
        saw_newline: bool,
        stalled: Arc<AtomicBool>,
        stalled_notify: Arc<Notify>,
    }

    impl AsyncWrite for StallAfterInit {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            if self.saw_newline {
                self.stalled.store(true, Ordering::Release);
                self.stalled_notify.notify_waiters();
                return Poll::Pending;
            }
            if buf.contains(&b'\n') {
                self.saw_newline = true;
            }
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    let base = scratch("stdio-stalled-stdout");
    let deck = resume_deck(&base, ResumeTransport::new(&[]), &["h1"]);
    let (mut client_to_server, server_read) = tokio_io::duplex(1 << 16);
    let stalled = Arc::new(AtomicBool::new(false));
    let stalled_notify = Arc::new(Notify::new());
    let writer = StallAfterInit {
        saw_newline: false,
        stalled: Arc::clone(&stalled),
        stalled_notify: Arc::clone(&stalled_notify),
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let serving = tokio::spawn(async move {
        super::serve_stdio_with_io(deck, server_read, writer, async move {
            let _ = shutdown_rx.await;
        })
        .await
        .map_err(|e| e.to_string())
    });

    client_to_server
        .write_all(
            br#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}
{"jsonrpc":"2.0","method":"notifications/initialized"}
{"jsonrpc":"2.0","id":2,"method":"ping"}
"#,
        )
        .await
        .unwrap();
    client_to_server.flush().await.unwrap();

    time::timeout(Duration::from_secs(5), async {
        while !stalled.load(Ordering::Acquire) {
            stalled_notify.notified().await;
        }
    })
    .await
    .expect("writer should reach stalled state on second response");

    let _ = shutdown_tx.send(());
    let outcome = time::timeout(Duration::from_secs(1), serving)
        .await
        .expect("serve_stdio_with_io must wake stalled stdout promptly before STDIO_SHUTDOWN_WAIT")
        .unwrap();
    assert!(outcome.is_ok(), "{outcome:?}");
    let _ = fs::remove_dir_all(base);
}
