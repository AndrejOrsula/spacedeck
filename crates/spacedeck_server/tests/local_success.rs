//! Successful server operations over a real local target.
//!
//! The transport is local, but the target payloads, capability probe, job
//! state, logs, leases and watch runner are real. Every client-side store and
//! the target state root live below this fixture's private directory.

#![cfg(all(feature = "http", feature = "mcp-http", target_os = "linux"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]
#![allow(clippy::too_many_lines)]

use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt as _;
use rmcp::ServiceExt as _;
use rmcp::model::{
    CallToolRequestParams, ClientCapabilities, ClientConfig, Implementation, ProtocolVersion,
};
use spacedeck::HostTransport;
use spacedeck::Inventory;
use spacedeck::audit::AuditLog;
use spacedeck::plan::PlanStore;
use spacedeck::ring::Ring;
use spacedeck::ssh::{SshConfigFile, SshTransport};
use spacedeck::token::TokenAuthority;
use spacedeck::usage::UsageCounter;
use spacedeck_server::Spacedeck;
use tower::ServiceExt as _;

const API_TOKEN: &str = "x2-local-success-token";
// Generous bounds: they only catch hangs, and on a loaded shared host a
// tight one turns scheduling delay into a failure.
const EXERCISE_TIMEOUT: Duration = Duration::from_secs(300);
const OP_TIMEOUT: Duration = Duration::from_secs(60);
/// How long the cancel and gang payloads live unless a test stops them first.
/// Every test that starts one stops it, so this bounds only the cleanup wait
/// after a failure; it must outlast the operations a test runs while the
/// payload is expected to be alive.
const PAYLOAD_LIFETIME: Duration = Duration::from_secs(30);
static FIXTURE_SERIAL: AtomicU64 = AtomicU64::new(0);

struct Fixture {
    deck: Spacedeck,
    root: PathBuf,
    target_state_root: PathBuf,
    source_root: PathBuf,
    target_data_root: PathBuf,
    pull_root: PathBuf,
    tmux_root: PathBuf,
    tmux_socket: PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-x2-local-success-{}-{name}-{serial}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("fixture root");
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
            .expect("restrict fixture root");
        let target_root = root.join("target-state");
        let source_root = root.join("source");
        let target_data_root = root.join("target-data");
        let pull_root = root.join("pull");
        let bin = root.join("bin");
        // AF_UNIX paths cap at 108 bytes. The isolated child TMPDIR is
        // intentionally nested, so own a short, mode-0700 socket directory
        // under /tmp and remove that directory with the fixture.
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos());
        let tmux_root = PathBuf::from(format!(
            "/tmp/.sd-x2-{}-{serial}-{stamp}",
            std::process::id()
        ));
        let mut tmux_builder = std::fs::DirBuilder::new();
        tmux_builder.mode(0o700);
        tmux_builder
            .create(&tmux_root)
            .expect("served tmux socket directory");
        let tmux_socket = tmux_root.join("tmux.sock");
        std::fs::create_dir_all(&target_root).expect("target state root");
        std::fs::set_permissions(&target_root, std::fs::Permissions::from_mode(0o700))
            .expect("restrict target state root");
        for directory in [&source_root, &target_data_root, &pull_root, &bin] {
            std::fs::create_dir_all(directory).expect("transfer fixture directory");
            std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700))
                .expect("restrict transfer fixture directory");
        }
        std::fs::write(source_root.join("payload.txt"), b"served-sync-payload\n")
            .expect("served sync source");
        std::fs::write(source_root.join("copy.txt"), b"served-copy-payload\n")
            .expect("served copy source");
        write_executable(
            &bin.join("tmux"),
            &format!(
                "#!/bin/sh\nexec /usr/bin/tmux -S {} \"$@\"\n",
                shell_quote(&tmux_socket)
            ),
        );
        write_executable(&bin.join("nvidia-smi"), "#!/bin/sh\nexit 127\n");
        write_executable(&bin.join("rocm-smi"), "#!/bin/sh\nexit 127\n");
        write_executable(&bin.join("xpu-smi"), "#!/bin/sh\nexit 127\n");
        write_executable(&bin.join("zellij"), "#!/bin/sh\nexit 127\n");
        write_executable(&bin.join("ssh"), "#!/bin/sh\nexit 97\n");
        let machine_id = local_machine_id();
        // The production derivation, so the fixture's root is the one a job
        // on this machine actually writes.
        let target_state_root = PathBuf::from(
            spacedeck::job::StateRoot::under(&target_root.to_string_lossy(), &machine_id).path(),
        );
        let target_path = format!("{}:/usr/bin:/bin", bin.display());

        // `telemetry_timeout` bounds each host's read in a job lookup; the
        // production 2 s gave up on the local target at load averages near
        // 100 (`MCP job_status failed: ... did not finish within its 2000 ms
        // deadline`). Generous for the reason the bounds above are, and still
        // well inside `OP_TIMEOUT`.
        let config_text = format!(
            "[defaults]\nmax_concurrent = 2\nconnect_timeout = \"2s\"\nhandshake_timeout = \"2s\"\ntelemetry_timeout = \"20s\"\nsampler_ttl = \"1s\"\nring_samples = 16\njob_retention_days = 7\n\n[limits]\nmax_hosts_per_op = 4\nmax_jobs_per_manifest = 16\nmax_running_per_manifest = 16\nmax_tenants = 4\nautoconfirm_max_hosts = 2\nmax_watch_operations = 4\n\n[hosts.target]\nlocal = true\npeer_addr = \"127.0.0.1\"\npath = {:?}\nstate_root = {:?}\nslots = 1\n\n[groups]\nwork = [\"target\"]\n\n[sync.push-local]\ndirection = \"push\"\nsources = [{:?}]\nto = \"target:{}/pushed/\"\nmkpath = true\n\n[sync.pull-local]\ndirection = \"pull\"\nfrom = \"target:{}/pushed/\"\ninto = {:?}\nverify = [\"/bin/sh\", \"-c\", \"printf served-sync-verified > served-sync-verify.txt\"]\n",
            target_path,
            target_root.display().to_string(),
            format!("{}/", source_root.display()),
            target_data_root.display(),
            target_data_root.display(),
            format!("{}/{{host}}/", pull_root.display()),
        );
        let (mut config, inventory) = Inventory::from_toml(&config_text).expect("fixture config");
        config.token_authority = Some(
            TokenAuthority::new("target", machine_id, format!("x2-{name}-{serial}"))
                .expect("fixture token authority"),
        );

        let user = std::env::var("USER").unwrap_or_else(|_| "spacedeck-fixture".to_owned());
        let transport = HostTransport::from_ssh(SshTransport::new(SshConfigFile::default(), user));
        let deck = Spacedeck::new_with_transport(
            config,
            inventory,
            Arc::new(transport),
            PlanStore::at(root.join("plans")),
            Some(AuditLog::at(root.join("audit.jsonl"))),
            Some(UsageCounter::at(root.join("usage.tsv"))),
            Some(Ring::at(root.join("telemetry"), 16)),
        );
        Self {
            deck,
            root,
            target_state_root,
            source_root,
            target_data_root,
            pull_root,
            tmux_root,
            tmux_socket,
        }
    }

    async fn require_supported_jobs(&self) -> bool {
        let host = self
            .deck
            .inventory()
            .hosts()
            .iter()
            .find(|host| host.name == "target")
            .expect("target fixture host");
        let probe = tokio::time::timeout(
            OP_TIMEOUT,
            spacedeck::capability::probe(self.deck.transport(), host),
        )
        .await
        .expect("local capability probe timed out");
        match probe {
            Ok(capabilities) if capabilities.wire_command_if_supported().is_none() => {
                eprintln!(
                    "skip: local target has no recognised base64 decoder; detached payload delivery is unavailable"
                );
                false
            }
            Ok(capabilities)
                if capabilities.job_support() == spacedeck::capability::JobSupport::Supported =>
            {
                true
            }
            Ok(capabilities) => {
                eprintln!(
                    "skip: local job operations require supported detached jobs; target reports {:?}: {}",
                    capabilities.job_support(),
                    capabilities
                        .job_unsupported_reason()
                        .unwrap_or("target has degraded job capabilities")
                );
                false
            }
            Err(error) => {
                panic!("local capability probe failed: {error}");
            }
        }
    }

    async fn assert_quiescent(&self) {
        let host = self
            .deck
            .inventory()
            .hosts()
            .iter()
            .find(|host| host.name == "target")
            .expect("target fixture host");
        let client = self.deck.job_client();
        let report = tokio::time::timeout(
            OP_TIMEOUT,
            client.poll_scoped(host, &[], spacedeck::launch::PollScope::All),
        )
        .await
        .expect("target quiescence poll timed out")
        .expect("target quiescence poll");
        let active: Vec<_> = report
            .jobs
            .iter()
            .filter(|job| !job.reconcile(&report.boot_id).is_terminal())
            .map(|job| job.id.as_str().to_owned())
            .collect();
        assert!(
            active.is_empty(),
            "target still has active jobs: {active:?}"
        );
        assert!(
            !directory_has_entries(&self.target_state_root.join("active")),
            "target active index is not empty"
        );
        let slots = self.target_state_root.join("slots");
        let held_slots: Vec<_> = directory_entries(&slots)
            .into_iter()
            .filter(|slot| directory_has_entries(slot))
            .collect();
        assert!(
            held_slots.is_empty(),
            "target still has held slots: {held_slots:?}"
        );
    }

    fn assert_store_sentinels(&self, actions: &[&str]) {
        let audit = self.root.join("audit.jsonl");
        let usage = self.root.join("usage.tsv");
        let ledger = self.root.join("ledger.jsonl");
        for path in [&audit, &usage, &ledger] {
            let metadata = std::fs::metadata(path)
                .unwrap_or_else(|error| panic!("store sentinel {}: {error}", path.display()));
            assert!(
                metadata.is_file(),
                "store sentinel is not a file: {}",
                path.display()
            );
            assert!(
                metadata.len() > 0,
                "store sentinel is empty: {}",
                path.display()
            );
        }
        let audit = std::fs::read_to_string(audit).expect("audit sentinel contents");
        for action in actions {
            assert!(
                audit.contains(&format!("\"action\":\"{action}\"")),
                "audit sentinel omitted {action}: {audit}"
            );
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = Command::new("/usr/bin/tmux")
            .env_clear()
            .env("HOME", std::env::var_os("HOME").unwrap_or_default())
            .env("TMPDIR", std::env::var_os("TMPDIR").unwrap_or_default())
            .args([
                "-S",
                self.tmux_socket.to_string_lossy().as_ref(),
                "kill-server",
            ])
            .output();
        let _ = std::fs::remove_dir_all(&self.tmux_root);
        let active = self.target_state_root.join("active");
        let active_entries = std::fs::read_dir(active)
            .ok()
            .is_some_and(|mut entries| entries.next().is_some());
        if active_entries {
            eprintln!("fixture dropped with active target jobs; payload cleanup is bounded");
        }
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn directory_entries(path: &std::path::Path) -> Vec<PathBuf> {
    match std::fs::read_dir(path) {
        Ok(entries) => entries
            .map(|entry| entry.expect("fixture state directory entry").path())
            .collect(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => panic!("read fixture state directory {}: {error}", path.display()),
    }
}

fn directory_has_entries(path: &std::path::Path) -> bool {
    !directory_entries(path).is_empty()
}

fn local_machine_id() -> String {
    for path in ["/etc/machine-id", "/var/lib/dbus/machine-id"] {
        if let Ok(value) = std::fs::read_to_string(path) {
            let value = value.trim();
            if !value.is_empty() {
                return value.to_owned();
            }
        }
    }
    std::process::Command::new("uname")
        .arg("-n")
        .output()
        .expect("target machine identity")
        .stdout
        .iter()
        .copied()
        .map(char::from)
        .collect::<String>()
        .trim()
        .to_owned()
}

async fn run_isolated_child(test_name: &str) -> bool {
    if std::env::var_os("SPACEDECK_LOCAL_SUCCESS_CHILD").is_some() {
        return false;
    }
    let root = spacedeck_test_support::scratch_root().join(format!(
        "spacedeck-x2-local-success-env-{}-{test_name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    for directory in ["home", "state", "config", "cache", "tmp"] {
        std::fs::create_dir_all(root.join(directory)).expect("isolated child directory");
        std::fs::set_permissions(root.join(directory), std::fs::Permissions::from_mode(0o700))
            .expect("restrict isolated child directory");
    }
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
        .expect("restrict isolated child root");
    let path = std::env::var_os("PATH").unwrap_or_else(|| "/usr/bin:/bin".into());
    let result_marker = root.join("child-result");
    let mut child =
        std::process::Command::new(std::env::current_exe().expect("local success test executable"))
            .args(["--exact", test_name, "--nocapture"])
            .env_clear()
            .env("SPACEDECK_LOCAL_SUCCESS_CHILD", "1")
            .env("PATH", path)
            .env("HOME", root.join("home"))
            .env("XDG_STATE_HOME", root.join("state"))
            .env("XDG_CONFIG_HOME", root.join("config"))
            .env("XDG_CACHE_HOME", root.join("cache"))
            .env("TMPDIR", root.join("tmp"))
            .env("SPACEDECK_LOCAL_SUCCESS_MARKER", &result_marker)
            .spawn()
            .expect("spawn isolated local success child");
    let deadline = Instant::now() + EXERCISE_TIMEOUT;
    loop {
        match child.try_wait().expect("poll isolated local success child") {
            Some(status) => {
                if !status.success() {
                    tokio::time::sleep(PAYLOAD_LIFETIME + Duration::from_secs(1)).await;
                }
                let result = std::fs::read_to_string(&result_marker).unwrap_or_default();
                let _ = std::fs::remove_dir_all(&root);
                assert!(
                    status.success(),
                    "isolated local success child failed: {status}"
                );
                assert!(
                    result == "assertions-passed\n" || result.starts_with("capability-skip: "),
                    "isolated local success child reported no exercised result: {result:?}"
                );
                return true;
            }
            None if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                tokio::time::sleep(PAYLOAD_LIFETIME + Duration::from_secs(1)).await;
                let _ = std::fs::remove_dir_all(&root);
                panic!("isolated local success child exceeded {EXERCISE_TIMEOUT:?}");
            }
            None => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
}

fn record_isolated_child_result(result: &str) {
    if let Some(marker) = std::env::var_os("SPACEDECK_LOCAL_SUCCESS_MARKER") {
        std::fs::write(marker, result).expect("write isolated local success result marker");
    }
}

async fn rest_call(
    app: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
    let builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("Authorization", format!("Bearer {API_TOKEN}"));
    let request = match body {
        Some(body) => builder
            .header("Content-Type", "application/json")
            .body(Body::from(body.to_string()))
            .expect("REST JSON request"),
        None => builder.body(Body::empty()).expect("REST request"),
    };
    let (status, bytes) = tokio::time::timeout(OP_TIMEOUT, async {
        let response = app.clone().oneshot(request).await.expect("REST response");
        let status = response.status();
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("REST body")
            .to_bytes();
        (status, bytes)
    })
    .await
    .expect("REST operation timed out");
    let body = serde_json::from_slice(&bytes).unwrap_or_else(|error| {
        panic!(
            "REST response was not JSON: {error}; body={}",
            String::from_utf8_lossy(&bytes)
        )
    });
    (status, body)
}

fn assert_ok(status: StatusCode, body: &serde_json::Value) {
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["schema"], "spacedeck/v1", "{body}");
}

async fn wait_rest_terminal(app: &axum::Router, job_id: &str) -> serde_json::Value {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let (status, body) = rest_call(
            app,
            Method::GET,
            &format!("/api/v1/jobs/{job_id}?hosts=target"),
            None,
        )
        .await;
        if status == StatusCode::OK
            && body["status"]
                .as_str()
                .is_some_and(|value| value.starts_with("exited:") || value == "killed")
        {
            return body;
        }
        assert!(Instant::now() < deadline, "job did not finish: {body}");
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

async fn wait_rest_watch_event(
    app: &axum::Router,
    operation_id: &str,
    control_id: &str,
    kind: &str,
) -> serde_json::Value {
    let deadline = Instant::now() + OP_TIMEOUT;
    loop {
        let (status, body) = rest_call(
            app,
            Method::GET,
            &format!("/api/v1/watch/{operation_id}?control_id={control_id}&after=0"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        if body["events"]
            .as_array()
            .is_some_and(|events| events.iter().any(|event| event["kind"] == kind))
        {
            return body;
        }
        assert!(
            Instant::now() < deadline,
            "watch did not emit {kind}: {body}"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

async fn wait_rest_watch_stopped(
    app: &axum::Router,
    operation_id: &str,
    control_id: &str,
) -> serde_json::Value {
    let deadline = Instant::now() + OP_TIMEOUT;
    loop {
        let (status, body) = rest_call(
            app,
            Method::GET,
            &format!("/api/v1/watch/{operation_id}?control_id={control_id}"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        if body["attached"] == false
            && body["state"]
                .as_str()
                .is_some_and(|state| matches!(state, "cancelled" | "completed" | "failed"))
        {
            return body;
        }
        assert!(Instant::now() < deadline, "watch did not stop: {body}");
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

struct McpSession {
    client: Option<rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>>,
    server_task: Option<tokio::task::JoinHandle<()>>,
}

impl McpSession {
    async fn start(deck: Spacedeck) -> Self {
        let (client_side, server_side) = tokio::io::duplex(1 << 16);
        let (server_read, server_write) = tokio::io::split(server_side);
        let server_task = tokio::spawn(async move {
            let running = deck
                .serve((server_read, server_write))
                .await
                .expect("MCP stdio server");
            let _ = running.waiting().await;
        });
        let (client_read, client_write) = tokio::io::split(client_side);
        let mut info = ClientConfig::new(
            ClientCapabilities::default(),
            Implementation::new("x2-local-success", "0.0.1"),
        );
        info.protocol_version = ProtocolVersion::V_2026_07_28;
        let client =
            match tokio::time::timeout(OP_TIMEOUT, info.serve((client_read, client_write))).await {
                Ok(Ok(client)) => client,
                Ok(Err(error)) => {
                    server_task.abort();
                    let _ = server_task.await;
                    panic!("MCP stdio client: {error}");
                }
                Err(_) => {
                    server_task.abort();
                    let _ = server_task.await;
                    panic!("MCP stdio client handshake timed out");
                }
            };
        Self {
            client: Some(client),
            server_task: Some(server_task),
        }
    }

    async fn call(&self, name: &str, arguments: serde_json::Value) -> serde_json::Value {
        let arguments = arguments.as_object().expect("MCP arguments object").clone();
        let answer = tokio::time::timeout(
            OP_TIMEOUT,
            self.client
                .as_ref()
                .expect("MCP client")
                .call_tool(CallToolRequestParams::new(name.to_owned()).with_arguments(arguments)),
        )
        .await
        .unwrap_or_else(|_| panic!("MCP {name} timed out"))
        .unwrap_or_else(|error| panic!("MCP {name} failed: {error}"));
        assert!(!answer.is_error.unwrap_or(false), "MCP {name}: {answer:?}");
        answer.structured_content.expect("MCP structured answer")
    }

    async fn close(mut self) {
        let client = self.client.take().expect("MCP client");
        tokio::time::timeout(OP_TIMEOUT, client.cancel())
            .await
            .expect("MCP client close timed out")
            .expect("MCP client close");
        let mut server_task = self.server_task.take().expect("MCP server task handle");
        if let Ok(result) = tokio::time::timeout(OP_TIMEOUT, &mut server_task).await {
            result.expect("MCP server task");
        } else {
            server_task.abort();
            let _ = server_task.await;
            panic!("MCP server close timed out");
        }
    }
}

impl Drop for McpSession {
    fn drop(&mut self) {
        if let Some(server_task) = self.server_task.take() {
            server_task.abort();
        }
    }
}

fn detail_manifest(name: &str) -> String {
    format!(
        "[manifest]\nname = \"{name}\"\non = \"target\"\n\n[job]\ncommand = [\"sh\", \"-c\", \"printf 'first\\\\nsecond\\\\n'\"]\n"
    )
}

fn queue_manifest(name: &str) -> String {
    format!(
        "[manifest]\nname = \"{name}\"\non = \"target\"\n\n[matrix]\nseed = [\"one\", \"two\"]\n\n[job]\ncommand = [\"sh\", \"-c\", \"printf '%s\\\\n' {{seed}}; sleep 1\"]\n"
    )
}

fn cancel_manifest(name: &str) -> String {
    format!(
        "[manifest]\nname = \"{name}\"\non = \"target\"\n\n[job]\ncommand = [\"sleep\", \"{}\"]\n",
        PAYLOAD_LIFETIME.as_secs()
    )
}

fn gang_manifest(name: &str) -> String {
    format!(
        "[manifest]\nname = \"{name}\"\nkind = \"gang\"\non = \"target\"\nworkers = 1\nslots_per_job = 0\ncoord_port = 29501\non_worker_exit = \"notify\"\n\n[job]\ncommand = [\"sh\", \"-c\", \"printf gang\\\\n; sleep {}\"]\n",
        PAYLOAD_LIFETIME.as_secs()
    )
}

/// Installed by a child process so this process never holds a writable
/// descriptor on the executable: another thread's `fork` could inherit it,
/// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
/// the real tool instead.
fn write_executable(path: &Path, text: &str) {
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

fn shell_quote(path: &Path) -> String {
    format!("'{}'", path.to_string_lossy().replace('\'', "'\\''"))
}

fn start_private_tmux(fixture: &Fixture) {
    let output = Command::new("/usr/bin/tmux")
        .args([
            "-S",
            fixture.tmux_socket.to_string_lossy().as_ref(),
            "new-session",
            "-d",
            "-s",
            "served-session",
            "/bin/sh",
            "-c",
            "printf 'served-tmux-pane\\n'; sleep 30",
        ])
        .output()
        .expect("served tmux session");
    assert_eq!(
        output.status.code(),
        Some(0),
        "served tmux failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn wake_sync_watch(fixture: &Fixture) {
    let source = fixture.source_root.join("payload.txt");
    let contents = std::fs::read(&source).expect("served sync watch source");
    // The core watcher waits on a filesystem notification while idle. A
    // same-content write is harmless fixture activity that wakes that wait so
    // the already-published cancellation can be reaped deterministically.
    std::fs::write(source, contents).expect("wake served sync watch");
}

#[tokio::test]
async fn rest_local_success_paths_use_real_target_state() {
    if run_isolated_child("rest_local_success_paths_use_real_target_state").await {
        return;
    }
    let fixture = Fixture::new("rest");
    if !fixture.require_supported_jobs().await {
        record_isolated_child_result("capability-skip: target does not support detached jobs\n");
        return;
    }
    let app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());

    let (status, body) = rest_call(
        &app,
        Method::POST,
        "/api/v1/run",
        Some(serde_json::json!({
            "hosts": "target",
            "command": ["printf", "rest-run\\n"]
        })),
    )
    .await;
    assert_ok(status, &body);
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["results"][0]["host"], "target", "{body}");
    assert_eq!(body["results"][0]["exit"], 0, "{body}");
    assert_eq!(body["results"][0]["stdout"], "rest-run\n", "{body}");

    let detail_manifest = detail_manifest("rest-detail");
    let (status, body) = rest_call(
        &app,
        Method::POST,
        "/api/v1/submit",
        Some(serde_json::json!({
            "manifest": detail_manifest,
            "drain": true,
            "idempotency_token": "rest-detail-token",
            "hosts": "target"
        })),
    )
    .await;
    assert_ok(status, &body);
    assert_eq!(body["manifest_id"], "rest-detail", "{body}");
    let detail_run_id = body["run_id"]
        .as_str()
        .expect("REST submit run ID")
        .to_owned();
    assert_eq!(detail_run_id.len(), 64, "{body}");
    let detail_id = body["finished"][0]["job_id"]
        .as_str()
        .expect("REST finished job id")
        .to_owned();
    assert_eq!(body["finished"].as_array().map(Vec::len), Some(1), "{body}");

    let (status, body) = rest_call(
        &app,
        Method::GET,
        "/api/v1/jobs?hosts=target&all=true",
        None,
    )
    .await;
    assert_ok(status, &body);
    assert!(
        body["results"]
            .as_array()
            .expect("REST job rows")
            .iter()
            .any(|row| row["job_id"] == detail_id && row["run_id"] == detail_run_id),
        "{body}"
    );

    let (status, body) = rest_call(
        &app,
        Method::GET,
        &format!("/api/v1/jobs/{detail_id}?hosts=target"),
        None,
    )
    .await;
    assert_ok(status, &body);
    assert_eq!(body["job_id"], detail_id, "{body}");
    assert_eq!(body["status"], "exited:0", "{body}");
    assert_eq!(body["result_line"], "second", "{body}");

    let (status, first_log) = rest_call(
        &app,
        Method::GET,
        &format!("/api/v1/jobs/{detail_id}/logs?hosts=target&max_bytes=6"),
        None,
    )
    .await;
    assert_ok(status, &first_log);
    assert_eq!(first_log["text"], "first\n", "{first_log}");
    assert_eq!(first_log["next_offset"], 6, "{first_log}");
    let (status, second_log) = rest_call(
        &app,
        Method::GET,
        &format!(
            "/api/v1/jobs/{detail_id}/logs?hosts=target&offset={}&max_bytes=64",
            first_log["next_offset"]
        ),
        None,
    )
    .await;
    assert_ok(status, &second_log);
    assert_eq!(second_log["text"], "second\n", "{second_log}");
    assert_eq!(second_log["next_offset"], 13, "{second_log}");

    let (status, body) = rest_call(&app, Method::GET, "/api/v1/ping/target", None).await;
    assert_ok(status, &body);
    assert_eq!(body["host"], "target", "{body}");
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["ran"], true, "{body}");

    let (status, body) = rest_call(&app, Method::GET, "/api/v1/fleet?hosts=target", None).await;
    assert_ok(status, &body);
    assert_eq!(body["command"], "status", "{body}");
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["results"][0]["host"], "target", "{body}");
    assert_eq!(body["results"][0]["reachable"], true, "{body}");

    let (status, body) = rest_call(&app, Method::GET, "/api/v1/free?hosts=target", None).await;
    assert_ok(status, &body);
    assert_eq!(body["candidates"][0]["host"], "target", "{body}");
    assert_eq!(body["candidates"][0]["free"], 1, "{body}");

    let (status, body) = rest_call(&app, Method::GET, "/api/v1/doctor?probe=false", None).await;
    assert_ok(status, &body);
    assert!(
        body["checks"]
            .as_array()
            .is_some_and(|checks| { checks.iter().any(|check| check["name"] == "config") }),
        "{body}"
    );

    let (status, body) = rest_call(
        &app,
        Method::POST,
        "/api/v1/submit",
        Some(serde_json::json!({
            "manifest": cancel_manifest("rest-cancel"),
            "drain": false,
            "idempotency_token": "rest-cancel-token",
        })),
    )
    .await;
    assert_ok(status, &body);
    let cancel_id = body["running"][0]["job_id"]
        .as_str()
        .expect("REST running job id")
        .to_owned();
    assert_eq!(body["unplaced"].as_array().map(Vec::len), Some(0), "{body}");
    let (status, body) = rest_call(
        &app,
        Method::POST,
        &format!("/api/v1/jobs/{cancel_id}/cancel"),
        None,
    )
    .await;
    assert_ok(status, &body);
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["cancelled"][0]["job_id"], cancel_id, "{body}");
    assert_eq!(body["cancelled"][0]["stopped"], true, "{body}");
    let terminal = wait_rest_terminal(&app, &cancel_id).await;
    assert!(
        terminal["status"] == "killed"
            || terminal["status"]
                .as_str()
                .is_some_and(|s| s.starts_with("exited:")),
        "{terminal}"
    );

    let (status, body) = rest_call(
        &app,
        Method::POST,
        "/api/v1/submit",
        Some(serde_json::json!({
            "manifest": queue_manifest("rest-resume"),
            "drain": false,
            "idempotency_token": "rest-resume-token",
        })),
    )
    .await;
    assert_ok(status, &body);
    assert_eq!(body["total"], 2, "{body}");
    let queue_run_id = body["run_id"]
        .as_str()
        .expect("REST queue run ID")
        .to_owned();
    assert_eq!(body["running"].as_array().map(Vec::len), Some(1), "{body}");
    assert!(
        body["note"]
            .as_str()
            .is_some_and(|note| note.contains("resume")),
        "{body}"
    );
    let first_queue_id = body["running"][0]["job_id"]
        .as_str()
        .expect("REST queue first job id")
        .to_owned();
    let _ = wait_rest_terminal(&app, &first_queue_id).await;

    let (status, body) = rest_call(
        &app,
        Method::POST,
        "/api/v1/resume",
        Some(serde_json::json!({
            "manifest_id": "rest-resume",
            "run_id": queue_run_id.clone(),
            "hosts": "target"
        })),
    )
    .await;
    assert_ok(status, &body);
    assert_eq!(body["manifest_id"], "rest-resume", "{body}");
    assert_eq!(body["run_id"], queue_run_id, "{body}");
    assert_eq!(body["already_placed"], 1, "{body}");
    assert_eq!(body["unplaced"].as_array().map(Vec::len), Some(0), "{body}");
    assert_eq!(body["running"].as_array().map(Vec::len), Some(1), "{body}");
    let second_queue_id = body["running"][0]["job_id"]
        .as_str()
        .expect("REST queue resumed job id")
        .to_owned();
    assert_ne!(second_queue_id, first_queue_id);
    let _ = wait_rest_terminal(&app, &second_queue_id).await;
    fixture.assert_quiescent().await;
    fixture.assert_store_sentinels(&["run", "submit", "job_cancel", "resume"]);
    record_isolated_child_result("assertions-passed\n");
}

#[tokio::test]
async fn rest_local_transfers_and_sync_watch_use_real_paths() {
    if run_isolated_child("rest_local_transfers_and_sync_watch_use_real_paths").await {
        return;
    }
    let fixture = Fixture::new("rest-transfer");
    assert!(fixture.require_supported_jobs().await);
    let app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());

    let (status, plan) = rest_call(
        &app,
        Method::POST,
        "/api/v1/sync",
        Some(serde_json::json!({
            "profile": "push-local",
            "on": "target",
            "plan": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{plan}");
    assert_eq!(plan["confirmation_required"], true, "{plan}");
    assert_eq!(plan["hosts"], serde_json::json!(["target"]), "{plan}");
    let sync_token = plan["plan_token"].as_str().expect("sync plan token");
    let pushed = fixture.target_data_root.join("pushed/payload.txt");
    assert!(
        !pushed.exists(),
        "sync plan moved data: {}",
        pushed.display()
    );
    let (status, body) = rest_call(
        &app,
        Method::POST,
        "/api/v1/sync",
        Some(serde_json::json!({
            "profile": "push-local",
            "on": "target",
            "plan_token": sync_token
        })),
    )
    .await;
    assert_ok(status, &body);
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["direction"], "push", "{body}");
    assert_eq!(body["results"][0]["host"], "target", "{body}");
    assert_eq!(body["results"][0]["ok"], true, "{body}");
    assert_eq!(
        std::fs::read_to_string(&pushed).expect("served sync output"),
        "served-sync-payload\n"
    );

    let (status, plan) = rest_call(
        &app,
        Method::POST,
        "/api/v1/sync",
        Some(serde_json::json!({
            "profile": "pull-local",
            "on": "target",
            "plan": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{plan}");
    assert_eq!(plan["confirmation_required"], true, "{plan}");
    assert_eq!(plan["hosts"], serde_json::json!(["target"]), "{plan}");
    let pull_sync_token = plan["plan_token"].as_str().expect("pull sync plan token");
    let pulled = fixture.pull_root.join("target/payload.txt");
    let verified = fixture.pull_root.join("target/served-sync-verify.txt");
    assert!(
        !pulled.exists(),
        "pull sync plan moved data: {}",
        pulled.display()
    );
    let (status, body) = rest_call(
        &app,
        Method::POST,
        "/api/v1/sync",
        Some(serde_json::json!({
            "profile": "pull-local",
            "on": "target",
            "plan_token": pull_sync_token
        })),
    )
    .await;
    assert_ok(status, &body);
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["direction"], "pull", "{body}");
    assert_eq!(body["results"][0]["host"], "target", "{body}");
    assert_eq!(body["results"][0]["ok"], true, "{body}");
    assert_eq!(
        std::fs::read_to_string(&pulled).expect("served pull sync output"),
        "served-sync-payload\n"
    );
    assert_eq!(
        std::fs::read_to_string(&verified).expect("served pull sync verify artifact"),
        "served-sync-verified"
    );

    let copy_source = fixture.source_root.join("copy.txt");
    let copy_destination = format!(
        "{}/",
        fixture.target_data_root.join("copy/nested").display()
    );
    let (status, plan) = rest_call(
        &app,
        Method::POST,
        "/api/v1/copy",
        Some(serde_json::json!({
            "hosts": "target",
            "sources": [copy_source.display().to_string()],
            "destination": copy_destination,
            "mkpath": true,
            "plan": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{plan}");
    assert_eq!(plan["hosts"], serde_json::json!(["target"]), "{plan}");
    let copy_token = plan["plan_token"].as_str().expect("copy plan token");
    let copied = fixture.target_data_root.join("copy/nested/copy.txt");
    assert!(
        !copied.exists(),
        "copy plan moved data: {}",
        copied.display()
    );
    let (status, body) = rest_call(
        &app,
        Method::POST,
        "/api/v1/copy",
        Some(serde_json::json!({
            "hosts": "target",
            "sources": [copy_source.display().to_string()],
            "destination": copy_destination,
            "mkpath": true,
            "plan_token": copy_token
        })),
    )
    .await;
    assert_ok(status, &body);
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(
        std::fs::read_to_string(&copied).expect("served copy output"),
        "served-copy-payload\n"
    );

    let fetch_into = format!("{}/", fixture.pull_root.join("fetch").display());
    let (status, plan) = rest_call(
        &app,
        Method::POST,
        "/api/v1/fetch",
        Some(serde_json::json!({
            "hosts": "target",
            "remote": pushed.display().to_string(),
            "into": fetch_into,
            "plan": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{plan}");
    assert_eq!(plan["hosts"], serde_json::json!(["target"]), "{plan}");
    let fetch_token = plan["plan_token"].as_str().expect("fetch plan token");
    let fetched = fixture.pull_root.join("fetch/payload.txt");
    assert!(
        !fetched.exists(),
        "fetch plan moved data: {}",
        fetched.display()
    );
    let (status, body) = rest_call(
        &app,
        Method::POST,
        "/api/v1/fetch",
        Some(serde_json::json!({
            "hosts": "target",
            "remote": pushed.display().to_string(),
            "into": fetch_into,
            "plan_token": fetch_token
        })),
    )
    .await;
    assert_ok(status, &body);
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(
        std::fs::read_to_string(&fetched).expect("served fetch output"),
        "served-sync-payload\n"
    );

    let control_id = "x2-rest-sync-watch-control";
    let (status, started) = rest_call(
        &app,
        Method::POST,
        "/api/v1/watch",
        Some(serde_json::json!({
            "control_id": control_id,
            "kind": "sync",
            "profile": "push-local",
            "hosts": "target",
            "plan": false
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{started}");
    assert_eq!(started["ok"], true, "{started}");
    assert_eq!(started["kind"], "sync", "{started}");
    let operation_id = started["operation_id"]
        .as_str()
        .expect("sync watch operation id")
        .to_owned();
    let running = wait_rest_watch_event(&app, &operation_id, control_id, "sync_completed").await;
    assert_eq!(running["attached"], true, "{running}");
    let (status, stopped) = rest_call(
        &app,
        Method::POST,
        &format!("/api/v1/watch/{operation_id}/stop"),
        Some(serde_json::json!({"control_id": control_id})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopped}");
    wake_sync_watch(&fixture);
    let stopped = wait_rest_watch_stopped(&app, &operation_id, control_id).await;
    assert_eq!(stopped["attached"], false, "{stopped}");

    start_private_tmux(&fixture);
    let (status, sessions) =
        rest_call(&app, Method::GET, "/api/v1/sessions?hosts=target", None).await;
    assert_ok(status, &sessions);
    assert_eq!(sessions["summary"]["total"], 1, "{sessions}");
    assert_eq!(
        sessions["sessions"][0]["name"], "served-session",
        "{sessions}"
    );
    let (status, peek) = rest_call(
        &app,
        Method::GET,
        "/api/v1/sessions/target/served-session",
        None,
    )
    .await;
    assert_ok(status, &peek);
    assert_eq!(peek["backend"], "tmux", "{peek}");
    assert!(
        peek["text"]
            .as_str()
            .is_some_and(|text| text.contains("served-tmux-pane")),
        "{peek}"
    );
    // Served faces expose read-only session lookup and peek. Interactive
    // attach remains a local terminal operation; HttpOps reports no SSH
    // target for a remote TUI, so this fixture does not fake an attach.

    let (status, body) = rest_call(
        &app,
        Method::POST,
        "/api/v1/submit",
        Some(serde_json::json!({
            "manifest": detail_manifest("rest-transfer-sentinel"),
            "drain": true,
            "idempotency_token": "rest-transfer-sentinel-token",
            "hosts": "target"
        })),
    )
    .await;
    assert_ok(status, &body);
    assert_eq!(body["finished"].as_array().map(Vec::len), Some(1), "{body}");
    fixture.assert_quiescent().await;
    fixture.assert_store_sentinels(&["sync", "copy", "fetch", "submit"]);
    record_isolated_child_result("assertions-passed\n");
}

#[tokio::test]
async fn mcp_stdio_local_success_paths_use_real_target_state() {
    if run_isolated_child("mcp_stdio_local_success_paths_use_real_target_state").await {
        return;
    }
    let fixture = Fixture::new("mcp");
    if !fixture.require_supported_jobs().await {
        record_isolated_child_result("capability-skip: target does not support detached jobs\n");
        return;
    }
    let session = McpSession::start(fixture.deck.clone()).await;

    let body = session
        .call(
            "run",
            serde_json::json!({
                "hosts": "target",
                "command": ["printf", "mcp-run\\n"]
            }),
        )
        .await;
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["folded"][0]["status"], "ok", "{body}");
    assert_eq!(body["folded"][0]["exit"], 0, "{body}");
    assert_eq!(body["folded"][0]["stdout"], "mcp-run\n", "{body}");

    let body = session
        .call(
            "submit",
            serde_json::json!({
                "manifest": detail_manifest("mcp-detail"),
                "drain": true,
                "idempotency_token": "mcp-detail-token",
                "hosts": "target"
            }),
        )
        .await;
    assert_eq!(body["manifest_id"], "mcp-detail", "{body}");
    let detail_run_id = body["run_id"]
        .as_str()
        .expect("MCP submit run ID")
        .to_owned();
    assert_eq!(detail_run_id.len(), 64, "{body}");
    let detail_id = body["finished"][0]["job_id"]
        .as_str()
        .expect("MCP finished job id")
        .to_owned();

    let body = session
        .call(
            "job_status",
            serde_json::json!({"job_id": detail_id, "hosts": "target"}),
        )
        .await;
    assert_eq!(body["job_id"], detail_id, "{body}");
    assert_eq!(body["status"], "exited:0", "{body}");
    assert_eq!(body["result_line"], "second", "{body}");

    let body = session
        .call(
            "job_logs",
            serde_json::json!({
                "job_id": detail_id,
                "hosts": "target",
                "max_bytes": 6
            }),
        )
        .await;
    assert_eq!(body["text"], "first\n", "{body}");
    assert_eq!(body["next_offset"], 6, "{body}");
    let body = session
        .call(
            "job_logs",
            serde_json::json!({
                "job_id": detail_id,
                "hosts": "target",
                "offset": 6,
                "max_bytes": 64
            }),
        )
        .await;
    assert_eq!(body["text"], "second\n", "{body}");
    assert_eq!(body["next_offset"], 13, "{body}");

    let body = session
        .call("ping", serde_json::json!({"hosts": "target"}))
        .await;
    assert_eq!(body["hosts"][0]["host"], "target", "{body}");
    assert_eq!(body["hosts"][0]["ok"], true, "{body}");
    let body = session
        .call("fleet_status", serde_json::json!({"hosts": "target"}))
        .await;
    assert_eq!(body["hosts"][0]["host"], "target", "{body}");
    assert_eq!(body["hosts"][0]["reachable"], true, "{body}");
    let body = session
        .call("free_slots", serde_json::json!({"hosts": "target"}))
        .await;
    assert_eq!(body["candidates"][0]["host"], "target", "{body}");
    assert_eq!(body["candidates"][0]["free"], 1, "{body}");
    let body = session
        .call("doctor", serde_json::json!({"probe": false}))
        .await;
    assert!(
        body["checks"]
            .as_array()
            .is_some_and(|checks| { checks.iter().any(|check| check["name"] == "config") }),
        "{body}"
    );

    let body = session
        .call(
            "submit",
            serde_json::json!({
                "manifest": cancel_manifest("mcp-cancel"),
                "drain": false,
                "idempotency_token": "mcp-cancel-token"
            }),
        )
        .await;
    let cancel_id = body["running"][0]["job_id"]
        .as_str()
        .expect("MCP running job id")
        .to_owned();
    let body = session
        .call(
            "job_cancel",
            serde_json::json!({"job_id": cancel_id, "hosts": "target"}),
        )
        .await;
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["cancelled"][0]["job_id"], cancel_id, "{body}");
    assert_eq!(body["cancelled"][0]["stopped"], true, "{body}");
    let body = wait_mcp_terminal(&session, &cancel_id).await;
    assert!(
        body["status"] == "killed"
            || body["status"]
                .as_str()
                .is_some_and(|s| s.starts_with("exited:")),
        "{body}"
    );

    let body = session
        .call(
            "submit",
            serde_json::json!({
                "manifest": queue_manifest("mcp-resume"),
                "drain": false,
                "idempotency_token": "mcp-resume-token"
            }),
        )
        .await;
    assert_eq!(body["total"], 2, "{body}");
    let queue_run_id = body["run_id"]
        .as_str()
        .expect("MCP queue run ID")
        .to_owned();
    assert_eq!(body["running"].as_array().map(Vec::len), Some(1), "{body}");
    assert!(
        body["note"]
            .as_str()
            .is_some_and(|note| note.contains("resume")),
        "{body}"
    );
    let first_queue_id = body["running"][0]["job_id"]
        .as_str()
        .expect("MCP queue first job id")
        .to_owned();
    let _ = wait_mcp_terminal(&session, &first_queue_id).await;

    let body = session
        .call(
            "resume",
            serde_json::json!({
                "manifest_id": "mcp-resume",
                "run_id": queue_run_id.clone(),
                "hosts": "target"
            }),
        )
        .await;
    assert_eq!(body["manifest_id"], "mcp-resume", "{body}");
    assert_eq!(body["run_id"], queue_run_id, "{body}");
    assert_eq!(body["already_placed"], 1, "{body}");
    assert_eq!(body["unplaced"].as_array().map(Vec::len), Some(0), "{body}");
    assert_eq!(body["running"].as_array().map(Vec::len), Some(1), "{body}");
    let second_queue_id = body["running"][0]["job_id"]
        .as_str()
        .expect("MCP resumed job id")
        .to_owned();
    assert_ne!(second_queue_id, first_queue_id);
    let _ = wait_mcp_terminal(&session, &second_queue_id).await;

    session.close().await;
    fixture.assert_quiescent().await;
    fixture.assert_store_sentinels(&["run", "submit", "job_cancel", "resume"]);
    record_isolated_child_result("assertions-passed\n");
}

#[tokio::test]
async fn mcp_local_transfers_and_sync_watch_use_real_paths() {
    if run_isolated_child("mcp_local_transfers_and_sync_watch_use_real_paths").await {
        return;
    }
    let fixture = Fixture::new("mcp-transfer");
    assert!(fixture.require_supported_jobs().await);
    let session = McpSession::start(fixture.deck.clone()).await;

    let plan = session
        .call(
            "sync",
            serde_json::json!({
                "profile": "push-local",
                "on": "target",
                "plan": true
            }),
        )
        .await;
    assert_eq!(plan["confirmation_required"], true, "{plan}");
    assert_eq!(plan["hosts"], serde_json::json!(["target"]), "{plan}");
    let sync_token = plan["plan_token"].as_str().expect("MCP sync plan token");
    let pushed = fixture.target_data_root.join("pushed/payload.txt");
    assert!(
        !pushed.exists(),
        "MCP sync plan moved data: {}",
        pushed.display()
    );
    let body = session
        .call(
            "sync",
            serde_json::json!({
                "profile": "push-local",
                "on": "target",
                "plan_token": sync_token
            }),
        )
        .await;
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["results"][0]["host"], "target", "{body}");
    assert_eq!(
        std::fs::read_to_string(&pushed).expect("MCP sync output"),
        "served-sync-payload\n"
    );

    let plan = session
        .call(
            "sync",
            serde_json::json!({
                "profile": "pull-local",
                "on": "target",
                "plan": true
            }),
        )
        .await;
    assert_eq!(plan["confirmation_required"], true, "{plan}");
    assert_eq!(plan["hosts"], serde_json::json!(["target"]), "{plan}");
    let pull_sync_token = plan["plan_token"]
        .as_str()
        .expect("MCP pull sync plan token");
    let pulled = fixture.pull_root.join("target/payload.txt");
    let verified = fixture.pull_root.join("target/served-sync-verify.txt");
    assert!(
        !pulled.exists(),
        "MCP pull sync plan moved data: {}",
        pulled.display()
    );
    let body = session
        .call(
            "sync",
            serde_json::json!({
                "profile": "pull-local",
                "on": "target",
                "plan_token": pull_sync_token
            }),
        )
        .await;
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["direction"], "pull", "{body}");
    assert_eq!(body["results"][0]["host"], "target", "{body}");
    assert_eq!(body["results"][0]["ok"], true, "{body}");
    assert_eq!(
        std::fs::read_to_string(&pulled).expect("MCP pull sync output"),
        "served-sync-payload\n"
    );
    assert_eq!(
        std::fs::read_to_string(&verified).expect("MCP pull sync verify artifact"),
        "served-sync-verified"
    );

    let copy_source = fixture.source_root.join("copy.txt");
    let copy_destination = format!(
        "{}/",
        fixture.target_data_root.join("copy/nested").display()
    );
    let plan = session
        .call(
            "copy",
            serde_json::json!({
                "hosts": "target",
                "sources": [copy_source.display().to_string()],
                "destination": copy_destination,
                "mkpath": true,
                "plan": true
            }),
        )
        .await;
    assert_eq!(plan["confirmation_required"], true, "{plan}");
    assert_eq!(plan["hosts"], serde_json::json!(["target"]), "{plan}");
    let copy_token = plan["plan_token"].as_str().expect("MCP copy plan token");
    let copied = fixture.target_data_root.join("copy/nested/copy.txt");
    assert!(
        !copied.exists(),
        "MCP copy plan moved data: {}",
        copied.display()
    );
    let body = session
        .call(
            "copy",
            serde_json::json!({
                "hosts": "target",
                "sources": [copy_source.display().to_string()],
                "destination": copy_destination,
                "mkpath": true,
                "plan_token": copy_token
            }),
        )
        .await;
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(
        std::fs::read_to_string(&copied).expect("MCP copy output"),
        "served-copy-payload\n"
    );

    let fetch_into = format!("{}/", fixture.pull_root.join("fetch").display());
    let plan = session
        .call(
            "fetch",
            serde_json::json!({
                "hosts": "target",
                "remote": pushed.display().to_string(),
                "into": fetch_into,
                "plan": true
            }),
        )
        .await;
    assert_eq!(plan["confirmation_required"], true, "{plan}");
    assert_eq!(plan["hosts"], serde_json::json!(["target"]), "{plan}");
    let fetch_token = plan["plan_token"].as_str().expect("MCP fetch plan token");
    let fetched = fixture.pull_root.join("fetch/payload.txt");
    assert!(
        !fetched.exists(),
        "MCP fetch plan moved data: {}",
        fetched.display()
    );
    let body = session
        .call(
            "fetch",
            serde_json::json!({
                "hosts": "target",
                "remote": pushed.display().to_string(),
                "into": fetch_into,
                "plan_token": fetch_token
            }),
        )
        .await;
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(
        std::fs::read_to_string(&fetched).expect("MCP fetch output"),
        "served-sync-payload\n"
    );

    let control_id = "x2-mcp-sync-watch-control";
    let started = session
        .call(
            "watch_start",
            serde_json::json!({
                "control_id": control_id,
                "kind": "sync",
                "profile": "push-local",
                "hosts": "target",
                "plan": false
            }),
        )
        .await;
    assert_eq!(started["ok"], true, "{started}");
    assert_eq!(started["kind"], "sync", "{started}");
    let operation_id = started["operation_id"]
        .as_str()
        .expect("MCP sync watch operation id")
        .to_owned();
    let running = wait_mcp_watch_event(&session, &operation_id, control_id, "sync_completed").await;
    assert_eq!(running["attached"], true, "{running}");
    let stopped = session
        .call(
            "watch_stop",
            serde_json::json!({
                "operation_id": operation_id,
                "control_id": control_id
            }),
        )
        .await;
    assert_eq!(stopped["ok"], true, "{stopped}");
    wake_sync_watch(&fixture);
    let stopped = wait_mcp_watch_stopped(&session, &operation_id, control_id).await;
    assert_eq!(stopped["attached"], false, "{stopped}");

    start_private_tmux(&fixture);
    let sessions = session
        .call("list_sessions", serde_json::json!({"hosts": "target"}))
        .await;
    assert_eq!(sessions["summary"]["total"], 1, "{sessions}");
    assert_eq!(
        sessions["sessions"][0]["name"], "served-session",
        "{sessions}"
    );
    let peek = session
        .call(
            "peek_session",
            serde_json::json!({"host": "target", "session": "served-session"}),
        )
        .await;
    assert_eq!(peek["backend"], "tmux", "{peek}");
    assert!(
        peek["text"]
            .as_str()
            .is_some_and(|text| text.contains("served-tmux-pane")),
        "{peek}"
    );
    // Served faces expose read-only session lookup and peek. Interactive
    // attach remains a local terminal operation; HttpOps reports no SSH
    // target for a remote TUI, so this fixture does not fake an attach.

    let body = session
        .call(
            "submit",
            serde_json::json!({
                "manifest": detail_manifest("mcp-transfer-sentinel"),
                "drain": true,
                "idempotency_token": "mcp-transfer-sentinel-token",
                "hosts": "target"
            }),
        )
        .await;
    assert_eq!(body["finished"].as_array().map(Vec::len), Some(1), "{body}");
    session.close().await;
    fixture.assert_quiescent().await;
    fixture.assert_store_sentinels(&["sync", "copy", "fetch", "submit"]);
    record_isolated_child_result("assertions-passed\n");
}

async fn wait_mcp_terminal(session: &McpSession, job_id: &str) -> serde_json::Value {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let body = session
            .call(
                "job_status",
                serde_json::json!({"job_id": job_id, "hosts": "target"}),
            )
            .await;
        if body["status"]
            .as_str()
            .is_some_and(|value| value.starts_with("exited:") || value == "killed")
        {
            return body;
        }
        assert!(Instant::now() < deadline, "MCP job did not finish: {body}");
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

async fn wait_mcp_watch_event(
    session: &McpSession,
    operation_id: &str,
    control_id: &str,
    kind: &str,
) -> serde_json::Value {
    let deadline = Instant::now() + OP_TIMEOUT;
    loop {
        let body = session
            .call(
                "watch_status",
                serde_json::json!({
                    "operation_id": operation_id,
                    "control_id": control_id,
                    "after": 0
                }),
            )
            .await;
        if body["events"]
            .as_array()
            .is_some_and(|events| events.iter().any(|event| event["kind"] == kind))
        {
            return body;
        }
        assert!(
            Instant::now() < deadline,
            "MCP watch did not emit {kind}: {body}"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

async fn wait_mcp_watch_stopped(
    session: &McpSession,
    operation_id: &str,
    control_id: &str,
) -> serde_json::Value {
    let deadline = Instant::now() + OP_TIMEOUT;
    loop {
        let body = session
            .call(
                "watch_status",
                serde_json::json!({
                    "operation_id": operation_id,
                    "control_id": control_id
                }),
            )
            .await;
        if body["attached"] == false
            && body["state"]
                .as_str()
                .is_some_and(|state| matches!(state, "cancelled" | "completed" | "failed"))
        {
            return body;
        }
        assert!(Instant::now() < deadline, "MCP watch did not stop: {body}");
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

#[tokio::test]
async fn gang_watch_cross_face_stop_leaves_rank_alive_for_explicit_cleanup() {
    if run_isolated_child("gang_watch_cross_face_stop_leaves_rank_alive_for_explicit_cleanup").await
    {
        return;
    }
    let fixture = Fixture::new("gang-watch");
    if !fixture.require_supported_jobs().await {
        record_isolated_child_result("capability-skip: target does not support detached jobs\n");
        return;
    }
    let app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());
    let gang_id = "x2-gang-watch";
    let control_id = "x2-gang-watch-caller";

    let (status, body) = rest_call(
        &app,
        Method::POST,
        "/api/v1/submit",
        Some(serde_json::json!({
            "manifest": gang_manifest(gang_id),
            "drain": false,
            "idempotency_token": "x2-gang-submit-token",
            "hosts": "target"
        })),
    )
    .await;
    assert_ok(status, &body);
    let rank_id = body["running"][0]["job_id"]
        .as_str()
        .expect("gang rank id")
        .to_owned();

    let start_request = serde_json::json!({
        "control_id": control_id,
        "kind": "gang",
        "gang_id": gang_id,
        "hosts": "target",
        "grace_secs": 1,
        "interval_secs": 1,
        "on_worker_exit": "notify",
        "plan": false
    });
    let (status, started) = rest_call(
        &app,
        Method::POST,
        "/api/v1/watch",
        Some(start_request.clone()),
    )
    .await;
    assert_ok(status, &started);
    let operation_id = started["operation_id"]
        .as_str()
        .expect("gang watch operation id")
        .to_owned();
    assert_eq!(started["kind"], "gang", "{started}");
    assert!(
        started["state"] == "running" || started["state"] == "starting",
        "{started}"
    );
    assert_eq!(started["snapshot"]["manifest_id"], gang_id, "{started}");
    assert_eq!(
        started["snapshot"]["members"][0]["job_id"], rank_id,
        "{started}"
    );

    let session = McpSession::start(fixture.deck.clone()).await;
    let mcp_started = session.call("watch_start", start_request).await;
    assert_eq!(mcp_started["operation_id"], operation_id, "{mcp_started}");
    assert_eq!(mcp_started["idempotent"], true, "{mcp_started}");

    let (status, body) = rest_call(
        &app,
        Method::GET,
        &format!("/api/v1/watch/{operation_id}?control_id={control_id}"),
        None,
    )
    .await;
    assert_ok(status, &body);
    assert_eq!(body["operation_id"], operation_id, "{body}");
    assert_eq!(body["kind"], "gang", "{body}");
    assert_eq!(body["snapshot"]["members"][0]["job_id"], rank_id, "{body}");

    let mcp_status = session
        .call(
            "watch_status",
            serde_json::json!({"operation_id": operation_id, "control_id": control_id}),
        )
        .await;
    assert_eq!(mcp_status["operation_id"], operation_id, "{mcp_status}");
    assert_eq!(mcp_status["kind"], "gang", "{mcp_status}");

    let mcp_stopped = session
        .call(
            "watch_stop",
            serde_json::json!({"operation_id": operation_id, "control_id": control_id}),
        )
        .await;
    assert_eq!(mcp_stopped["state"], "detached", "{mcp_stopped}");
    assert_eq!(mcp_stopped["attached"], false, "{mcp_stopped}");

    let (status, stopped) = rest_call(
        &app,
        Method::POST,
        &format!("/api/v1/watch/{operation_id}/stop"),
        Some(serde_json::json!({"control_id": control_id})),
    )
    .await;
    assert_ok(status, &stopped);
    assert_eq!(stopped["state"], "detached", "{stopped}");
    assert_eq!(stopped["attached"], false, "{stopped}");

    let mcp_status = session
        .call(
            "watch_status",
            serde_json::json!({"operation_id": operation_id, "control_id": control_id}),
        )
        .await;
    assert_eq!(mcp_status["state"], "detached", "{mcp_status}");
    assert_eq!(mcp_status["attached"], false, "{mcp_status}");

    let ranks = session
        .call(
            "job_status",
            serde_json::json!({"gang_id": gang_id, "hosts": "target"}),
        )
        .await;
    assert_eq!(ranks["ranks"].as_array().map(Vec::len), Some(1), "{ranks}");
    assert_eq!(ranks["ranks"][0]["job_id"], rank_id, "{ranks}");
    assert_eq!(ranks["ranks"][0]["status"], "running", "{ranks}");

    let (status, body) = rest_call(
        &app,
        Method::POST,
        &format!("/api/v1/jobs/{rank_id}/cancel"),
        None,
    )
    .await;
    assert_ok(status, &body);
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["cancelled"][0]["stopped"], true, "{body}");
    let _ = wait_rest_terminal(&app, &rank_id).await;

    let (status, body) = rest_call(
        &app,
        Method::POST,
        "/api/v1/submit",
        Some(serde_json::json!({
            "manifest": detail_manifest("gang-ledger-sentinel"),
            "drain": true,
            "idempotency_token": "x2-gang-ledger-token",
            "hosts": "target"
        })),
    )
    .await;
    assert_ok(status, &body);
    assert_eq!(body["finished"].as_array().map(Vec::len), Some(1), "{body}");

    session.close().await;
    fixture.assert_quiescent().await;
    fixture.assert_store_sentinels(&["submit", "job_cancel"]);
    record_isolated_child_result("assertions-passed\n");
}
