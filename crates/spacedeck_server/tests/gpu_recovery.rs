//! Served capacity-policy propagation over HTTP and MCP (Y3/).

#![cfg(all(feature = "http", feature = "mcp"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]
#![allow(clippy::too_many_lines)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt as _;
use rmcp::model::{CallToolRequestParams, ClientCapabilities, ClientConfig, Implementation};
use rmcp::service::RunningService;
use rmcp::{RoleClient, ServiceExt as _};
use spacedeck::Inventory;
use spacedeck::plan::PlanStore;
use spacedeck::telemetry::HostSample;
use spacedeck::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
use spacedeck_server::answers::FreeHost;
use spacedeck_server::{Spacedeck, http};
use std::path::PathBuf;
use std::{fs, process};
use tokio::task::JoinHandle;
use tokio::{io, time};
use tower::ServiceExt as _;

const TOKEN: &str = "gpu-recovery-test-token";
static FIXTURE_SERIAL: AtomicUsize = AtomicUsize::new(0);

#[derive(Clone, Copy, PartialEq, Eq)]
enum RecoveryKind {
    Healthy,
    Unhealthy,
    Unsupported,
    Unknown,
}

#[derive(Clone)]
struct RecoveryTransport {
    sequences: Arc<Mutex<BTreeMap<String, Vec<RecoveryKind>>>>,
    cursors: Arc<Mutex<BTreeMap<String, usize>>>,
    active: Arc<Mutex<BTreeMap<String, RecoveryKind>>>,
}

impl RecoveryTransport {
    fn new(sequences: impl IntoIterator<Item = (&'static str, Vec<RecoveryKind>)>) -> Self {
        Self {
            sequences: Arc::new(Mutex::new(
                sequences
                    .into_iter()
                    .map(|(host, states)| (host.to_owned(), states))
                    .collect(),
            )),
            cursors: Arc::new(Mutex::new(BTreeMap::new())),
            active: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    fn start_probe(&self, host: &str) -> RecoveryKind {
        let state = {
            let sequences = self.sequences.lock().expect("recovery sequences lock");
            let states = sequences
                .get(host)
                .expect("every fixture host has a recovery sequence");
            let mut cursors = self.cursors.lock().expect("recovery cursors lock");
            let cursor = cursors.entry(host.to_owned()).or_default();
            let state = states
                .get(*cursor)
                .copied()
                .or_else(|| states.last().copied())
                .expect("recovery sequence is non-empty");
            *cursor = cursor.saturating_add(1);
            state
        };
        self.active
            .lock()
            .expect("active recovery lock")
            .insert(host.to_owned(), state);
        state
    }

    fn active_state(&self, host: &str) -> RecoveryKind {
        self.active
            .lock()
            .expect("active recovery lock")
            .get(host)
            .copied()
            .expect("recovery query has a readiness phase")
    }

    fn finish_probe(&self, host: &str) {
        self.active
            .lock()
            .expect("active recovery lock")
            .remove(host);
    }
}

impl Transport for RecoveryTransport {
    fn exec<'a>(
        &'a self,
        host: &'a spacedeck::Host,
        command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let host_name = host.name.clone();
        let command = command.to_owned();
        let decoded = decode_wire_script(&command);
        let transport = self.clone();
        Box::pin(async move {
            // Recovery, capability, telemetry and lease scripts all retain
            // the production bootstrap delivery. Classify the decoded script,
            // never an obsolete plain-command approximation of the protocol.
            let command = decoded.as_deref().unwrap_or(&command);
            if command.contains("printf '%s\\n' ready") {
                let state = transport.start_probe(&host_name);
                if state == RecoveryKind::Unknown {
                    transport.finish_probe(&host_name);
                    return Err(TransportError::ExecFailed {
                        host: host_name,
                        message: "synthetic recovery transport failure".to_owned(),
                    });
                }
                return Ok(outcome("ready\n"));
            }
            if command.contains("--help-query-gpu") {
                return Ok(outcome(
                    "gpu_recovery_action\nremapped_rows.pending\nremapped_rows.failure\nretired_pages.pending\n",
                ));
            }
            if command.contains("--query-gpu=index,uuid,") {
                let state = transport.active_state(&host_name);
                let values = match state {
                    RecoveryKind::Healthy => "0, GPU-fixture, None, No, No, No\n",
                    RecoveryKind::Unhealthy => "0, GPU-fixture, Reset, No, No, No\n",
                    RecoveryKind::Unsupported => "0, GPU-fixture, N/A, N/A, N/A, N/A\n",
                    RecoveryKind::Unknown => panic!("unknown fails readiness"),
                };
                transport.finish_probe(&host_name);
                return Ok(outcome(values));
            }
            if command.contains(" nvidia-smi -q ") {
                transport.finish_probe(&host_name);
                return Ok(outcome("GPU 0\nGPU Recovery Action : None\n"));
            }

            Ok(outcome(&combined_probe_output(&host_name)))
        })
    }
}

fn decode_wire_script(command: &str) -> Option<String> {
    let encoded = command
        .split_whitespace()
        .find_map(|word| word.strip_prefix("SPACEDECK_SCRIPT_B64="))?;
    let mut bytes = Vec::with_capacity(encoded.len() * 3 / 4);
    let mut accumulator = 0_u32;
    let mut bits = 0_u8;
    for character in encoded.bytes() {
        if character == b'=' {
            break;
        }
        let value = match character {
            b'A'..=b'Z' => character - b'A',
            b'a'..=b'z' => character - b'a' + 26,
            b'0'..=b'9' => character - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        accumulator = (accumulator << 6) | u32::from(value);
        bits = bits.saturating_add(6);
        while bits >= 8 {
            bits -= 8;
            bytes.push(u8::try_from((accumulator >> bits) & 0xff).ok()?);
        }
    }
    String::from_utf8(bytes).ok()
}

fn outcome(stdout: &str) -> ExecOutcome {
    ExecOutcome {
        exit: Some(0),
        stdout: stdout.to_owned(),
        stderr: String::new(),
        truncated: false,
    }
}

fn combined_probe_output(host: &str) -> String {
    format!(
        "uname=Linux x86_64\nhost={host}\nsh=yes\nsetsid=yes\nsetsid_wait=yes\nbase64=-d\n\
         proc=yes\nmachine_id=machine-{host}\nboot_id=boot-{host}\nhome_fstype=ext4\n\
         home_dev=/dev/test\npath=/usr/bin:/bin\nhome=/tmp\n\
         has_rsync=yes\nhas_curl=yes\nhas_wget=yes\nhas_git=yes\nhas_sudo=yes\n\
         has_chezmoi=yes\nhas_python3=yes\nhas_zellij=yes\nhas_tmux=yes\nhas_ethtool=yes\n\
         gpu=nvidia\ngpu_count=1\nuptime=42\nload=0.1 0.2 0.3\nmem_total=100\nmem_avail=80\n\
         gpu_procs=0\ngpu=0, NVIDIA Test, 8192, 0, 1, 40, GPU-{host}\n"
    )
}

struct FixtureRoot(PathBuf);

impl FixtureRoot {
    fn new(label: &str) -> Self {
        let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
        Self(spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-gpu-recovery-{}-{label}-{serial}",
            process::id(),
        )))
    }
}

impl Drop for FixtureRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn deck(transport: RecoveryTransport, label: &str) -> (Spacedeck, FixtureRoot) {
    let root = FixtureRoot::new(label);
    let config_text = format!(
        "[defaults]\nmax_concurrent = 4\nconnect_timeout = \"1s\"\nhandshake_timeout = \"1s\"\ntelemetry_timeout = \"1s\"\nsampler_ttl = \"1h\"\n\n[hosts.healthy]\naddr = \"healthy.example\"\ngpus = 1\nstate_root = {:?}\n\n[hosts.unhealthy]\naddr = \"unhealthy.example\"\ngpus = 1\nstate_root = {:?}\n\n[hosts.unsupported]\naddr = \"unsupported.example\"\ngpus = 1\nstate_root = {:?}\n\n[hosts.unknown]\naddr = \"unknown.example\"\ngpus = 1\nstate_root = {:?}\n\n[hosts.explicit]\naddr = \"explicit.example\"\ngpus = 1\nslots = 3\nstate_root = {:?}\n",
        root.0.display(),
        root.0.display(),
        root.0.display(),
        root.0.display(),
        root.0.display(),
    );
    let (config, inventory) = Inventory::from_toml(&config_text).expect("recovery inventory");
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(transport),
        PlanStore::at(root.0.join("plans")),
        None,
        None,
        None,
    );
    (deck, root)
}

async fn http_call(deck: &Spacedeck, path: &str) -> serde_json::Value {
    let response = time::timeout(
        Duration::from_secs(5),
        http::router(deck.clone(), TOKEN.to_owned()).oneshot(
            Request::builder()
                .uri(path)
                .header("authorization", format!("Bearer {TOKEN}"))
                .body(Body::empty())
                .expect("HTTP request"),
        ),
    )
    .await
    .expect("HTTP call must complete")
    .expect("HTTP response");
    assert_eq!(response.status(), StatusCode::OK, "{path}");
    serde_json::from_slice(
        &response
            .into_body()
            .collect()
            .await
            .expect("HTTP body")
            .to_bytes(),
    )
    .expect("HTTP JSON")
}

struct McpFixture {
    client: Option<RunningService<RoleClient, ClientConfig>>,
    server: Option<JoinHandle<()>>,
}

impl McpFixture {
    async fn start(deck: Spacedeck) -> Self {
        let (client_side, server_side) = io::duplex(1 << 16);
        let (server_read, server_write) = io::split(server_side);
        let server = tokio::spawn(async move {
            let Ok(running) = deck.serve((server_read, server_write)).await else {
                return;
            };
            let _ = running.waiting().await;
        });
        let info = ClientConfig::new(
            ClientCapabilities::default(),
            Implementation::new("gpu-recovery-test", "0.0.1"),
        );
        let (client_read, client_write) = io::split(client_side);
        let client = time::timeout(
            Duration::from_secs(5),
            info.serve((client_read, client_write)),
        )
        .await
        .expect("MCP handshake timeout")
        .expect("MCP handshake");
        Self {
            client: Some(client),
            server: Some(server),
        }
    }

    async fn call(&self, name: &str, arguments: serde_json::Value) -> serde_json::Value {
        let answer = time::timeout(
            Duration::from_secs(5),
            self.client.as_ref().expect("MCP client").call_tool(
                CallToolRequestParams::new(name.to_owned())
                    .with_arguments(arguments.as_object().expect("MCP object arguments").clone()),
            ),
        )
        .await
        .expect("MCP call timeout")
        .expect("MCP answer");
        serde_json::to_value(&answer.structured_content).expect("MCP JSON")
    }

    async fn schemas(&self) -> BTreeMap<String, serde_json::Value> {
        let listed = time::timeout(
            Duration::from_secs(5),
            self.client.as_ref().expect("MCP client").list_tools(None),
        )
        .await
        .expect("MCP tools/list timeout")
        .expect("MCP tools/list");
        listed
            .tools
            .iter()
            .filter(|tool| tool.name == "fleet_status" || tool.name == "free_slots")
            .map(|tool| {
                (
                    tool.name.to_string(),
                    serde_json::to_value(tool.output_schema.as_ref().expect("outputSchema"))
                        .expect("schema JSON"),
                )
            })
            .collect()
    }

    async fn shutdown(mut self) {
        if let Some(client) = self.client.take() {
            let _ = time::timeout(Duration::from_secs(5), client.cancel()).await;
        }
        if let Some(mut server) = self.server.take() {
            server.abort();
            let _ = time::timeout(Duration::from_secs(5), &mut server).await;
        }
    }
}

impl Drop for McpFixture {
    fn drop(&mut self) {
        if let Some(server) = self.server.take() {
            server.abort();
        }
    }
}

fn state_rows(body: &serde_json::Value, field: &str) -> BTreeMap<String, serde_json::Value> {
    body[field]
        .as_array()
        .expect("answer rows")
        .iter()
        .map(|row| {
            let host = row["host"].as_str().expect("row host").to_owned();
            (host, row["capacity_policy"].clone())
        })
        .collect()
}

fn free_rows(body: &serde_json::Value) -> BTreeMap<String, serde_json::Value> {
    body["candidates"]
        .as_array()
        .expect("free candidates")
        .iter()
        .map(|row| {
            let host = row["host"].as_str().expect("free host").to_owned();
            (host, row.clone())
        })
        .collect()
}

fn schema_contains(value: &serde_json::Value, key: &str) -> bool {
    match value {
        serde_json::Value::Object(map) => {
            map.contains_key(key) || map.values().any(|value| schema_contains(value, key))
        }
        serde_json::Value::Array(values) => values.iter().any(|value| schema_contains(value, key)),
        _ => false,
    }
}

fn test_sequences() -> Vec<(&'static str, Vec<RecoveryKind>)> {
    vec![
        ("healthy", vec![RecoveryKind::Healthy]),
        ("unhealthy", vec![RecoveryKind::Unhealthy]),
        ("unsupported", vec![RecoveryKind::Unsupported]),
        ("unknown", vec![RecoveryKind::Unknown]),
        ("explicit", vec![RecoveryKind::Unhealthy]),
    ]
}

#[tokio::test]
async fn http_and_mcp_preserve_capacity_policy_states_and_schema() {
    let (deck, _root) = deck(RecoveryTransport::new(test_sequences()), "parity");
    let http_fleet = http_call(&deck, "/api/v1/fleet?hosts=@all").await;
    let http_free = http_call(&deck, "/api/v1/free?hosts=@all").await;
    let mcp = McpFixture::start(deck.clone()).await;
    let mcp_fleet = mcp
        .call("fleet_status", serde_json::json!({"hosts": "@all"}))
        .await;
    let mcp_free = mcp
        .call("free_slots", serde_json::json!({"hosts": "@all"}))
        .await;
    let schemas = mcp.schemas().await;

    assert_eq!(
        state_rows(&http_fleet, "results"),
        state_rows(&mcp_fleet, "hosts")
    );
    assert_eq!(
        free_rows(&http_free),
        free_rows(&mcp_free),
        "HTTP and MCP free rows must carry identical policy facts"
    );
    for schema in schemas.values() {
        assert!(schema_contains(schema, "capacity_policy"), "{schema}");
        assert!(schema_contains(schema, "configured"), "{schema}");
        assert!(schema_contains(schema, "effective"), "{schema}");
        assert!(schema_contains(schema, "recovery"), "{schema}");
        assert!(schema_contains(schema, "warning"), "{schema}");
    }

    let fleet = state_rows(&http_fleet, "results");
    assert_eq!(fleet["healthy"]["recovery"]["state"], "healthy");
    assert_eq!(fleet["healthy"]["effective"], 1);
    assert_eq!(fleet["unhealthy"]["recovery"]["state"], "unhealthy");
    assert_eq!(fleet["unhealthy"]["effective"], 0);
    assert_eq!(fleet["unsupported"]["recovery"]["state"], "unsupported");
    assert_eq!(fleet["unsupported"]["effective"], 1);
    assert_eq!(fleet["unknown"]["recovery"]["state"], "unknown");
    assert_eq!(fleet["unknown"]["effective"], 1);
    assert!(
        fleet["unknown"]["recovery"]["error"]
            .as_str()
            .is_some_and(|error| error.contains("transport failed"))
    );
    assert_eq!(fleet["explicit"]["recovery"]["state"], "unhealthy");
    assert_eq!(fleet["explicit"]["configured"], 3);
    assert_eq!(fleet["explicit"]["effective"], 3);
    assert!(fleet["explicit"]["warning"].as_str().is_some());

    let free = free_rows(&http_free);
    for host in ["healthy", "unhealthy", "unsupported", "unknown", "explicit"] {
        assert_eq!(free[host]["capacity_policy"], fleet[host]);
        assert_eq!(free[host]["capacity"], fleet[host]["effective"]);
    }
    assert_eq!(free["unknown"]["capacity"], 1);
    assert!(free["unknown"]["capacity_policy"].is_object());
    mcp.shutdown().await;
}

#[tokio::test]
async fn fresh_recovery_changes_capacity_without_stale_telemetry() {
    let transport = RecoveryTransport::new([
        (
            "healthy",
            vec![RecoveryKind::Healthy, RecoveryKind::Unhealthy],
        ),
        ("unhealthy", vec![RecoveryKind::Healthy]),
        ("unsupported", vec![RecoveryKind::Healthy]),
        ("unknown", vec![RecoveryKind::Healthy]),
        ("explicit", vec![RecoveryKind::Healthy]),
    ]);
    let (deck, _root) = deck(transport, "fresh");
    let first = http_call(&deck, "/api/v1/fleet?hosts=healthy").await;
    let second = http_call(&deck, "/api/v1/fleet?hosts=healthy").await;
    assert_eq!(
        first["results"][0]["capacity_policy"]["recovery"]["state"],
        "healthy"
    );
    assert_eq!(first["results"][0]["capacity_policy"]["effective"], 1);
    assert_eq!(
        second["results"][0]["capacity_policy"]["recovery"]["state"],
        "unhealthy"
    );
    assert_eq!(second["results"][0]["capacity_policy"]["effective"], 0);
    assert_eq!(first["results"][0]["load"], second["results"][0]["load"]);
}

#[test]
fn old_wire_samples_and_free_rows_omit_unobserved_policy() {
    let old: HostSample = serde_json::from_value(serde_json::json!({
        "host": "legacy",
        "reachable": true,
        "slots": 1
    }))
    .expect("old HostSample wire");
    assert!(old.capacity_policy.is_none());
    let encoded = serde_json::to_value(&old).expect("HostSample JSON");
    assert!(encoded.get("capacity_policy").is_none(), "{encoded}");

    let free = FreeHost {
        host: "legacy".to_owned(),
        free: 1,
        capacity: 1,
        capacity_policy: None,
        tags: Vec::new(),
        gpus: 0,
        mem_available_mb: None,
    };
    let encoded = serde_json::to_value(free).expect("FreeHost JSON");
    assert!(encoded.get("capacity_policy").is_none(), "{encoded}");
}
