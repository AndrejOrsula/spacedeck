//! Served Fleet keeps measured job support beside telemetry.

#![cfg(all(feature = "http", feature = "mcp"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt as _;
use rmcp::model::{CallToolRequestParams, ClientCapabilities, ClientInfo, Implementation};
use rmcp::ServiceExt as _;
use spacedeck::plan::PlanStore;
use spacedeck::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
use spacedeck::Inventory;
use spacedeck_server::http::router;
use spacedeck_server::Spacedeck;
use tower::ServiceExt as _;

const TOKEN: &str = "fleet-capability-test-token";

const INVENTORY: &str = r#"
[hosts.supported]
addr = "supported.example"
[hosts.degraded]
addr = "degraded.example"
[hosts.unsupported]
addr = "unsupported.example"
[hosts.noid]
addr = "noid.example"
[hosts.unknown]
addr = "unknown.example"
[hosts.telemetry_failed]
addr = "telemetry-failed.example"
[hosts.numeric]
addr = "numeric.example"
[hosts.gb10]
addr = "gb10.example"
[hosts.garbled]
addr = "garbled.example"
[hosts.mixed]
addr = "mixed.example"
"#;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProbeKind {
    Telemetry,
    Capability,
    Recovery,
}

#[derive(Clone, Default)]
struct FleetTransport {
    calls: Arc<Mutex<Vec<(String, ProbeKind)>>>,
}

impl FleetTransport {
    fn calls(&self) -> Vec<(String, ProbeKind)> {
        self.calls.lock().expect("call log lock").clone()
    }
}

impl Transport for FleetTransport {
    fn exec<'a>(
        &'a self,
        host: &'a spacedeck::Host,
        command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let host_name = host.name.clone();
        let script = decode_wire_script(command).expect("bootstrap-encoded probe");
        let kind = if script.starts_with("gpu_deadline") {
            ProbeKind::Telemetry
        } else if script == spacedeck::capability::PROBE_SCRIPT {
            ProbeKind::Capability
        } else {
            assert!(
                script.contains("printf '%s\\n' ready"),
                "unexpected probe: {script}"
            );
            ProbeKind::Recovery
        };
        self.calls
            .lock()
            .expect("call log lock")
            .push((host_name.clone(), kind));
        Box::pin(async move {
            if kind == ProbeKind::Telemetry && host_name == "telemetry_failed" {
                return Err(TransportError::ExecFailed {
                    host: host_name,
                    message: "synthetic telemetry failure".to_owned(),
                });
            }
            if kind == ProbeKind::Capability && host_name == "unknown" {
                return Err(TransportError::Unreachable {
                    host: host_name,
                    message: "synthetic capability timeout".to_owned(),
                });
            }
            let stdout = match kind {
                ProbeKind::Telemetry => telemetry_output(&host_name),
                ProbeKind::Capability => capability_output(&host_name),
                ProbeKind::Recovery => "absent\n".to_owned(),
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

fn capability_output(host: &str) -> String {
    let (setsid, setsid_wait, machine_id, python3) = match host {
        "supported" => ("yes", "yes", "machine-supported", "yes"),
        "degraded" => ("yes", "no", "machine-degraded", "yes"),
        "unsupported" => ("no", "no", "machine-unsupported", "yes"),
        "noid" => ("yes", "yes", "", "yes"),
        _ => ("yes", "yes", "machine-unknown", "yes"),
    };
    format!(
        "uname=Linux x86_64\nhost={host}\nsh=yes\nsetsid={setsid}\nsetsid_wait={setsid_wait}\n\
         base64=-d\nproc=yes\nmachine_id={machine_id}\nboot_id=boot-{host}\n\
         has_python3={python3}\npath=/usr/bin:/bin\nhome=/tmp\n"
    )
}

fn telemetry_output(host: &str) -> String {
    let gpus = match host {
        "numeric" => "gpu=0, NVIDIA Numeric, 8192, 1024, 50, 60, uuid-numeric\n",
        "gb10" => "gpu=0, NVIDIA GB10, [N/A], [N/A], 0, 45, uuid-gb10\n",
        "garbled" => "gpu=0, NVIDIA Garbled, malformed, 256, 20, 50, uuid-garbled\n",
        "mixed" => {
            "gpu=0, NVIDIA Numeric, 4096, 512, 10, 55, uuid-mixed-0\n\
             gpu=1, NVIDIA GB10, [N/A], [N/A], 0, 45, uuid-mixed-1\n\
             gpu=2, NVIDIA Partial, [N/A], 256, 30, 65, uuid-mixed-2\n"
        }
        _ => "",
    };
    format!("uptime=42\nload=0.1 0.2 0.3\nmem_total=100\nmem_avail=80\n{gpus}")
}

struct FixtureRoot(std::path::PathBuf);

impl FixtureRoot {
    fn new(label: &str) -> Self {
        use std::sync::atomic::{AtomicUsize, Ordering};

        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let suffix = NEXT.fetch_add(1, Ordering::Relaxed);
        Self(std::env::temp_dir().join(format!(
            "spacedeck-fleet-capability-{}-{label}-{suffix}",
            std::process::id()
        )))
    }
}

impl Drop for FixtureRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn deck(transport: FleetTransport) -> (Spacedeck, FixtureRoot) {
    let (config, inventory) = Inventory::from_toml(INVENTORY).expect("fleet inventory");
    let root = FixtureRoot::new("deck");
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(transport),
        PlanStore::at(root.0.clone()),
        None,
        None,
        None,
    );
    (deck, root)
}

async fn http_fleet(deck: Spacedeck) -> serde_json::Value {
    tokio::time::timeout(Duration::from_secs(5), async move {
        let response = router(deck, TOKEN.to_owned())
            .oneshot(
                Request::builder()
                    .uri("/api/v1/fleet?hosts=@all")
                    .header("authorization", format!("Bearer {TOKEN}"))
                    .body(Body::empty())
                    .expect("fleet request"),
            )
            .await
            .expect("fleet response");
        assert_eq!(response.status(), StatusCode::OK);
        serde_json::from_slice(
            &response
                .into_body()
                .collect()
                .await
                .expect("fleet body")
                .to_bytes(),
        )
        .expect("fleet JSON")
    })
    .await
    .expect("HTTP Fleet must complete within five seconds")
}

struct McpFixture {
    client: Option<rmcp::service::RunningService<rmcp::RoleClient, ClientInfo>>,
    server: Option<tokio::task::JoinHandle<()>>,
}

impl McpFixture {
    async fn shutdown(mut self) {
        if let Some(client) = self.client.take() {
            let _ = tokio::time::timeout(Duration::from_secs(5), client.cancel()).await;
        }
        let Some(mut server) = self.server.take() else {
            return;
        };
        server.abort();
        let _ = tokio::time::timeout(Duration::from_secs(5), &mut server).await;
    }
}

impl Drop for McpFixture {
    fn drop(&mut self) {
        if let Some(server) = self.server.take() {
            server.abort();
        }
    }
}

async fn mcp_client(deck: Spacedeck) -> McpFixture {
    let (client_side, server_side) = tokio::io::duplex(1 << 16);
    let (server_read, server_write) = tokio::io::split(server_side);
    let server = tokio::spawn(async move {
        let Ok(running) = deck.serve((server_read, server_write)).await else {
            return;
        };
        let _ = running.waiting().await;
    });
    let info = ClientInfo::new(
        ClientCapabilities::default(),
        Implementation::new("fleet-capability-test", "0.0.1"),
    );
    let (client_read, client_write) = tokio::io::split(client_side);
    let client = match tokio::time::timeout(
        Duration::from_secs(5),
        info.serve((client_read, client_write)),
    )
    .await
    {
        Ok(Ok(client)) => client,
        Ok(Err(error)) => {
            server.abort();
            let _ = tokio::time::timeout(Duration::from_secs(5), server).await;
            panic!("MCP client handshake: {error}");
        }
        Err(_) => {
            server.abort();
            let _ = tokio::time::timeout(Duration::from_secs(5), server).await;
            panic!("MCP client handshake timed out");
        }
    };
    McpFixture {
        client: Some(client),
        server: Some(server),
    }
}

async fn mcp_fleet(fixture: &McpFixture) -> serde_json::Value {
    let answer = tokio::time::timeout(
        Duration::from_secs(5),
        fixture
            .client
            .as_ref()
            .expect("MCP client is running")
            .call_tool(
                CallToolRequestParams::new("fleet_status").with_arguments(
                    serde_json::json!({"hosts": "@all"})
                        .as_object()
                        .expect("arguments")
                        .clone(),
                ),
            ),
    )
    .await
    .expect("MCP Fleet call must complete within five seconds")
    .expect("fleet_status answer");
    serde_json::to_value(&answer.structured_content).expect("fleet_status JSON")
}

async fn mcp_fleet_schema(fixture: &McpFixture) -> serde_json::Value {
    let listed = tokio::time::timeout(
        Duration::from_secs(5),
        fixture
            .client
            .as_ref()
            .expect("MCP client is running")
            .list_tools(None),
    )
    .await
    .expect("MCP tools/list must complete within five seconds")
    .expect("MCP tools/list answer");
    let tool = listed
        .tools
        .iter()
        .find(|tool| tool.name == "fleet_status")
        .expect("fleet_status tool");
    serde_json::to_value(
        tool.output_schema
            .as_ref()
            .expect("fleet_status outputSchema"),
    )
    .expect("fleet_status outputSchema JSON")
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

fn rows(body: &serde_json::Value, field: &str) -> BTreeMap<String, serde_json::Value> {
    body[field]
        .as_array()
        .expect("fleet rows")
        .iter()
        .map(|row| {
            let host = row["host"].as_str().expect("host").to_owned();
            (
                host,
                serde_json::json!({
                    "reachable": row["reachable"],
                    "load": row["load"],
                    "mem_total_kb": row["mem_total_kb"],
                    "mem_available_kb": row["mem_available_kb"],
                    "gpus": row["gpus"],
                    "error": row["error"],
                    "job_support": row["job_support"],
                    "job_support_error": row["job_support_error"],
                }),
            )
        })
        .collect()
}

fn memory_property(value: &serde_json::Value) -> Option<(&serde_json::Value, bool)> {
    match value {
        serde_json::Value::Object(map) => {
            if let Some(properties) = map.get("properties").and_then(serde_json::Value::as_object) {
                if let Some(memory) = properties.get("memory") {
                    let required = map
                        .get("required")
                        .and_then(serde_json::Value::as_array)
                        .is_some_and(|fields| fields.iter().any(|field| field == "memory"));
                    return Some((memory, !required));
                }
            }
            map.values().find_map(memory_property)
        }
        serde_json::Value::Array(values) => values.iter().find_map(memory_property),
        _ => None,
    }
}

fn memory_enum_values(
    schema: &serde_json::Value,
    root: &serde_json::Value,
    values: &mut std::collections::BTreeSet<String>,
) {
    let Some(map) = schema.as_object() else {
        return;
    };
    if let Some(enum_values) = map.get("enum").and_then(serde_json::Value::as_array) {
        values.extend(
            enum_values
                .iter()
                .filter_map(serde_json::Value::as_str)
                .map(str::to_owned),
        );
    }
    if let Some(constant) = map.get("const").and_then(serde_json::Value::as_str) {
        values.insert(constant.to_owned());
    }
    if let Some(reference) = map.get("$ref").and_then(serde_json::Value::as_str) {
        if let Some(name) = reference.strip_prefix("#/$defs/") {
            if let Some(definition) = root
                .get("$defs")
                .and_then(serde_json::Value::as_object)
                .and_then(|defs| defs.get(name))
            {
                memory_enum_values(definition, root, values);
            }
        }
    }
    for key in ["anyOf", "oneOf", "allOf"] {
        if let Some(choices) = map.get(key).and_then(serde_json::Value::as_array) {
            for choice in choices {
                memory_enum_values(choice, root, values);
            }
        }
    }
}

fn assert_gpu_memory_rows(rows: &BTreeMap<String, serde_json::Value>, schema: &serde_json::Value) {
    let numeric = &rows["numeric"]["gpus"][0];
    assert_eq!(numeric["memory"], "supported");
    assert_eq!(numeric["memory_total_mb"], 8192);
    assert_eq!(numeric["memory_used_mb"], 1024);

    let gb10 = &rows["gb10"]["gpus"][0];
    assert_eq!(gb10["memory"], "unsupported");
    assert!(gb10["memory_total_mb"].is_null());
    assert!(gb10["memory_used_mb"].is_null());

    let garbled = &rows["garbled"]["gpus"][0];
    assert_eq!(garbled["memory"], "unknown");
    assert!(garbled["memory_total_mb"].is_null());
    assert_eq!(garbled["memory_used_mb"], 256);

    let mixed = rows["mixed"]["gpus"].as_array().expect("mixed GPUs");
    assert_eq!(mixed.len(), 3);
    assert_eq!(mixed[0]["memory"], "supported");
    assert_eq!(mixed[0]["memory_total_mb"], 4096);
    assert_eq!(mixed[1]["memory"], "unsupported");
    assert_eq!(mixed[1]["memory_total_mb"], serde_json::Value::Null);
    assert_eq!(mixed[2]["memory"], "unknown");
    assert_eq!(mixed[2]["memory_total_mb"], serde_json::Value::Null);
    assert_eq!(mixed[2]["memory_used_mb"], 256);

    let (memory_schema, optional) = memory_property(schema).expect("GPU memory property");
    assert!(optional, "GPU memory marker must remain optional: {schema}");
    let mut values = std::collections::BTreeSet::new();
    memory_enum_values(memory_schema, schema, &mut values);
    assert_eq!(
        values,
        std::collections::BTreeSet::from([
            "supported".to_owned(),
            "unsupported".to_owned(),
            "unknown".to_owned(),
        ]),
        "GPU memory schema must publish all three states: {schema}"
    );
}

#[tokio::test]
async fn http_and_mcp_fleet_preserve_support_classes_and_cached_probes() {
    let transport = FleetTransport::default();
    let (deck, _root) = deck(transport.clone());
    let http = http_fleet(deck.clone()).await;
    let fixture = mcp_client(deck).await;
    let mcp = mcp_fleet(&fixture).await;
    let schema = mcp_fleet_schema(&fixture).await;

    assert_eq!(rows(&http, "results"), rows(&mcp, "hosts"));
    assert!(schema_contains(&schema, "job_support"), "{schema}");
    assert!(schema_contains(&schema, "job_support_error"), "{schema}");
    let http_rows = rows(&http, "results");
    assert_eq!(http_rows["supported"]["job_support"], "supported");
    assert_eq!(http_rows["degraded"]["job_support"], "degraded");
    assert_eq!(http_rows["unsupported"]["job_support"], "unsupported");
    assert_eq!(http_rows["noid"]["job_support"], "unsupported");
    assert_eq!(http_rows["unknown"]["reachable"], true);
    assert!(http_rows["unknown"]["job_support"].is_null());
    assert!(http_rows["unknown"]["job_support_error"]
        .as_str()
        .is_some_and(|error| error.contains("synthetic capability timeout")));
    assert_eq!(
        http_rows["supported"]["load"],
        serde_json::json!([0.1, 0.2, 0.3])
    );
    assert_eq!(http_rows["supported"]["mem_total_kb"], 100);
    assert_eq!(http_rows["supported"]["mem_available_kb"], 80);
    assert_eq!(http_rows["supported"]["error"], serde_json::Value::Null);
    assert_eq!(http_rows["telemetry_failed"]["job_support"], "supported");
    assert_eq!(http_rows["telemetry_failed"]["reachable"], false);
    assert!(http_rows["telemetry_failed"]["load"].is_null());
    assert!(http_rows["telemetry_failed"]["mem_total_kb"].is_null());
    assert!(http_rows["telemetry_failed"]["error"]
        .as_str()
        .is_some_and(|error| error.contains("synthetic telemetry failure")));

    assert_gpu_memory_rows(&http_rows, &schema);

    assert_probe_caching(&transport.calls());
    fixture.shutdown().await;
}

fn assert_probe_caching(calls: &[(String, ProbeKind)]) {
    for host in [
        "supported",
        "degraded",
        "unsupported",
        "noid",
        "telemetry_failed",
        "numeric",
        "gb10",
        "garbled",
        "mixed",
    ] {
        assert_eq!(
            calls
                .iter()
                .filter(|(called, kind)| called == host && *kind == ProbeKind::Capability)
                .count(),
            1,
            "measured support for {host} must be cached across faces"
        );
    }
    assert_eq!(
        calls
            .iter()
            .filter(|(called, kind)| called == "unknown" && *kind == ProbeKind::Capability)
            .count(),
        2,
        "an unknown probe remains retryable across faces"
    );
    for host in [
        "supported",
        "degraded",
        "unsupported",
        "noid",
        "unknown",
        "telemetry_failed",
        "numeric",
        "gb10",
        "garbled",
        "mixed",
    ] {
        assert_eq!(
            calls
                .iter()
                .filter(|(called, kind)| called == host && *kind == ProbeKind::Telemetry)
                .count(),
            1,
            "telemetry row for {host} must survive capability classification"
        );
    }
    for host in ["numeric", "gb10", "garbled", "mixed"] {
        assert_eq!(
            calls
                .iter()
                .filter(|(called, kind)| called == host && *kind == ProbeKind::Recovery)
                .count(),
            2,
            "recovery for {host} must be fresh across faces"
        );
    }
}
