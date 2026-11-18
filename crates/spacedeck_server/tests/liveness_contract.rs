//! Server-face propagation: one healthy row beside one uncertain row.
//!
//! The transport returns a complete poll frame, so the server exercises the
//! same listing and lookup seams the HTTP and MCP faces use. The target itself
//! is never contacted.

#![cfg(all(feature = "http", feature = "mcp-http"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt as _;
use rmcp::model::{
    CallToolRequestParams, CallToolResult, ClientCapabilities, ClientConfig, Implementation,
    ProtocolVersion,
};
use rmcp::service::{ClientLifecycleMode, RunningService};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::{ClientServiceExt as _, RoleClient};
use spacedeck::Inventory;
use spacedeck::audit::AuditLog;
use spacedeck::plan::PlanStore;
use spacedeck::transport::{BoxFuture, ExecOutcome, Transport, TransportError};
use spacedeck_server::{Spacedeck, http};
use std::path::PathBuf;
use std::{fs, process};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time;
use tower::ServiceExt as _;

const TOKEN: &str = "d075-server-face-token";
const GOOD: &str = "sd-01M0Q9KG24AKFRJAP7M14T8P3F";
const UNKNOWN: &str = "sd-01M0Q9KG24AKFRJAP7M14T8P3G";
const IO_TIMEOUT: Duration = Duration::from_secs(5);

const CAPABILITIES: &str = "\
uname=Linux x86_64
host=d075-fixture
sh=yes
setsid=yes
setsid_wait=yes
base64=-d
sha256=sha256sum
proc=yes
machine_id=d075-machine
boot_id=d075-boot
home=/tmp/d075-home
home_fstype=ext4
home_dev=/dev/test
linger=no
kill_user_processes=false
kill_user_conf=
gpu=none
nproc=4
path=/usr/bin:/bin
";

fn poll() -> String {
    format!(
        "boot_id\td075-boot\njob\t{GOOD}\trunning\t123\tyes,yes\t\tmixed\tmixed-gang\tno\tgood\tliveness=ok\njob\t{UNKNOWN}\trunning\t\tyes,yes\t\tmixed\tmixed-gang\tno\tunknown\tliveness=unknown:process_group_liveness_unknown\npoll_complete\t2\n"
    )
}

fn metadata(id: &str) -> String {
    serde_json::json!({
        "schema": "spacedeck/v1",
        "job_id": id,
        "manifest_id": "mixed",
        "gang_id": "mixed-gang",
        "rank": u32::from(id != GOOD),
        "tag": if id == GOOD { "good" } else { "unknown" },
        "host": "target",
        "owner": "d075-test",
        "submitted_at": "2026-09-20T00:00:00Z",
        "slots": [],
        "log_cap_bytes": 0,
        "axes": {"point": if id == GOOD { "good" } else { "unknown" }},
    })
    .to_string()
}

/// Decode the command envelope without adding a test-only dependency. The
/// production wire contract carries scripts as standard base64 in this
/// variable, and this fixture needs to distinguish poll from metadata reads.
fn decode_wire(command: &str) -> String {
    let encoded = command
        .split_once("SPACEDECK_SCRIPT_B64=")
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .map(|value| value.trim_matches('\''))
        .expect("wire command carries its script");
    let mut bytes = Vec::with_capacity(encoded.len() * 3 / 4);
    let mut group = [0u8; 4];
    let mut used = 0;
    for character in encoded.bytes() {
        if character == b'=' {
            group[used] = 64;
            used += 1;
        } else if let Some(value) = base64_value(character) {
            group[used] = value;
            used += 1;
        } else {
            continue;
        }
        if used == 4 {
            bytes.push((group[0] << 2) | (group[1] >> 4));
            if group[2] != 64 {
                bytes.push((group[1] << 4) | (group[2] >> 2));
            }
            if group[3] != 64 {
                bytes.push((group[2] << 6) | group[3]);
            }
            used = 0;
        }
    }
    String::from_utf8(bytes).expect("wire script is UTF-8")
}

/// Answers a batched metadata read the way the target script frames it: one
/// `present` record per requested job, in the order the script names them.
fn metadata_batch(script: &str) -> String {
    let mut ids: Vec<(usize, &str)> = [GOOD, UNKNOWN]
        .into_iter()
        .filter_map(|id| script.find(id).map(|at| (at, id)))
        .collect();
    ids.sort_unstable();
    let mut answer = "meta-batch-v1\n".to_owned();
    for (_, id) in &ids {
        let record = encode_base64(metadata(id).as_bytes());
        writeln!(answer, "record\t{id}\tpresent\t{record}").expect("write to String");
    }
    writeln!(answer, "count\t{}\ncomplete", ids.len()).expect("write to String");
    answer
}

fn encode_base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut encoded = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let group = [
            chunk[0],
            chunk.get(1).copied().unwrap_or(0),
            chunk.get(2).copied().unwrap_or(0),
        ];
        let sextets = [
            group[0] >> 2,
            ((group[0] & 0x03) << 4) | (group[1] >> 4),
            ((group[1] & 0x0f) << 2) | (group[2] >> 6),
            group[2] & 0x3f,
        ];
        for (index, sextet) in sextets.into_iter().enumerate() {
            if index <= chunk.len() {
                encoded.push(char::from(ALPHABET[usize::from(sextet)]));
            } else {
                encoded.push('=');
            }
        }
    }
    encoded
}

fn base64_value(character: u8) -> Option<u8> {
    match character {
        b'A'..=b'Z' => Some(character - b'A'),
        b'a'..=b'z' => Some(character - b'a' + 26),
        b'0'..=b'9' => Some(character - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

#[derive(Clone, Default)]
struct MixedTransport;

impl Transport for MixedTransport {
    fn exec<'a>(
        &'a self,
        _host: &'a spacedeck::Host,
        command: &'a str,
        _stdin: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<ExecOutcome, TransportError>> {
        let script = decode_wire(command);
        Box::pin(async move {
            let stdout = if script.contains("uname=") {
                CAPABILITIES.to_owned()
            } else if script.contains("poll_complete") {
                poll()
            } else if script.contains("meta-batch-v1") {
                metadata_batch(&script)
            } else if script.contains("meta.json") {
                let id = script
                    .split("/jobs/")
                    .nth(1)
                    .and_then(|tail| tail.split('/').next())
                    .unwrap_or(UNKNOWN);
                metadata(if id == GOOD { GOOD } else { UNKNOWN })
            } else {
                // Prune, outcome and other reads are allowed to be empty in
                // this fixture; their answers are independent of liveness.
                String::new()
            };
            Ok(ExecOutcome {
                exit: Some(if script.contains("poll_complete") {
                    75
                } else {
                    0
                }),
                stdout,
                stderr: String::new(),
                truncated: false,
            })
        })
    }
}

struct FixtureRoot(PathBuf);

impl FixtureRoot {
    fn new(label: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let suffix = NEXT.fetch_add(1, Ordering::Relaxed);
        Self(spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-d075-server-{label}-{}-{suffix}",
            process::id()
        )))
    }
}

impl Drop for FixtureRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn deck(name: &str) -> (Spacedeck, FixtureRoot) {
    let (config, inventory) = Inventory::from_toml(
        "[defaults]\njob_retention_days = 0\nmax_concurrent = 2\n\n[hosts.target]\naddr = \"target\"\n",
    )
    .expect("fixture inventory");
    let root = FixtureRoot::new(name);
    let deck = Spacedeck::new_with_transport(
        config,
        inventory,
        Arc::new(MixedTransport),
        PlanStore::at(root.0.join("plans")),
        Some(AuditLog::at(root.0.join("audit.jsonl"))),
        None,
        None,
    );
    (deck, root)
}

async fn rest(router: &Router, path: &str) -> (StatusCode, serde_json::Value) {
    time::timeout(IO_TIMEOUT, async {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri(path)
                    .header("Authorization", format!("Bearer {TOKEN}"))
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("router response");
        let status = response.status();
        let body = serde_json::from_slice(
            &response
                .into_body()
                .collect()
                .await
                .expect("response body")
                .to_bytes(),
        )
        .expect("JSON response");
        (status, body)
    })
    .await
    .expect("HTTP request must complete within five seconds")
}

struct McpFixture {
    client: Option<RunningService<RoleClient, ClientConfig>>,
    server: Option<JoinHandle<()>>,
}

impl McpFixture {
    async fn connect(router: Router, token: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("MCP listener");
        let address = listener.local_addr().expect("MCP address");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

        let mut config =
            StreamableHttpClientTransportConfig::with_uri(format!("http://{address}/mcp"));
        config.auth_header = Some(token.to_owned());
        let transport = StreamableHttpClientTransport::from_config(config);
        let mut info = ClientConfig::new(
            ClientCapabilities::default(),
            Implementation::new("d075-test", "0.0.1"),
        );
        info.protocol_version = ProtocolVersion::V_2026_07_28;
        let client = match time::timeout(
            IO_TIMEOUT,
            info.serve_with_lifecycle(
                transport,
                ClientLifecycleMode::Discover {
                    preferred_versions: vec![ProtocolVersion::V_2026_07_28],
                },
            ),
        )
        .await
        {
            Ok(Ok(client)) => client,
            Ok(Err(error)) => {
                abort_server(server).await;
                panic!("MCP handshake: {error}");
            }
            Err(_) => {
                abort_server(server).await;
                panic!("MCP handshake timed out");
            }
        };
        Self {
            client: Some(client),
            server: Some(server),
        }
    }

    async fn shutdown(mut self) {
        if let Some(client) = self.client.take() {
            let _ = time::timeout(IO_TIMEOUT, client.cancel()).await;
        }
        if let Some(server) = self.server.take() {
            abort_server(server).await;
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

async fn abort_server(mut server: JoinHandle<()>) {
    server.abort();
    let _ = time::timeout(IO_TIMEOUT, &mut server).await;
}

async fn call_tool(
    client: &RunningService<RoleClient, ClientConfig>,
    request: CallToolRequestParams,
    label: &'static str,
) -> CallToolResult {
    time::timeout(IO_TIMEOUT, client.call_tool(request))
        .await
        .unwrap_or_else(|_| panic!("{label} timed out"))
        .unwrap_or_else(|error| panic!("{label}: {error}"))
}

fn rows_by_id(body: &serde_json::Value, key: &str) -> serde_json::Map<String, serde_json::Value> {
    body[key]
        .as_array()
        .expect("row array")
        .iter()
        .map(|row| {
            (
                row["job_id"].as_str().expect("job id").to_owned(),
                row.clone(),
            )
        })
        .collect()
}

fn assert_liveness_rows(value: &serde_json::Value, found: &mut BTreeSet<String>) {
    match value {
        serde_json::Value::Object(object) => {
            if let Some(title) = object.get("title").and_then(serde_json::Value::as_str)
                && matches!(
                    title,
                    "ActiveJobRow" | "JobDetail" | "ManifestJobRow" | "RankRow"
                )
            {
                let properties = object
                    .get("properties")
                    .and_then(serde_json::Value::as_object)
                    .expect("liveness row properties");
                assert!(
                    properties.contains_key("liveness_error"),
                    "{title} schema omitted liveness_error: {object:?}"
                );
                let required = object
                    .get("required")
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(|required| required.iter().any(|field| field == "liveness_error"));
                assert!(
                    !required,
                    "{title} made liveness_error required: {object:?}"
                );
                found.insert(title.to_owned());
            }
            for child in object.values() {
                assert_liveness_rows(child, found);
            }
        }
        serde_json::Value::Array(values) => {
            for child in values {
                assert_liveness_rows(child, found);
            }
        }
        _ => {}
    }
}

#[tokio::test]
async fn http_and_mcp_preserve_mixed_liveness_rows_and_detail_route() {
    let (deck, _root) = deck("parity");
    let router = http::router(deck, TOKEN.to_owned());

    let (status, http_jobs) = rest(&router, "/api/v1/jobs").await;
    assert_eq!(status, StatusCode::OK, "{http_jobs}");
    let http_rows = rows_by_id(&http_jobs, "results");
    assert_eq!(http_rows.len(), 2, "{http_jobs}");
    assert_eq!(http_rows[GOOD]["status"], "running", "{http_jobs}");
    assert!(
        http_rows[GOOD].get("liveness_error").is_none(),
        "{http_jobs}"
    );
    assert_eq!(
        http_rows[UNKNOWN]["liveness_error"], "process_group_liveness_unknown",
        "{http_jobs}"
    );

    let (status, http_detail) = rest(&router, &format!("/api/v1/jobs/{UNKNOWN}")).await;
    assert_eq!(status, StatusCode::OK, "{http_detail}");
    assert_eq!(http_detail["job_id"], UNKNOWN, "{http_detail}");
    assert_eq!(http_detail["status"], "running", "{http_detail}");
    assert_eq!(
        http_detail["liveness_error"], "process_group_liveness_unknown",
        "{http_detail}"
    );

    let fixture = McpFixture::connect(router, TOKEN).await;
    let client = fixture.client.as_ref().expect("MCP client is running");

    let active = call_tool(
        client,
        CallToolRequestParams::new("job_status"),
        "MCP active listing",
    )
    .await;
    let active = serde_json::to_value(active.structured_content).expect("MCP active JSON");
    let mcp_rows = rows_by_id(&active, "active");
    assert_eq!(mcp_rows.len(), 2, "{active}");
    for id in [GOOD, UNKNOWN] {
        assert_eq!(mcp_rows[id]["status"], http_rows[id]["status"], "{active}");
        assert_eq!(
            mcp_rows[id].get("liveness_error"),
            http_rows[id].get("liveness_error"),
            "HTTP/MCP liveness drift for {id}: {http_jobs} / {active}"
        );
    }

    let mut arguments = serde_json::Map::new();
    arguments.insert("job_id".to_owned(), serde_json::json!(UNKNOWN));
    let detail = call_tool(
        client,
        CallToolRequestParams::new("job_status").with_arguments(arguments),
        "MCP detail",
    )
    .await;
    let detail = serde_json::to_value(detail.structured_content).expect("MCP detail JSON");
    assert_eq!(detail["status"], http_detail["status"], "{detail}");
    assert_eq!(
        detail["liveness_error"], http_detail["liveness_error"],
        "HTTP/MCP detail drift: {http_detail} / {detail}"
    );

    let mut arguments = serde_json::Map::new();
    arguments.insert("manifest_id".to_owned(), serde_json::json!("mixed"));
    let manifest = call_tool(
        client,
        CallToolRequestParams::new("job_status").with_arguments(arguments),
        "MCP manifest status",
    )
    .await;
    let manifest = serde_json::to_value(manifest.structured_content).expect("MCP manifest JSON");
    let manifest_rows = rows_by_id(&manifest, "jobs");
    assert_eq!(manifest_rows.len(), 2, "{manifest}");
    assert_eq!(
        manifest_rows[UNKNOWN]["liveness_error"], "process_group_liveness_unknown",
        "{manifest}"
    );

    let mut arguments = serde_json::Map::new();
    arguments.insert("gang_id".to_owned(), serde_json::json!("mixed-gang"));
    let gang = call_tool(
        client,
        CallToolRequestParams::new("job_status").with_arguments(arguments),
        "MCP gang status",
    )
    .await;
    let gang = serde_json::to_value(gang.structured_content).expect("MCP gang JSON");
    let rank_rows = rows_by_id(&gang, "ranks");
    assert_eq!(rank_rows.len(), 2, "{gang}");
    assert_eq!(
        rank_rows[UNKNOWN]["liveness_error"], "process_group_liveness_unknown",
        "{gang}"
    );

    fixture.shutdown().await;
}

#[tokio::test]
async fn job_status_schema_publishes_additive_optional_liveness_error() {
    let (deck, _root) = deck("schema");
    let router = http::router(deck, TOKEN.to_owned());
    let fixture = McpFixture::connect(router, TOKEN).await;
    let client = fixture.client.as_ref().expect("MCP client is running");
    let tools = time::timeout(IO_TIMEOUT, client.list_all_tools())
        .await
        .expect("MCP tools/list must complete within five seconds")
        .expect("tool catalog");
    let tool = tools
        .iter()
        .find(|tool| tool.name == "job_status")
        .expect("job_status tool");
    let schema = serde_json::to_value(tool.output_schema.as_ref().expect("output schema"))
        .expect("output schema JSON");
    let mut rows = BTreeSet::new();
    assert_liveness_rows(&schema, &mut rows);
    assert_eq!(
        rows,
        BTreeSet::from([
            "ActiveJobRow".to_owned(),
            "JobDetail".to_owned(),
            "ManifestJobRow".to_owned(),
            "RankRow".to_owned(),
        ]),
        "job_status schema liveness branches: {schema}"
    );

    fixture.shutdown().await;
}
