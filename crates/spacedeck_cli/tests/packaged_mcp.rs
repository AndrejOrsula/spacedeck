//! Official RMCP client acceptance against the CLI executable.
//!
//! A default run is local-binary calibration. Archive mode requires explicit
//! archive, source and binary SHA-256 values and is the only mode that can
//! produce archive-bound evidence.

#![cfg(all(unix, target_os = "linux"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

#[path = "../../spacedeck_server/tests/support/schema.rs"]
mod schema;

use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rmcp::ClientServiceExt as _;
use rmcp::ServiceExt as _;
use rmcp::model::{
    CallToolRequestParams, ClientCapabilities, ClientConfig, Implementation, ProtocolVersion,
};
use rmcp::service::ClientLifecycleMode;
use rmcp::transport::{StreamableHttpClientTransport, TokioChildProcess};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::process::Command as TokioCommand;

// `bounded_8mib_output` drives output at the 8 MiB bound through the SDK's
// default limits, which accept 16 MiB for one message (stdio line and HTTP
// JSON body): the answer keeps the stream in its structured content and
// carries a notice instead of repeating it as text.
const FULL_STDIO_CASES: [&str; 11] = [
    "negotiation_catalog",
    "observations",
    "successful_run",
    "failed_run",
    "partial_run",
    "plan_confirmation",
    "submit_status_log_offsets_eof",
    "reconnect_resume",
    "cancellation",
    "positive_replay_missing_record_refusal",
    "bounded_8mib_output",
];
const READONLY_HTTP_CASES: [&str; 4] = [
    "negotiation_catalog",
    "observations",
    "job_and_log_reads",
    "mutation_refusal",
];
const FULL_HTTP_CASES: [&str; 11] = FULL_STDIO_CASES;
const TOKEN: &str = "packaged-mcp-full-grant-fixture-token";
const READONLY_TOKEN: &str = "packaged-mcp-readonly-fixture-token";
// An upper bound per SDK call; a submit took over 45 s on a loaded gate host.
const CASE_TIMEOUT: Duration = Duration::from_secs(120);
static FIXTURE_ID: AtomicU64 = AtomicU64::new(0);
static TRANSCRIPT: Mutex<Vec<Value>> = Mutex::new(Vec::new());

struct Fixture {
    root: PathBuf,
    binary: PathBuf,
    home: PathBuf,
    config_home: PathBuf,
    cache_home: PathBuf,
    data_home: PathBuf,
    state_home: PathBuf,
    runtime_dir: PathBuf,
    config_dirs: PathBuf,
    data_dirs: PathBuf,
    tmp_dir: PathBuf,
    target_state: PathBuf,
    config: PathBuf,
    ssh_calls: PathBuf,
    sentinels: spacedeck_test_support::Sentinels,
    stdio_pids: Mutex<Vec<u32>>,
}

impl Fixture {
    #[allow(clippy::too_many_lines)]
    fn new(binary: PathBuf) -> Self {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-packaged-mcp-{}-{stamp:x}-{}",
            std::process::id(),
            FIXTURE_ID.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&root).expect("create fixture root");
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
            .expect("restrict fixture root");

        let home = root.join("home");
        let config_home = root.join("xdg-config");
        let cache_home = root.join("xdg-cache");
        let data_home = root.join("xdg-data");
        let state_home = root.join("xdg-state");
        let runtime_dir = root.join("xdg-runtime");
        let config_dirs = root.join("xdg-config-dirs");
        let data_dirs = root.join("xdg-data-dirs");
        let tmp_dir = root.join("tmp");
        let target_state = root.join("target-state");
        let bin_dir = root.join("shadow-bin");
        for dir in [
            &home,
            &config_home,
            &cache_home,
            &data_home,
            &state_home,
            &runtime_dir,
            &config_dirs,
            &data_dirs,
            &tmp_dir,
            &target_state,
            &bin_dir,
        ] {
            std::fs::create_dir_all(dir).expect("create isolated fixture directory");
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
                .expect("restrict isolated fixture directory");
        }
        let ssh_calls = root.join("ssh.calls");
        write_executable(
            &bin_dir.join("ssh"),
            &format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> {}\nexit 97\n",
                shell_quote(&ssh_calls)
            ),
        );
        for tool in [
            "nvidia-smi",
            "nvidia-smi.exe",
            "rocm-smi",
            "xpu-smi",
            "tmux",
            "zellij",
        ] {
            write_executable(&bin_dir.join(tool), "#!/bin/sh\nexit 127\n");
        }
        let machine_id = std::fs::read_to_string("/etc/machine-id")
            .expect("Linux fixture requires machine identity")
            .trim()
            .to_owned();
        assert!(
            !machine_id.is_empty(),
            "Linux fixture requires machine identity"
        );
        let config = root.join("config.toml");
        // `telemetry_timeout` bounds each host's read in a job lookup; 2 s gave
        // up on `local` at load averages near 100 ("read on local did not
        // finish within its 2000 ms deadline"). 20 s stays inside
        // `CASE_TIMEOUT`, and `offline` fails at once on its address.
        let config_text = format!(
            r#"[defaults]
max_concurrent = 2
connect_timeout = "300ms"
handshake_timeout = "300ms"
command_timeout = "8s"
telemetry_timeout = "20s"
sampler_ttl = "1s"

[limits]
max_hosts_per_op = 4
max_jobs_per_manifest = 8
max_running_per_manifest = 2

[hosts.local]
local = true
slots = 1
path = {path}
state_root = {target_state}

[hosts.offline]
addr = "127.0.0.1:1"
slots = 1
path = "/usr/bin:/bin"
state_root = {offline_state}

[token_authority]
locator = "local"
machine_id = {machine_id}
namespace = "packaged-mcp"
"#,
            path = toml_string(&format!("{}:/usr/bin:/bin", bin_dir.display())),
            target_state = toml_string(&target_state.display().to_string()),
            offline_state = toml_string(&root.join("offline-state").display().to_string()),
            machine_id = toml_string(&machine_id),
        );
        std::fs::write(&config, config_text).expect("write fixture config");
        // Every child runs with XDG_STATE_HOME set, so spacedeck's state must
        // land there and never in HOME's default location. Watching that
        // default proves the redirection without reading the account's real
        // state, which other spacedeck users change; the opt-in test
        // below checks the real state as well.
        let sentinels = spacedeck_test_support::Sentinels::capture(&home.join(".local/state"));
        Self {
            root,
            binary,
            home,
            config_home,
            cache_home,
            data_home,
            state_home,
            runtime_dir,
            config_dirs,
            data_dirs,
            tmp_dir,
            target_state,
            config,
            ssh_calls,
            sentinels,
            stdio_pids: Mutex::new(Vec::new()),
        }
    }

    fn env(&self, command: &mut Command) {
        command
            .env_clear()
            .envs(spacedeck_test_support::coverage_profile())
            .env("HOME", &self.home)
            .env("XDG_CONFIG_HOME", &self.config_home)
            .env("XDG_CACHE_HOME", &self.cache_home)
            .env("XDG_DATA_HOME", &self.data_home)
            .env("XDG_STATE_HOME", &self.state_home)
            .env("XDG_RUNTIME_DIR", &self.runtime_dir)
            .env("XDG_CONFIG_DIRS", &self.config_dirs)
            .env("XDG_DATA_DIRS", &self.data_dirs)
            .env("TMPDIR", &self.tmp_dir)
            .env(
                "PATH",
                format!("{}:/usr/bin:/bin", self.root.join("shadow-bin").display()),
            )
            .env("SPACEDECK_CONFIG", &self.config)
            .env("SPACEDECK_SERVE_TOKEN", TOKEN)
            .env("SPACEDECK_SERVE_READONLY_TOKEN", READONLY_TOKEN);
    }

    fn tokio_command(&self, args: &[&str]) -> TokioCommand {
        self.tokio_command_for(&self.binary, args)
    }

    fn tokio_command_for(&self, binary: &Path, args: &[&str]) -> TokioCommand {
        let mut command = TokioCommand::new(binary);
        command.args(args);
        command.env_clear();
        command
            .envs(spacedeck_test_support::coverage_profile())
            .env("HOME", &self.home)
            .env("XDG_CONFIG_HOME", &self.config_home)
            .env("XDG_CACHE_HOME", &self.cache_home)
            .env("XDG_DATA_HOME", &self.data_home)
            .env("XDG_STATE_HOME", &self.state_home)
            .env("XDG_RUNTIME_DIR", &self.runtime_dir)
            .env("XDG_CONFIG_DIRS", &self.config_dirs)
            .env("XDG_DATA_DIRS", &self.data_dirs)
            .env("TMPDIR", &self.tmp_dir)
            .env(
                "PATH",
                format!("{}:/usr/bin:/bin", self.root.join("shadow-bin").display()),
            )
            .env("SPACEDECK_CONFIG", &self.config)
            .env("SPACEDECK_SERVE_TOKEN", TOKEN)
            .env("SPACEDECK_SERVE_READONLY_TOKEN", READONLY_TOKEN);
        command
    }

    fn assert_preserved(&self) {
        self.sentinels.assert_unchanged();
        assert!(
            std::fs::read_to_string(&self.ssh_calls)
                .unwrap_or_default()
                .is_empty(),
            "shadow ssh was invoked; outbound SSH rejected"
        );
        assert!(
            !active_job_markers(&self.target_state),
            "target jobs remain active"
        );
    }

    fn assert_stdio_children_stopped(&self) {
        let pids = self.stdio_pids.lock().expect("stdio pid lock").clone();
        let deadline = Instant::now() + Duration::from_secs(4);
        while Instant::now() < deadline {
            if pids
                .iter()
                .all(|pid| !Path::new(&format!("/proc/{pid}")).exists())
            {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let alive = pids
            .into_iter()
            .filter(|pid| Path::new(&format!("/proc/{pid}")).exists())
            .collect::<Vec<_>>();
        assert!(alive.is_empty(), "stdio MCP children remain: {alive:?}");
    }

    fn cleanup_active_jobs(&self) -> bool {
        let deadline = Instant::now() + Duration::from_secs(8);
        while Instant::now() < deadline {
            let jobs = active_job_ids(&self.target_state);
            if jobs.is_empty() {
                return true;
            }
            for job in jobs {
                let mut command = Command::new(&self.binary);
                self.env(&mut command);
                let Ok(mut child) = command
                    .args(["--json", "cancel", &job, "--on", "local", "--grace", "1s"])
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
                else {
                    return false;
                };
                let child_deadline = (Instant::now() + Duration::from_secs(3)).min(deadline);
                loop {
                    match child.try_wait() {
                        Ok(Some(_)) => break,
                        Ok(None) if Instant::now() < child_deadline => {
                            std::thread::sleep(Duration::from_millis(20));
                        }
                        _ => {
                            let _ = child.kill();
                            let _ = child.wait();
                            return false;
                        }
                    }
                }
            }
        }
        active_job_ids(&self.target_state).is_empty()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if self.cleanup_active_jobs() {
            let _ = std::fs::remove_dir_all(&self.root);
        } else {
            eprintln!(
                "retained packaged MCP fixture with unresolved target jobs: {}",
                self.root.display()
            );
        }
    }
}

struct HttpServer {
    child: Child,
    address: SocketAddr,
}

#[derive(Clone, Copy)]
enum Endpoint<'a> {
    Stdio(&'a Fixture),
    Http(&'a HttpServer),
}

async fn reconnect(
    endpoint: Endpoint<'_>,
) -> rmcp::service::RunningService<rmcp::RoleClient, ClientConfig> {
    match endpoint {
        Endpoint::Stdio(fixture) => connect_stdio(fixture).await,
        Endpoint::Http(server) => connect_http(server, TOKEN).await,
    }
}

impl Drop for HttpServer {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

impl HttpServer {
    fn shutdown(&mut self) -> std::io::Result<()> {
        if self.child.try_wait()?.is_none() {
            self.child.kill()?;
        }
        self.child.wait()?;
        if self.child.try_wait()?.is_none() {
            return Err(std::io::Error::other("HTTP server child not reaped"));
        }
        Ok(())
    }
}

async fn connect_stdio(
    fixture: &Fixture,
) -> rmcp::service::RunningService<rmcp::RoleClient, ClientConfig> {
    let command = fixture.tokio_command(&["mcp", "--stdio"]);
    let transport = TokioChildProcess::new(command).expect("spawn CLI stdio server");
    fixture
        .stdio_pids
        .lock()
        .expect("stdio pid lock")
        .push(transport.id().expect("stdio server process id"));
    let info = client_info();
    tokio::time::timeout(CASE_TIMEOUT, info.serve(transport))
        .await
        .expect("stdio negotiation timeout")
        .expect("stdio negotiation")
}

fn client_info() -> ClientConfig {
    let mut info = ClientConfig::new(
        ClientCapabilities::default(),
        Implementation::new("spacedeck-packaged-acceptance", env!("CARGO_PKG_VERSION")),
    );
    info.protocol_version = ProtocolVersion::LATEST;
    info
}

fn start_http(fixture: &Fixture) -> HttpServer {
    let socket = TcpListener::bind("127.0.0.1:0").expect("reserve loopback port");
    let address = socket.local_addr().expect("reserved address");
    drop(socket);
    let mut command = Command::new(&fixture.binary);
    fixture.env(&mut command);
    command
        .args(["serve", "--addr", &address.to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut server = HttpServer {
        child: command.spawn().expect("spawn CLI HTTP server"),
        address,
    };
    let deadline = Instant::now() + CASE_TIMEOUT;
    while Instant::now() < deadline {
        if TcpListener::bind(address).is_err() {
            return server;
        }
        if let Ok(Some(status)) = server.child.try_wait() {
            panic!("CLI HTTP server exited before bind: {status}");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("CLI HTTP server did not bind loopback address {address}");
}

async fn connect_http(
    server: &HttpServer,
    token: &str,
) -> rmcp::service::RunningService<rmcp::RoleClient, ClientConfig> {
    let mut config =
        rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig::with_uri(
            format!("http://{}/mcp", server.address),
        );
    config.auth_header = Some(token.to_owned());
    let transport = StreamableHttpClientTransport::from_config(config);
    let info = client_info();
    tokio::time::timeout(
        CASE_TIMEOUT,
        info.serve_with_lifecycle(
            transport,
            ClientLifecycleMode::Discover {
                preferred_versions: vec![ProtocolVersion::V_2026_07_28],
            },
        ),
    )
    .await
    .expect("HTTP negotiation timeout")
    .expect("HTTP negotiation")
}

async fn catalog(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>,
) -> BTreeMap<String, Value> {
    let listing = tokio::time::timeout(CASE_TIMEOUT, client.list_all_tools())
        .await
        .expect("tools/list timeout")
        .expect("tools/list");
    let peer = client.peer_info().expect("negotiated server information");
    TRANSCRIPT.lock().expect("transcript lock").push(json!({
        "request":{"method":"initialize and tools/list"},
        "answer":{
            "protocol":peer.protocol_version.to_string(),
            "server":peer.server_info,
            "tools":listing
        }
    }));
    let mut schemas = BTreeMap::new();
    for tool in listing {
        assert!(
            tool.input_schema.contains_key("type"),
            "{} input schema",
            tool.name
        );
        assert!(
            tool.output_schema.is_some(),
            "{} outputSchema missing",
            tool.name
        );
        let output_schema = serde_json::to_value(tool.output_schema.expect("output schema"))
            .expect("serialize output schema");
        schemas.insert(tool.name.to_string(), output_schema);
    }
    assert!(schemas.contains_key("fleet_status"));
    schemas
}

async fn call(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>,
    schemas: &BTreeMap<String, Value>,
    name: &str,
    arguments: Value,
) -> Value {
    let (structured, text_json) = call_parts(client, schemas, name, arguments).await;
    assert_eq!(
        text_json, structured,
        "{name}: text and structured answers differ"
    );
    structured
}

/// A successful tool call: its schema-checked structured content, and its
/// text block parsed as JSON.
async fn call_parts(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>,
    schemas: &BTreeMap<String, Value>,
    name: &str,
    arguments: Value,
) -> (Value, Value) {
    let schema_document = schemas
        .get(name)
        .unwrap_or_else(|| panic!("missing schema {name}"));
    let answer = invoke(client, name, arguments)
        .await
        .unwrap_or_else(|error| panic!("tool {name} returned JSON-RPC error: {error}"));
    assert_eq!(answer.is_error, Some(false), "{name}: {answer:?}");
    let structured =
        serde_json::to_value(&answer.structured_content).expect("serialize structured content");
    assert!(
        structured.is_object(),
        "{name} omitted structured content: {answer:?}"
    );
    if let Some(reason) = schema::mismatch(schema_document, schema_document, &structured, "$output")
    {
        panic!("{name} outputSchema mismatch: {reason}; answer={structured}");
    }
    let text = answer
        .content
        .iter()
        .find_map(|content| content.as_text().map(|content| content.text.as_str()))
        .unwrap_or_else(|| panic!("{name} omitted text answer: {answer:?}"));
    let text_json: Value = serde_json::from_str(text)
        .unwrap_or_else(|error| panic!("{name} text answer is not JSON: {error}"));
    (structured, text_json)
}

#[allow(clippy::needless_pass_by_value)]
fn run_args(hosts: Value, command: &[&str]) -> Value {
    serde_json::json!({"hosts": hosts, "command": command})
}

#[allow(clippy::too_many_lines)]
async fn exercise_full_grant(
    mut client: rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>,
    fixture: &Fixture,
    transport: &str,
    endpoint: Endpoint<'_>,
) -> (
    Vec<Value>,
    rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>,
) {
    let schemas = catalog(&client).await;
    assert!(schemas.contains_key("run"), "full grant exposes run tool");
    let mut outcomes = Vec::new();

    // negotiation/catalog
    let negotiated_version = client.peer_info().unwrap().protocol_version.clone();
    assert!(
        [
            ProtocolVersion::LATEST_WITH_INITIALIZE,
            ProtocolVersion::V_2026_07_28
        ]
        .contains(&negotiated_version),
        "unexpected negotiated MCP protocol version: {negotiated_version}"
    );
    outcomes.push(case_record(
        transport,
        "negotiation_catalog",
        json!({"tools": schemas.len(), "protocol_version": negotiated_version}),
    ));

    // observations
    let fleet = call(
        &client,
        &schemas,
        "fleet_status",
        serde_json::json!({"hosts":"local"}),
    )
    .await;
    assert_eq!(fleet["schema"], "spacedeck/v1");
    let free = call(
        &client,
        &schemas,
        "free_slots",
        serde_json::json!({"hosts":"local"}),
    )
    .await;
    assert!(free["candidates"].is_array());
    outcomes.push(case_record(
        transport,
        "observations",
        json!({"fleet":true,"slots":true}),
    ));

    // successful run
    let success = call(
        &client,
        &schemas,
        "run",
        run_args(json!("local"), &["true"]),
    )
    .await;
    assert_eq!(success["ok"], true);
    outcomes.push(case_record(
        transport,
        "successful_run",
        success["summary"].clone(),
    ));

    // failed run
    let failed = call(
        &client,
        &schemas,
        "run",
        run_args(json!("local"), &["false"]),
    )
    .await;
    assert_eq!(failed["ok"], false);
    assert!(failed["summary"]["failed"].as_u64().unwrap_or_default() > 0);
    outcomes.push(case_record(
        transport,
        "failed_run",
        failed["summary"].clone(),
    ));

    // partial run: one local success and one loopback-only unavailable host.
    let partial = call(
        &client,
        &schemas,
        "run",
        run_args(json!("local,offline"), &["true"]),
    )
    .await;
    assert_eq!(partial["ok"], false);
    assert!(partial["summary"]["ok"].as_u64().unwrap_or_default() > 0);
    assert!(
        partial["summary"]["unreachable"]
            .as_u64()
            .unwrap_or_default()
            > 0
    );
    outcomes.push(case_record(
        transport,
        "partial_run",
        partial["summary"].clone(),
    ));

    // plan confirmation
    let preview = call(
        &client,
        &schemas,
        "run",
        serde_json::json!({"hosts":"local","command":["true"],"plan":true}),
    )
    .await;
    assert_eq!(preview["confirmation_required"], true);
    let token = preview["plan_token"].as_str().expect("plan token");
    let confirmed = call(
        &client,
        &schemas,
        "run",
        serde_json::json!({"hosts":"local","command":["true"],"plan_token":token}),
    )
    .await;
    assert_eq!(confirmed["ok"], true);
    outcomes.push(case_record(
        transport,
        "plan_confirmation",
        json!({"confirmed":true}),
    ));

    // submit, status, bounded offset reads, and finite EOF.
    let submit = submit_job(
        &client,
        &schemas,
        "printf packaged-log; sleep 1",
        "read-log",
    )
    .await;
    let job_id = first_job_id(&submit).to_owned();
    let status = call(
        &client,
        &schemas,
        "job_status",
        serde_json::json!({"job_id":job_id}),
    )
    .await;
    wait_job_terminal(&client, &schemas, &job_id).await;
    let logs0 = call(
        &client,
        &schemas,
        "job_logs",
        serde_json::json!({"job_id":job_id,"offset":0,"max_bytes":64}),
    )
    .await;
    let next = logs0["next_offset"].as_u64().unwrap_or_default();
    let logs_eof = call(
        &client,
        &schemas,
        "job_logs",
        serde_json::json!({"job_id":job_id,"offset":next,"max_bytes":64}),
    )
    .await;
    assert_eq!(logs_eof["next_offset"], logs_eof["size"]);
    assert_eq!(logs_eof["text"], "");
    assert!(status.get("status").is_some() || status["jobs"].is_array());
    outcomes.push(case_record(
        transport,
        "submit_status_log_offsets_eof",
        json!({"job_id":job_id,"eof":true}),
    ));

    // One slot holds the first point and leaves the second queued. A fresh SDK
    // session observes the first completion, confirms resume, and places the
    // retained point from target state.
    let manifest_id = "reconnect-queue";
    let queue_manifest = format!(
        "[manifest]\nname = \"{manifest_id}\"\non = \"local\"\n\n[matrix]\npoint = [\"one\", \"two\"]\n\n[job]\ncommand = [\"/bin/sh\", \"-c\", {:?}]\n",
        "printf resumed; sleep 1"
    );
    let queue_preview = call(
        &client,
        &schemas,
        "submit",
        json!({"hosts":"local","manifest":queue_manifest,"idempotency_token":"reconnect-token","drain":false,"plan":true}),
    )
    .await;
    let queue_run_id = queue_preview["run_id"].as_str().expect("planned run id");
    let queued = call(
        &client,
        &schemas,
        "submit",
        json!({"hosts":"local","manifest":queue_manifest,"idempotency_token":"reconnect-token","drain":false,"run_id":queue_run_id,"plan_token":queue_preview["plan_token"]}),
    )
    .await;
    assert_eq!(queued["total"], 2, "{queued}");
    assert_eq!(
        queued["running"].as_array().map(Vec::len),
        Some(1),
        "{queued}"
    );
    let first_queue_id = queued["running"][0]["job_id"]
        .as_str()
        .expect("first queued job id")
        .to_owned();
    client
        .cancel()
        .await
        .expect("close SDK session before reconnect");
    let stdio_child_reaped = matches!(endpoint, Endpoint::Stdio(_));
    if stdio_child_reaped {
        fixture.assert_stdio_children_stopped();
    }
    client = reconnect(endpoint).await;
    let resumed_schemas = catalog(&client).await;
    wait_job_terminal(&client, &resumed_schemas, &first_queue_id).await;
    let resume_preview = call(
        &client,
        &resumed_schemas,
        "resume",
        json!({"manifest_id":manifest_id,"hosts":"local","plan":true}),
    )
    .await;
    assert_eq!(resume_preview["confirmation_required"], true);
    let resume_run_id = resume_preview["run_id"].as_str().expect("planned run id");
    let resumed = call(
        &client,
        &resumed_schemas,
        "resume",
        json!({"manifest_id":manifest_id,"hosts":"local","run_id":resume_run_id,"plan_token":resume_preview["plan_token"]}),
    )
    .await;
    assert_eq!(resumed["manifest_id"], manifest_id);
    assert_eq!(resumed["already_placed"], 1, "{resumed}");
    assert_eq!(
        resumed["running"].as_array().map(Vec::len),
        Some(1),
        "{resumed}"
    );
    let second_queue_id = resumed["running"][0]["job_id"]
        .as_str()
        .expect("resumed job id")
        .to_owned();
    assert_ne!(first_queue_id, second_queue_id);
    wait_job_terminal(&client, &resumed_schemas, &second_queue_id).await;
    outcomes.push(case_record(
        transport,
        "reconnect_resume",
        json!({
            "first_job":first_queue_id,
            "resumed_job":second_queue_id,
            "manifest_id":manifest_id,
            "original_session_closed":true,
            "stdio_child_reaped":stdio_child_reaped.then_some(true),
            "http_listener_reused":matches!(endpoint, Endpoint::Http(_)),
            "fresh_session_catalogued":!resumed_schemas.is_empty(),
            "retained_job_resumed":true
        }),
    ));
    client.cancel().await.expect("close resumed SDK session");
    client = reconnect(endpoint).await;
    let schemas = catalog(&client).await;

    // cancellation
    let cancellable = submit_job(&client, &schemas, "sleep 20", "cancel-job").await;
    let cancel_id = first_job_id(&cancellable);
    let cancelled = call(
        &client,
        &schemas,
        "job_cancel",
        serde_json::json!({"job_id":cancel_id,"grace_secs":1}),
    )
    .await;
    assert_eq!(cancelled["ok"], true);
    outcomes.push(case_record(
        transport,
        "cancellation",
        json!({"job_id":cancel_id,"ok":true}),
    ));

    // Positive replay uses the audit record emitted by success; a fabricated
    // missing record must be refused with no structured success answer.
    let history = call(&client, &schemas, "history", json!({"limit":20})).await;
    let record_id = history["records"]
        .as_array()
        .and_then(|rows| rows.iter().find(|row| row["action"] == "run"))
        .and_then(|row| row["id"].as_str())
        .expect("run audit record");
    let replay_preview = call(
        &client,
        &schemas,
        "replay",
        json!({"record_id":record_id,"plan":true}),
    )
    .await;
    assert_eq!(replay_preview["confirmation_required"], true);
    let replay = call(
        &client,
        &schemas,
        "replay",
        json!({"record_id":record_id,"plan_token":replay_preview["plan_token"]}),
    )
    .await;
    assert_eq!(replay["replay_of"], record_id);
    assert_eq!(replay["ok"], true);
    let missing = invoke(
        &client,
        "replay",
        json!({"record_id":"missing-packaged-record"}),
    )
    .await;
    assert!(missing.is_err(), "missing replay reference must be refused");
    outcomes.push(case_record(
        transport,
        "positive_replay_missing_record_refusal",
        json!({"replayed":true,"missing_refused":true}),
    ));

    // Last, so the replay above repeats a small run rather than this one:
    // output at the production 8 MiB boundary; command uses the isolated
    // system Python and no network or external host. The stream arrives whole
    // in the structured content; the text block names it instead of repeating
    // it, which is what lets the answer through the SDK's default limits.
    let (overflow, notice) = call_parts(
        &client,
        &schemas,
        "run",
        run_args(
            json!("local"),
            &["/usr/bin/python3", "-c", "print('X' * 8388609, end='')"],
        ),
    )
    .await;
    let row = overflow["folded"]
        .as_array()
        .and_then(|rows| rows.first())
        .expect("folded run result");
    assert_eq!(row["stdout"].as_str().unwrap().len(), 8 * 1024 * 1024);
    assert!(
        row["stderr"]
            .as_str()
            .unwrap_or_default()
            .contains("output passed 8388608 bytes"),
        "expected visible output-bound notice; stdout bytes={}, stderr={:?}",
        row["stdout"].as_str().map_or(0, str::len),
        row["stderr"].as_str().unwrap_or_default()
    );
    assert_eq!(notice["notice"], "text_omitted", "{notice}");
    assert_eq!(notice["read"], "structuredContent", "{notice}");
    outcomes.push(case_record(
        transport,
        "bounded_8mib_output",
        json!({"stdout_bytes":8*1024*1024,"schema_valid":true,"text":"notice"}),
    ));

    fixture.assert_preserved();
    (outcomes, client)
}

async fn submit_job(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>,
    schemas: &BTreeMap<String, Value>,
    command: &str,
    token: &str,
) -> Value {
    let manifest = format!(
        "[manifest]\nname = \"{token}\"\non = \"local\"\n\n[job]\ncommand = [\"/bin/sh\", \"-c\", {command:?}]\n"
    );
    let arguments = json!({
        "hosts":"local",
        "manifest":manifest,
        "idempotency_token":token,
        "plan":true
    });
    let preview = call(client, schemas, "submit", arguments).await;
    if preview["confirmation_required"] == true {
        let run_id = preview["run_id"].as_str().expect("planned run id");
        call(
            client,
            schemas,
            "submit",
            json!({
                "hosts":"local",
                "manifest":manifest,
                "idempotency_token":token,
                "run_id":run_id,
                "plan_token":preview["plan_token"]
            }),
        )
        .await
    } else {
        preview
    }
}

async fn wait_job_terminal(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>,
    schemas: &BTreeMap<String, Value>,
    job_id: &str,
) {
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let status = call(client, schemas, "job_status", json!({"job_id":job_id})).await;
        let state = status["status"]
            .as_str()
            .unwrap_or_default()
            .to_ascii_lowercase();
        if !matches!(
            state.as_str(),
            "queued" | "launching" | "running" | "killing"
        ) {
            return;
        }
        assert!(Instant::now() < deadline, "job {job_id} did not terminate");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn first_job_id(submit: &Value) -> &str {
    submit["jobs"]
        .as_array()
        .and_then(|rows| rows.first())
        .and_then(|row| row["job_id"].as_str())
        .or_else(|| {
            submit["running"]
                .as_array()
                .and_then(|rows| rows.first())
                .and_then(|row| row["job_id"].as_str())
        })
        .or_else(|| {
            submit["finished"]
                .as_array()
                .and_then(|rows| rows.first())
                .and_then(|row| row["job_id"].as_str())
        })
        .unwrap_or_else(|| panic!("submitted job id missing from answer: {submit}"))
}

async fn invoke(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>,
    name: &str,
    arguments: Value,
) -> Result<rmcp::model::CallToolResult, String> {
    let request = json!({"tool":name,"arguments":arguments});
    let mut params = CallToolRequestParams::new(name.to_owned());
    if let Value::Object(map) = arguments {
        params = params.with_arguments(map);
    }
    match tokio::time::timeout(CASE_TIMEOUT, client.call_tool(params)).await {
        Err(_) => {
            TRANSCRIPT
                .lock()
                .expect("transcript lock")
                .push(json!({"request":request,"error":"timeout"}));
            Err("timeout".to_owned())
        }
        Ok(Err(error)) => {
            let error = error.to_string();
            TRANSCRIPT
                .lock()
                .expect("transcript lock")
                .push(json!({"request":request,"error":error}));
            Err(error)
        }
        Ok(Ok(answer)) => {
            let transcript_answer = json!({
                "is_error":answer.is_error,
                "structured":answer.structured_content,
                "content":answer.content.iter().filter_map(|content| content.as_text().map(|text| text.text.clone())).collect::<Vec<_>>(),
            });
            TRANSCRIPT
                .lock()
                .expect("transcript lock")
                .push(json!({"request":request,"answer":transcript_answer}));
            Ok(answer)
        }
    }
}

async fn exercise_readonly(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ClientConfig>,
    transport: &str,
    job_id: &str,
) -> Vec<Value> {
    let schemas = catalog(client).await;
    let mut outcomes = vec![case_record(
        transport,
        "negotiation_catalog",
        json!({"tools":schemas.len()}),
    )];
    let fleet = call(client, &schemas, "fleet_status", json!({"hosts":"local"})).await;
    assert_eq!(fleet["schema"], "spacedeck/v1");
    outcomes.push(case_record(transport, "observations", json!({"read":true})));
    call(client, &schemas, "job_status", json!({"job_id":job_id})).await;
    let logs = call(
        client,
        &schemas,
        "job_logs",
        json!({"job_id":job_id,"offset":0,"max_bytes":64}),
    )
    .await;
    assert_eq!(logs["job_id"], job_id);
    let refusal = invoke(client, "run", run_args(json!("local"), &["true"])).await;
    assert!(refusal.is_err(), "read-only grant must reject mutation");
    outcomes.push(case_record(
        transport,
        "job_and_log_reads",
        json!({"reads":true}),
    ));
    outcomes.push(case_record(
        transport,
        "mutation_refusal",
        json!({"run_refused":true}),
    ));
    outcomes
}

#[allow(clippy::needless_pass_by_value)]
fn case_record(transport: &str, id: &str, assertions: Value) -> Value {
    json!({"id":format!("{transport}/{id}"),"passed":true,"assertions":assertions})
}

fn hash_file(path: &Path) -> String {
    let bytes =
        std::fs::read(path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    hex_digest(Sha256::digest(bytes).as_slice())
}

fn hex_digest(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut digest = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        digest.push(char::from(HEX[usize::from(byte >> 4)]));
        digest.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    digest
}

fn selected_binary() -> PathBuf {
    std::env::var_os("SPACEDECK_PACKAGED_MCP_BINARY").map_or_else(
        || PathBuf::from(env!("CARGO_BIN_EXE_spacedeck")),
        PathBuf::from,
    )
}

fn validate_binary(binary: &Path) -> String {
    let metadata = std::fs::metadata(binary).unwrap_or_else(|error| {
        panic!("inspect selected CLI binary {}: {error}", binary.display())
    });
    assert!(
        metadata.permissions().mode() & 0o111 != 0,
        "selected CLI binary is not executable: {}",
        binary.display()
    );
    let output = Command::new(binary)
        .arg("--version")
        .env_clear()
        .envs(spacedeck_test_support::coverage_profile())
        .output()
        .unwrap_or_else(|error| panic!("execute selected CLI version check: {error}"));
    assert!(
        output.status.success(),
        "selected CLI --version failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.stderr.is_empty(),
        "selected CLI --version wrote unexpected stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let version = String::from_utf8(output.stdout)
        .expect("selected CLI version output is UTF-8")
        .trim()
        .to_owned();
    let expected = format!("spacedeck {}", env!("CARGO_PKG_VERSION"));
    assert_eq!(version, expected, "selected CLI version mismatch");
    version
}

fn provenance(binary: &Path, binary_version: &str) -> Value {
    let binary_hash = hash_file(binary);
    match std::env::var("SPACEDECK_PACKAGED_MCP_MODE").as_deref() {
        Ok("archive") => {
            let archive = required_path(
                "SPACEDECK_PACKAGED_MCP_ARCHIVE",
                std::env::var_os("SPACEDECK_PACKAGED_MCP_ARCHIVE"),
            );
            let verification_path = required_path(
                "SPACEDECK_PACKAGED_MCP_VERIFICATION_RECORD",
                std::env::var_os("SPACEDECK_PACKAGED_MCP_VERIFICATION_RECORD"),
            );
            let source_archive = required_path(
                "SPACEDECK_PACKAGED_MCP_SOURCE_ARCHIVE",
                std::env::var_os("SPACEDECK_PACKAGED_MCP_SOURCE_ARCHIVE"),
            );
            let expected_archive = required_hash(
                "SPACEDECK_PACKAGED_MCP_EXPECTED_ARCHIVE_SHA256",
                std::env::var("SPACEDECK_PACKAGED_MCP_EXPECTED_ARCHIVE_SHA256"),
            );
            let expected_source = required_hash(
                "SPACEDECK_PACKAGED_MCP_EXPECTED_SOURCE_SHA256",
                std::env::var("SPACEDECK_PACKAGED_MCP_EXPECTED_SOURCE_SHA256"),
            );
            let expected_binary = required_hash(
                "SPACEDECK_PACKAGED_MCP_EXPECTED_BINARY_SHA256",
                std::env::var("SPACEDECK_PACKAGED_MCP_EXPECTED_BINARY_SHA256"),
            );
            let archive_hash = hash_file(&archive);
            assert!(
                verify_binding(&archive_hash, Some(&expected_archive)).is_ok(),
                "archive SHA-256 mismatch"
            );
            let source_archive_hash = hash_file(&source_archive);
            assert!(
                verify_binding(&source_archive_hash, Some(&expected_source)).is_ok(),
                "source archive SHA-256 mismatch"
            );
            assert!(
                verify_binding(&binary_hash, Some(&expected_binary)).is_ok(),
                "selected binary SHA-256 mismatch"
            );
            let verification: Value = serde_json::from_slice(
                &std::fs::read(&verification_path).unwrap_or_else(|error| {
                    panic!(
                        "read release verification record {}: {error}",
                        verification_path.display()
                    )
                }),
            )
            .unwrap_or_else(|error| panic!("invalid release verification JSON: {error}"));
            let verifier_path = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../.github/scripts/verify-release.py");
            let package_docs_path = verifier_path.with_file_name("package-docs.py");
            let target = expected_release_target();
            validate_release_record(
                &verification,
                &archive,
                &archive_hash,
                &binary_hash,
                binary_version,
                target,
                &hash_file(&verifier_path),
                &hash_file(&package_docs_path),
            )
            .unwrap_or_else(|reason| panic!("release verification record rejected: {reason}"));
            json!({
                "mode":"archive",
                "archive":archive,
                "archive_sha256":archive_hash,
                "source_archive":source_archive,
                "source_archive_sha256":source_archive_hash,
                "expected_source_archive_sha256":expected_source,
                "source_archive_binding":"independent source archive hash; source-to-revision binding remains external",
                "binary":binary,
                "binary_sha256":binary_hash,
                "binary_version":binary_version,
                "release_verification_record":verification_path,
                "release_verification_record_sha256":hash_file(&verification_path),
                "release_verification":verification,
                "source_binary_binding":"verifier record binds these archive and binary hashes to a repository/revision identity label; CI source-to-binary provenance remains external"
            })
        }
        Ok("local-calibration") | Err(std::env::VarError::NotPresent) => json!({
            "mode":"local-calibration",
            "archive_evidence":false,
            "source_sha256":std::env::var("SPACEDECK_PACKAGED_MCP_EXPECTED_SOURCE_SHA256").ok(),
            "binary":binary,
            "binary_sha256":binary_hash,
            "binary_version":binary_version
        }),
        Ok(other) => panic!("unsupported SPACEDECK_PACKAGED_MCP_MODE={other:?}"),
        Err(error) => panic!("invalid acceptance mode: {error}"),
    }
}

fn required_path(name: &str, value: Option<std::ffi::OsString>) -> PathBuf {
    let path = value.map_or_else(|| panic!("archive mode requires {name}"), PathBuf::from);
    assert!(path.is_file(), "{name} is not a file: {}", path.display());
    path
}

fn required_hash(name: &str, value: Result<String, std::env::VarError>) -> String {
    let value = value.unwrap_or_else(|_| panic!("archive mode requires {name}"));
    validate_expected_hash(&value)
        .unwrap_or_else(|| panic!("{name} must be a 64-character SHA-256 hex string"))
}

fn expected_release_target() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "x86_64-unknown-linux-musl",
        "aarch64" => "aarch64-unknown-linux-musl",
        arch => panic!("archive MCP acceptance does not support target architecture {arch}"),
    }
}

#[allow(clippy::too_many_arguments)]
fn validate_release_record(
    record: &Value,
    archive: &Path,
    archive_hash: &str,
    binary_hash: &str,
    binary_version: &str,
    target: &str,
    verifier_hash: &str,
    package_docs_hash: &str,
) -> Result<(), String> {
    let field = |pointer: &str| {
        record
            .pointer(pointer)
            .and_then(Value::as_str)
            .ok_or_else(|| format!("missing string field {pointer}"))
    };
    if field("/schema")? != "spacedeck.release-archive-verification.v1" {
        return Err("unexpected release verification schema".to_owned());
    }
    let version = binary_version
        .strip_prefix("spacedeck ")
        .ok_or_else(|| "selected binary version has wrong prefix".to_owned())?;
    if field("/version")? != version {
        return Err("release verification version does not match selected binary".to_owned());
    }
    if field("/target")? != target {
        return Err("release verification target does not match this host".to_owned());
    }
    let repository = field("/repository")?;
    let revision = field("/revision")?;
    if !repository.starts_with("https://github.com/")
        || repository["https://github.com/".len()..].split('/').count() != 2
        || revision.len() != 40
        || !revision.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err("release verification source identity is malformed".to_owned());
    }
    let source_identity = format!("{repository}\n{}", revision.to_ascii_lowercase());
    if field("/source_identity_label_sha256")?
        != hex_digest(Sha256::digest(source_identity.as_bytes()).as_slice())
    {
        return Err("release verification source identity label hash mismatch".to_owned());
    }
    if field("/source_binding")? != "external workflow invocation; identity label only" {
        return Err("release verification source binding label is unexpected".to_owned());
    }
    let archive_name = archive
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .ok_or_else(|| "archive filename is not UTF-8".to_owned())?;
    let expected_archive_name = format!("spacedeck-{version}-{target}.tar.gz");
    if archive_name != expected_archive_name || field("/archive/name")? != archive_name {
        return Err("release verification archive name does not match input archive".to_owned());
    }
    if field("/archive/sha256")? != archive_hash {
        return Err("release verification archive hash does not match input archive".to_owned());
    }
    if field("/binary/path")? != format!("spacedeck-{version}-{target}/spacedeck") {
        return Err("release verification binary path does not match archive layout".to_owned());
    }
    if field("/binary/sha256")? != binary_hash {
        return Err("release verification binary hash does not match selected binary".to_owned());
    }
    if field("/harness_sha256")? != verifier_hash
        || field("/package_docs_helper_sha256")? != package_docs_hash
    {
        return Err("release verification was produced by different verifier sources".to_owned());
    }
    Ok(())
}

fn validate_expected_hash(value: &str) -> Option<String> {
    (value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then(|| value.to_ascii_lowercase())
}

fn verify_binding(actual: &str, expected: Option<&str>) -> Result<(), String> {
    let expected = expected.ok_or_else(|| "expected SHA-256 is required".to_owned())?;
    let normalized = validate_expected_hash(expected)
        .ok_or_else(|| "expected SHA-256 must contain 64 hexadecimal characters".to_owned())?;
    if actual.eq_ignore_ascii_case(&normalized) {
        Ok(())
    } else {
        Err("SHA-256 does not match".to_owned())
    }
}

/// Installed by a child process so this process never holds a writable
/// descriptor on the executable: another thread's `fork` could inherit it,
/// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
/// the real tool instead.
fn write_executable(path: &Path, contents: &str) {
    let mut staging = path.as_os_str().to_owned();
    staging.push(".src");
    let staging = std::path::PathBuf::from(staging);
    std::fs::write(&staging, contents)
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

fn shell_quote(value: &Path) -> String {
    format!("'{}'", value.display().to_string().replace('\'', "'\\''"))
}

fn toml_string(value: &str) -> String {
    serde_json::to_string(value).expect("encode TOML basic string")
}

fn active_job_markers(root: &Path) -> bool {
    !active_job_ids(root).is_empty()
}

fn active_job_ids(root: &Path) -> Vec<String> {
    fn collect(path: &Path, jobs: &mut Vec<String>) {
        let Ok(entries) = std::fs::read_dir(path) else {
            return;
        };
        for entry in entries.flatten() {
            let child = entry.path();
            if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                if entry.file_name() == "active" {
                    if let Ok(rows) = std::fs::read_dir(&child) {
                        jobs.extend(rows.flatten().filter_map(|row| {
                            row.file_type()
                                .ok()
                                .filter(std::fs::FileType::is_file)
                                .map(|_| row.file_name().to_string_lossy().into_owned())
                        }));
                    }
                } else {
                    collect(&child, jobs);
                }
            }
        }
    }
    let mut jobs = Vec::new();
    collect(root, &mut jobs);
    jobs.sort();
    jobs.dedup();
    jobs
}

fn assert_child_environment(output: &[u8], fixture: &Fixture) {
    let values = output
        .split(|byte| *byte == 0)
        .filter_map(|entry| {
            let separator = entry.iter().position(|byte| *byte == b'=')?;
            Some((
                std::str::from_utf8(&entry[..separator]).ok()?,
                std::str::from_utf8(&entry[separator + 1..]).ok()?,
            ))
        })
        .collect::<BTreeMap<_, _>>();
    for (name, expected) in [
        ("HOME", &fixture.home),
        ("XDG_CONFIG_HOME", &fixture.config_home),
        ("XDG_CACHE_HOME", &fixture.cache_home),
        ("XDG_STATE_HOME", &fixture.state_home),
        ("XDG_DATA_HOME", &fixture.data_home),
        ("XDG_RUNTIME_DIR", &fixture.runtime_dir),
        ("XDG_CONFIG_DIRS", &fixture.config_dirs),
        ("XDG_DATA_DIRS", &fixture.data_dirs),
        ("TMPDIR", &fixture.tmp_dir),
    ] {
        assert_eq!(
            values.get(name).copied(),
            Some(expected.to_str().expect("fixture path is UTF-8")),
            "child variable {name} must point into the private fixture"
        );
    }
    assert!(
        values.get("SPACEDECK_CONFIG").copied()
            == Some(fixture.config.to_str().expect("fixture path is UTF-8")),
        "child config must point to the private fixture config"
    );
    let config = std::fs::read_to_string(&fixture.config).expect("read fixture config");
    assert!(
        config.contains(&fixture.target_state.display().to_string()),
        "target state must point into the private fixture"
    );
}

#[tokio::test]
async fn packaged_mcp_child_builders_preserve_all_private_xdg_roots() {
    let fixture = Fixture::new(PathBuf::from("unused-cli"));

    let mut std_command = Command::new("/usr/bin/env");
    fixture.env(&mut std_command);
    let std_output = std_command
        .arg("-0")
        .output()
        .expect("spawn std child environment probe");
    assert!(std_output.status.success(), "std environment probe failed");
    assert_child_environment(&std_output.stdout, &fixture);

    let tokio_output = fixture
        .tokio_command_for(Path::new("/usr/bin/env"), &["-0"])
        .output()
        .await
        .expect("spawn tokio child environment probe");
    assert!(
        tokio_output.status.success(),
        "tokio environment probe failed"
    );
    assert_child_environment(&tokio_output.stdout, &fixture);
    fixture.assert_preserved();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn official_sdk_acceptance_against_selected_cli_binary() {
    sdk_acceptance().await;
}

/// The acceptance run checks only its fixtures' private state homes.
/// This opt-in variant also proves that the running account's real spacedeck
/// state stays untouched. Anyone using spacedeck under the same account
/// changes those files, so run it alone with `--ignored`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "reads the account's real spacedeck state; run alone with --ignored"]
async fn official_sdk_acceptance_leaves_the_operator_state_alone() {
    let operator = spacedeck_test_support::Sentinels::capture_operator();
    sdk_acceptance().await;
    operator.assert_unchanged();
}

#[allow(clippy::too_many_lines)]
async fn sdk_acceptance() {
    // One run at a time: the transcript and evidence files are shared.
    static RUN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let _run = RUN.lock().await;
    TRANSCRIPT.lock().expect("transcript lock").clear();
    let binary = selected_binary();
    assert!(
        binary.is_file(),
        "selected CLI binary missing: {}",
        binary.display()
    );
    let binary_version = validate_binary(&binary);
    let provenance = provenance(&binary, &binary_version);
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let harness_sources = BTreeMap::from([
        (
            "acceptance_test".to_owned(),
            hash_file(&manifest_dir.join("tests/packaged_mcp.rs")),
        ),
        (
            "schema_helper".to_owned(),
            hash_file(&manifest_dir.join("../spacedeck_server/tests/support/schema.rs")),
        ),
        (
            "cargo_lock".to_owned(),
            hash_file(&manifest_dir.join("../../Cargo.lock")),
        ),
        (
            "workspace_manifest".to_owned(),
            hash_file(&manifest_dir.join("../../Cargo.toml")),
        ),
        (
            "cli_manifest".to_owned(),
            hash_file(&manifest_dir.join("Cargo.toml")),
        ),
        (
            "rust_toolchain".to_owned(),
            hash_file(&manifest_dir.join("../../rust-toolchain.toml")),
        ),
    ]);
    let harness_source_bytes =
        serde_json::to_vec(&harness_sources).expect("serialize harness sources");
    let harness_hash = hex_digest(Sha256::digest(&harness_source_bytes).as_slice());
    let mut outcomes = Vec::new();

    let stdio_fixture = Fixture::new(binary.clone());
    let stdio = connect_stdio(&stdio_fixture).await;
    let (stdio_outcomes, stdio) = exercise_full_grant(
        stdio,
        &stdio_fixture,
        "stdio",
        Endpoint::Stdio(&stdio_fixture),
    )
    .await;
    outcomes.extend(stdio_outcomes);
    stdio.cancel().await.expect("close stdio SDK session");
    stdio_fixture.assert_preserved();
    stdio_fixture.assert_stdio_children_stopped();

    let http_fixture = Fixture::new(binary.clone());
    let mut http_server = start_http(&http_fixture);
    let http = connect_http(&http_server, TOKEN).await;
    let (http_outcomes, http) = exercise_full_grant(
        http,
        &http_fixture,
        "http-full",
        Endpoint::Http(&http_server),
    )
    .await;
    outcomes.extend(http_outcomes);
    http.cancel()
        .await
        .expect("close full-grant HTTP SDK session");
    http_fixture.assert_preserved();
    http_server
        .shutdown()
        .expect("stop and reap full-grant HTTP server child");

    let readonly_fixture = Fixture::new(binary);
    let mut readonly_server = start_http(&readonly_fixture);
    let setup = connect_http(&readonly_server, TOKEN).await;
    let setup_schemas = catalog(&setup).await;
    let read_job = submit_job(
        &setup,
        &setup_schemas,
        "printf readonly-log; sleep 1",
        "readonly-log",
    )
    .await;
    let readonly_job_id = first_job_id(&read_job).to_owned();
    wait_job_terminal(&setup, &setup_schemas, &readonly_job_id).await;
    setup
        .cancel()
        .await
        .expect("close read-only fixture setup session");
    let readonly = connect_http(&readonly_server, READONLY_TOKEN).await;
    outcomes.extend(exercise_readonly(&readonly, "http-readonly", &readonly_job_id).await);
    readonly
        .cancel()
        .await
        .expect("close read-only HTTP SDK session");
    readonly_fixture.assert_preserved();
    readonly_server
        .shutdown()
        .expect("stop and reap read-only HTTP server child");

    let expected = FULL_STDIO_CASES.len() + FULL_HTTP_CASES.len() + READONLY_HTTP_CASES.len();
    assert_eq!(
        outcomes.len(),
        expected,
        "case count is explicit and stable"
    );
    let mut expected_ids = FULL_STDIO_CASES
        .iter()
        .map(|id| format!("stdio/{id}"))
        .collect::<Vec<_>>();
    expected_ids.extend(FULL_HTTP_CASES.iter().map(|id| format!("http-full/{id}")));
    expected_ids.extend(
        READONLY_HTTP_CASES
            .iter()
            .map(|id| format!("http-readonly/{id}")),
    );
    let mut actual_ids = outcomes
        .iter()
        .map(|row| row["id"].as_str().expect("case id").to_owned())
        .collect::<Vec<_>>();
    expected_ids.sort();
    actual_ids.sort();
    assert_eq!(
        actual_ids, expected_ids,
        "all 26 explicit case identities ran once"
    );
    let evidence_dir = std::env::var_os("SPACEDECK_PACKAGED_MCP_EVIDENCE")
        .map_or_else(|| stdio_fixture.root.join("evidence"), PathBuf::from);
    std::fs::create_dir_all(&evidence_dir).expect("create MCP evidence directory");
    let transcript = json!(TRANSCRIPT.lock().expect("transcript lock").clone());
    let transcript_bytes =
        serde_json::to_vec_pretty(&transcript).expect("serialize SDK transcript");
    let transcript_sha256 = hex_digest(Sha256::digest(&transcript_bytes).as_slice());
    std::fs::write(
        evidence_dir.join("packaged-mcp-transcript.json"),
        &transcript_bytes,
    )
    .expect("write SDK request/answer transcript");
    let report = json!({
        "schema":"spacedeck/packaged-mcp-acceptance/v1",
        "provenance":provenance,
        "harness_sha256":harness_hash,
        "harness_sources_sha256":harness_sources,
        "sdk":"rmcp 3.9.0",
        "limits":"RMCP defaults; no transport override",
        "case_count":outcomes.len(),
        "transcript_file":"packaged-mcp-transcript.json",
        "transcript_sha256":transcript_sha256,
        "transcript_entries":transcript.as_array().map_or(0,Vec::len),
        "outcomes":outcomes,
        "limitations":["an answer whose structured content alone passes 16 MiB (both streams at the 8 MiB output bound, or several hosts) is not accepted by the SDK default limits and is not exercised","large SSE events beyond the default limit are not accepted","intermediate first output behavior is not asserted","token retry/replay after an ambiguous transport failure is not exercised"]
    });
    std::fs::write(
        evidence_dir.join("packaged-mcp.json"),
        serde_json::to_vec_pretty(&report).unwrap(),
    )
    .expect("write packaged MCP report");
}

#[test]
#[allow(clippy::too_many_lines)]
fn archive_provenance_configuration_rejects_missing_hashes_and_binary_mismatch() {
    let actual = "a".repeat(64);
    assert!(
        verify_binding(&actual, None).is_err(),
        "missing expected source/archive/binary hashes must fail"
    );
    assert!(
        verify_binding(&actual, Some("invalid")).is_err(),
        "malformed expected hashes must fail"
    );
    assert!(
        verify_binding(&actual, Some(&"b".repeat(64))).is_err(),
        "binary hash mismatch must fail"
    );
    assert!(verify_binding(&actual, Some(&actual.to_ascii_uppercase())).is_ok());

    let target = expected_release_target();
    let version = env!("CARGO_PKG_VERSION");
    let archive = Path::new(&format!("spacedeck-{version}-{target}.tar.gz")).to_path_buf();
    let repository = "https://github.com/example/spacedeck";
    let revision = "b".repeat(40);
    let source_identity = format!("{repository}\n{revision}");
    let verifier_hash = "c".repeat(64);
    let package_docs_hash = "d".repeat(64);
    let record = json!({
        "schema":"spacedeck.release-archive-verification.v1",
        "target":target,
        "version":version,
        "repository":repository,
        "revision":revision,
        "source_identity_label_sha256":hex_digest(Sha256::digest(source_identity.as_bytes()).as_slice()),
        "source_binding":"external workflow invocation; identity label only",
        "archive":{"name":archive.file_name().unwrap().to_string_lossy(),"sha256":actual},
        "binary":{"path":format!("spacedeck-{version}-{target}/spacedeck"),"sha256":actual},
        "harness_sha256":verifier_hash,
        "package_docs_helper_sha256":package_docs_hash,
    });
    let expected_binary_version = format!("spacedeck {version}");
    assert!(
        validate_release_record(
            &record,
            &archive,
            &actual,
            &actual,
            &expected_binary_version,
            target,
            &verifier_hash,
            &package_docs_hash,
        )
        .is_ok()
    );

    for (pointer, wrong) in [
        ("/archive/sha256", "e".repeat(64)),
        ("/binary/sha256", "f".repeat(64)),
        ("/version", "9.9.9".to_owned()),
        (
            "/target",
            if target == "x86_64-unknown-linux-musl" {
                "aarch64-unknown-linux-musl".to_owned()
            } else {
                "x86_64-unknown-linux-musl".to_owned()
            },
        ),
        ("/harness_sha256", "0".repeat(64)),
    ] {
        let mut mismatched = record.clone();
        let mut value = &mut mismatched;
        let parts = pointer
            .trim_start_matches('/')
            .split('/')
            .collect::<Vec<_>>();
        for part in &parts[..parts.len() - 1] {
            value = value.get_mut(*part).expect("record object path");
        }
        value[parts[parts.len() - 1]] = Value::String(wrong);
        assert!(
            validate_release_record(
                &mismatched,
                &archive,
                &actual,
                &actual,
                &expected_binary_version,
                target,
                &verifier_hash,
                &package_docs_hash,
            )
            .is_err(),
            "mismatched verification record field {pointer} must fail"
        );
    }
    assert!(
        validate_release_record(
            &json!({}),
            &archive,
            &actual,
            &actual,
            &expected_binary_version,
            target,
            &verifier_hash,
            &package_docs_hash,
        )
        .is_err(),
        "missing verification record must fail"
    );
}
