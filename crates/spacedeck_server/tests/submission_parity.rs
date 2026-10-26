//! REST and MCP submit retries share one durable target-side submission.
//!
//! This drives both service faces against one [`Spacedeck`] and one
//! [`HostTransport`] routed to a private local target. The target writes a
//! marker once for each submission member; retries must return the typed
//! idempotent answer without adding marker lines or target job records.

#![cfg(all(feature = "http", feature = "mcp-http"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

#[cfg(target_os = "linux")]
use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
#[cfg(target_os = "linux")]
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt as _;
use rmcp::ClientServiceExt as _;
use rmcp::model::{
    CallToolRequestParams, ClientCapabilities, ClientInfo, Implementation, ProtocolVersion,
};
#[cfg(target_os = "linux")]
use rmcp::model::{ReadResourceRequestParams, ResourceContents};
use rmcp::service::ClientLifecycleMode;
use rmcp::transport::StreamableHttpClientTransport;
use spacedeck::audit::AuditLog;
use spacedeck::plan::PlanStore;
use spacedeck::ssh::{SshConfigFile, SshTransport};
use spacedeck::token::TokenAuthority;
#[cfg(target_os = "linux")]
use spacedeck::usage::UsageCounter;
use spacedeck::{HostTransport, Inventory};
use spacedeck_server::Spacedeck;
use tower::ServiceExt as _;

const API_TOKEN: &str = "submission-parity-api-token";
const MANIFEST_ID: &str = "submission-parity";
const GANG_MANIFEST_ID: &str = "submission-parity-gang";
#[cfg(target_os = "linux")]
const RESOURCE_MANIFEST_ID: &str = "r26-resource-projection";
#[cfg(target_os = "linux")]
const RESOURCE_LEDGER_MANIFEST_ID: &str = "r26-ledger-observation";
#[cfg(target_os = "linux")]
const RESOURCE_SECRET: &str = "r26-managed-secret-7f3a";
#[cfg(target_os = "linux")]
const RESOURCE_SECRET_B64: &str = "cjI2LW1hbmFnZWQtc2VjcmV0LTdmM2E=";
#[cfg(target_os = "linux")]
const RESOURCE_STDOUT: &str = "r26-public-stdout\n";
#[cfg(target_os = "linux")]
const RESOURCE_STDERR: &str = "r26-public-stderr\n";
static FIXTURE_SERIAL: AtomicU64 = AtomicU64::new(0);

fn create_private_directory(path: &std::path::Path) {
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        builder.mode(0o700);
    }
    builder
        .create(path)
        .expect("exclusive private fixture directory");
}

struct Fixture {
    deck: Spacedeck,
    root: PathBuf,
    marker: PathBuf,
    ledger: PathBuf,
    manifest: String,
}

impl Fixture {
    fn new() -> Self {
        Self::new_with_ledger(true)
    }

    fn new_without_ledger() -> Self {
        Self::new_with_ledger(false)
    }

    fn new_with_ledger(inject_ledger: bool) -> Self {
        let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
        let mut root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-submission-parity-{}-{serial}",
            std::process::id()
        ));
        if !root.is_absolute() {
            root = std::env::current_dir()
                .expect("fixture current directory")
                .join(root);
        }
        create_private_directory(&root);
        let target_root = root.join("target");
        create_private_directory(&target_root);
        let marker = target_root.join("marker");
        // The server selects its ledger beside the injected audit path.
        let audit = root.join("audit.jsonl");
        let ledger = root.join("ledger.jsonl");
        let config_text = format!(
            "[defaults]\nmax_concurrent = 1\njob_retention_days = 0\n\n[hosts.target]\nlocal = true\npeer_addr = \"127.0.0.1\"\nstate_root = {:?}\n\n[groups]\nwork = [\"target\"]\n",
            target_root.display().to_string()
        );
        let (mut config, inventory) = Inventory::from_toml(&config_text).expect("fixture config");
        config.token_authority = Some(
            TokenAuthority::new("target", local_machine_id(), "submission-parity")
                .expect("fixture authority"),
        );
        let manifest = format!(
            "[manifest]\nname = \"{MANIFEST_ID}\"\non = \"target\"\n\n[matrix]\nseed = [\"first\", \"second\"]\n\n[job]\ncommand = [\"sh\", \"-c\", \"printf '%s\\n' {{seed}} >> {}\"]\n",
            marker.display()
        );
        let deck = Spacedeck::new_with_transport(
            config,
            inventory,
            Arc::new(HostTransport::from_ssh(SshTransport::new(
                SshConfigFile::default(),
                "spacedeck-fixture".to_owned(),
            ))),
            PlanStore::at(root.join("plans")),
            inject_ledger.then(|| AuditLog::at(audit)),
            None,
            None,
        );
        Self {
            deck,
            root,
            marker,
            ledger,
            manifest,
        }
    }

    fn rest_request(&self, token: &str) -> Request<Body> {
        Self::rest_request_with_manifest(token, &self.manifest)
    }

    fn rest_request_with_manifest(token: &str, manifest: &str) -> Request<Body> {
        Request::builder()
            .uri("/api/v1/submit")
            .method("POST")
            .header("Authorization", format!("Bearer {API_TOKEN}"))
            .header("Content-Type", "application/json")
            .body(Body::from(
                serde_json::json!({
                    "manifest": manifest,
                    "hosts": "target",
                    "drain": true,
                    "idempotency_token": token,
                })
                .to_string(),
            ))
            .expect("REST submit request")
    }

    fn mcp_arguments(&self, token: &str) -> serde_json::Map<String, serde_json::Value> {
        Self::mcp_arguments_with_manifest(token, &self.manifest)
    }

    fn mcp_arguments_with_manifest(
        token: &str,
        manifest: &str,
    ) -> serde_json::Map<String, serde_json::Value> {
        serde_json::json!({
            "manifest": manifest,
            "hosts": "target",
            "drain": true,
            "idempotency_token": token,
        })
        .as_object()
        .expect("MCP submit arguments")
        .clone()
    }

    fn gang_manifest(&self) -> String {
        format!(
            "[manifest]\nname = \"{GANG_MANIFEST_ID}\"\nkind = \"gang\"\non = \"target\"\nworkers = 1\ncoord_port = 29501\n\n[job]\ncommand = [\"sh\", \"-c\", \"printf '%s\\n' gang >> {}\"]\n",
            self.marker.display()
        )
    }

    fn marker_lines(&self) -> Vec<String> {
        std::fs::read_to_string(&self.marker)
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn ledger_lines(&self) -> Vec<serde_json::Value> {
        std::fs::read_to_string(&self.ledger)
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).expect("scratch ledger entry"))
            .collect()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

#[cfg(target_os = "linux")]
struct ResourceFixture {
    deck: Spacedeck,
    root: PathBuf,
    outer: PathBuf,
    outer_owned: bool,
    outer_sentinels: Vec<OuterSentinel>,
    state_root: PathBuf,
    release: PathBuf,
    receipt: PathBuf,
    ledger_receipt: PathBuf,
    manifest: String,
}

#[cfg(target_os = "linux")]
struct OuterSentinel {
    path: PathBuf,
    contents: Vec<u8>,
    mode: u32,
    owned: bool,
}

#[cfg(target_os = "linux")]
impl ResourceFixture {
    #[allow(clippy::too_many_lines)]
    fn new() -> Self {
        let serial = FIXTURE_SERIAL.fetch_add(1, Ordering::Relaxed);
        let base = spacedeck_test_support::scratch_root();
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("fixture clock")
            .as_nanos();
        let root = base.join(format!(
            "sd-r26-resource-{}-{serial}-{nonce}",
            std::process::id()
        ));
        let release = base.join(format!(
            "sd-r26-release-{}-{serial}-{nonce}",
            std::process::id()
        ));
        assert!(!root.exists(), "fixture root already exists");
        assert!(!release.exists(), "release marker already exists");
        mkdir_0700(&root);
        let xdg_state = std::env::var_os("XDG_STATE_HOME")
            .map(PathBuf::from)
            .expect("fixture requires private XDG_STATE_HOME");
        assert!(
            xdg_state.starts_with(base.parent().expect("temp parent")),
            "fixture XDG_STATE_HOME must be under the private temp root"
        );
        let outer = xdg_state.join("spacedeck");
        let outer_owned = if outer.exists() {
            false
        } else {
            mkdir_0700(&outer);
            true
        };
        let target_base = root.join("target");
        let bin = root.join("bin");
        mkdir_0700(&target_base);
        mkdir_0700(&bin);
        for name in ["ssh", "nvidia-smi", "rocm-smi", "xpu-smi"] {
            write_executable(&bin.join(name), "#!/bin/sh\nexit 127\n");
        }

        let machine_id = local_machine_id();
        let state_root = target_base.join(&machine_id);
        let receipt = root.join("receipt");
        let ledger_receipt = root.join("ledger-receipt");
        let config_text = format!(
            "[defaults]\nmax_concurrent = 1\njob_retention_days = 0\n\n[limits]\nautoconfirm_max_hosts = 1\nmax_jobs_per_manifest = 4\nmax_running_per_manifest = 1\n\n[hosts.target]\nlocal = true\npeer_addr = \"127.0.0.1\"\npath = {:?}\nstate_root = {:?}\nslots = 1\n\n[groups]\nwork = [\"target\"]\n",
            format!("{}:/usr/bin:/bin", bin.display()),
            target_base.display().to_string(),
        );
        let (mut config, inventory) =
            Inventory::from_toml(&config_text).expect("resource fixture config");
        config.token_authority = Some(
            TokenAuthority::new("target", machine_id, "r26-resource-projection")
                .expect("resource fixture authority"),
        );
        let deck = Spacedeck::new_with_transport(
            config,
            inventory,
            Arc::new(HostTransport::from_ssh(SshTransport::new(
                SshConfigFile::default(),
                "spacedeck-fixture".to_owned(),
            ))),
            PlanStore::at(root.join("plans")),
            Some(AuditLog::at(root.join("audit.jsonl"))),
            Some(UsageCounter::at(root.join("usage.tsv"))),
            None,
        )
        .with_schema(serde_json::json!({"schema": "spacedeck/v1"}));
        let mut outer_sentinels = Vec::new();
        for (name, contents) in [
            ("audit.jsonl", b"outer-audit-sentinel\n".as_slice()),
            ("usage.tsv", b"outer-usage-sentinel\n".as_slice()),
            ("ledger.jsonl", b"outer-ledger-sentinel\n".as_slice()),
        ] {
            let path = outer.join(name);
            let (contents, mode, owned) = if path.exists() {
                let existing = std::fs::read(&path).expect("existing outer sentinel");
                assert!(
                    existing.is_empty(),
                    "existing outer sentinel is not empty: {name}"
                );
                let mode = std::fs::metadata(&path)
                    .expect("existing outer sentinel metadata")
                    .permissions()
                    .mode()
                    & 0o777;
                (existing, mode, false)
            } else {
                std::fs::write(&path, contents).expect("outer sentinel");
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
                    .expect("outer sentinel mode");
                (contents.to_vec(), 0o600, true)
            };
            outer_sentinels.push(OuterSentinel {
                path,
                contents,
                mode,
                owned,
            });
        }
        let shell = format!(
            "printf '%s' {stdout}; printf '%s' {stderr} >&2; i=0; while [ ! -e {release} ] && [ \"$i\" -lt 3000 ]; do i=$((i + 1)); sleep 0.01; done; if [ ! -e {release} ]; then exit 124; fi; printf '%s' \"$R26_MANAGED\" > {receipt}",
            stdout = shell_quote(RESOURCE_STDOUT),
            stderr = shell_quote(RESOURCE_STDERR),
            release = shell_quote(&release),
            receipt = shell_quote(&receipt),
        );
        let name = RESOURCE_MANIFEST_ID;
        let secret = RESOURCE_SECRET;
        let manifest = format!(
            "[manifest]\nname = {name:?}\non = \"target\"\n\n[job]\ncommand = [\"sh\", \"-c\", {shell:?}]\nenv = {{ R26_MANAGED = {secret:?} }}\n"
        );
        Self {
            deck,
            root,
            outer,
            outer_owned,
            outer_sentinels,
            state_root,
            release,
            receipt,
            ledger_receipt,
            manifest,
        }
    }

    fn rest_submit_request(
        &self,
        token: &str,
        plan: Option<bool>,
        plan_token: Option<&str>,
        run_id: Option<&str>,
    ) -> Request<Body> {
        self.rest_submit_request_with_drain(token, false, plan, plan_token, run_id)
    }

    fn rest_submit_request_with_drain(
        &self,
        token: &str,
        drain: bool,
        plan: Option<bool>,
        plan_token: Option<&str>,
        run_id: Option<&str>,
    ) -> Request<Body> {
        let manifest = serde_json::Value::String(self.manifest.clone());
        Self::rest_submit_manifest_request(&manifest, token, drain, plan, plan_token, run_id)
    }

    fn rest_submit_manifest_request(
        manifest: &serde_json::Value,
        token: &str,
        drain: bool,
        plan: Option<bool>,
        plan_token: Option<&str>,
        run_id: Option<&str>,
    ) -> Request<Body> {
        let mut body = serde_json::json!({
            "manifest": manifest,
            "hosts": "target",
            "idempotency_token": token,
            "drain": drain,
        });
        if let Some(plan) = plan {
            body["plan"] = serde_json::json!(plan);
        }
        if let Some(plan_token) = plan_token {
            body["plan_token"] = serde_json::json!(plan_token);
        }
        if let Some(run_id) = run_id {
            body["run_id"] = serde_json::json!(run_id);
        }
        Request::builder()
            .uri("/api/v1/submit")
            .method("POST")
            .header("Authorization", format!("Bearer {API_TOKEN}"))
            .header("Content-Type", "application/json")
            .body(Body::from(body.to_string()))
            .expect("REST submit request")
    }

    fn ledger_manifest(&self) -> serde_json::Value {
        let shell = format!(
            "printf '%s' r26-ledger; printf '%s' \"$R26_MANAGED\" > {}",
            shell_quote(&self.ledger_receipt)
        );
        serde_json::json!(format!(
            "[manifest]\nname = {RESOURCE_LEDGER_MANIFEST_ID:?}\non = \"target\"\n\n[job]\ncommand = [\"sh\", \"-c\", {shell:?}]\nenv = {{ R26_MANAGED = {RESOURCE_SECRET:?} }}\n"
        ))
    }

    fn assert_outer_sentinels(&self) {
        for sentinel in &self.outer_sentinels {
            assert_private_mode(&sentinel.path, sentinel.mode);
            let actual = std::fs::read(&sentinel.path).expect("outer sentinel");
            assert_eq!(
                actual.as_slice(),
                sentinel.contents.as_slice(),
                "outer sentinel changed: {}",
                sentinel.path.display()
            );
        }
    }

    fn release_and_wait(&self) {
        std::fs::write(&self.release, b"release\n").expect("release marker");
        let deadline = Instant::now() + Duration::from_secs(40);
        let not_before = Instant::now() + Duration::from_secs(1);
        loop {
            if target_quiesced(&self.state_root) && Instant::now() >= not_before {
                break;
            }
            assert!(Instant::now() < deadline, "target job did not quiesce");
            std::thread::sleep(Duration::from_millis(25));
        }
        assert!(target_quiesced(&self.state_root), "target job still live");
    }

    async fn assert_polled_quiescent(&self, job_id: &str) {
        let host = self
            .deck
            .inventory()
            .hosts()
            .iter()
            .find(|host| host.name == "target")
            .expect("target inventory host");
        let client = spacedeck::jobs::JobClient::new(self.deck.transport());
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let report = client
                .poll_scoped(host, &[], spacedeck::launch::PollScope::All)
                .await
                .expect("terminal target poll");
            if let Some(observation) = report
                .jobs
                .iter()
                .find(|observation| observation.id.as_str() == job_id)
                && observation.status.to_string() == "exited:0"
                && !observation.group_alive
                && !observation.supervisor_alive
                && observation.liveness_error.is_none()
                && directory_empty_or_missing(&self.state_root.join("active"))
                && directory_tree_empty_or_missing(&self.state_root.join("slots"))
                && directory_tree_empty_or_missing(&self.state_root.join("claims"))
                && target_processes_absent(&self.state_root.join("jobs"))
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "terminal target poll did not prove quiescence: {:?}",
                report.jobs
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for ResourceFixture {
    fn drop(&mut self) {
        let _ = std::fs::write(&self.release, b"release\n");
        let deadline = Instant::now() + Duration::from_secs(40);
        let mut quiesced = false;
        while Instant::now() < deadline {
            if target_quiesced(&self.state_root) {
                quiesced = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        if quiesced && !processes_reference_path(&self.root) {
            let _ = std::fs::remove_dir_all(&self.root);
            for sentinel in &self.outer_sentinels {
                if sentinel.owned {
                    let _ = std::fs::remove_file(&sentinel.path);
                }
            }
            if self.outer_owned {
                let _ = std::fs::remove_dir(&self.outer);
            }
            let _ = std::fs::remove_file(&self.release);
        } else {
            eprintln!(
                "fixture retained uncertain target state at {}",
                self.root.display()
            );
        }
    }
}

#[cfg(target_os = "linux")]
fn mkdir_0700(path: &std::path::Path) {
    let mut builder = std::fs::DirBuilder::new();
    builder.mode(0o700);
    builder.create(path).expect("private directory");
}

/// Installed by a child process so this process never holds a writable
/// descriptor on the executable: another thread's `fork` could inherit it,
/// `exec` of the shim would fail with `ETXTBSY`, and a PATH search would run
/// the real tool instead.
#[cfg(target_os = "linux")]
fn write_executable(path: &std::path::Path, text: &str) {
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

#[cfg(target_os = "linux")]
fn shell_quote(value: impl AsRef<std::ffi::OsStr>) -> String {
    let text = value.as_ref().to_string_lossy();
    format!("'{}'", text.replace('\'', "'\\''"))
}

#[cfg(target_os = "linux")]
fn assert_private_mode(path: &std::path::Path, mode: u32) {
    let actual = std::fs::metadata(path)
        .unwrap_or_else(|error| panic!("metadata {}: {error}", path.display()))
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(actual, mode, "private mode {}", path.display());
}

#[cfg(target_os = "linux")]
fn assert_no_secret(text: &str, label: &str) {
    assert!(
        !text.contains(RESOURCE_SECRET),
        "raw secret in {label}: {text}"
    );
    assert!(
        !text.contains(RESOURCE_SECRET_B64),
        "encoded secret in {label}: {text}"
    );
}

#[cfg(target_os = "linux")]
fn target_quiesced(state_root: &std::path::Path) -> bool {
    directory_empty_or_missing(&state_root.join("active"))
        && directory_tree_empty_or_missing(&state_root.join("slots"))
        && directory_tree_empty_or_missing(&state_root.join("claims"))
        && target_processes_absent(&state_root.join("jobs"))
}

#[cfg(target_os = "linux")]
fn directory_empty_or_missing(path: &std::path::Path) -> bool {
    match std::fs::read_dir(path) {
        Ok(mut entries) => entries.next().is_none(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
        Err(_) => false,
    }
}

#[cfg(target_os = "linux")]
fn directory_tree_empty_or_missing(path: &std::path::Path) -> bool {
    let entries = match std::fs::read_dir(path) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return true,
        Err(_) => return false,
    };
    for entry in entries {
        let Ok(entry) = entry else {
            return false;
        };
        let path = entry.path();
        if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            if !directory_tree_empty_or_missing(&path) {
                return false;
            }
        } else {
            return false;
        }
    }
    true
}

#[cfg(target_os = "linux")]
fn target_processes_absent(jobs_root: &std::path::Path) -> bool {
    let entries = match std::fs::read_dir(jobs_root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return true,
        Err(_) => return false,
    };
    for entry in entries {
        let Ok(entry) = entry else {
            return false;
        };
        let path = entry.path();
        if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        // The launch-owned controller publishes `drained` only after its
        // process-group identity is empty; `ended` is written before the
        // supervisor publishes the terminal record and removes the active
        // index. Retained identities are then checked against /proc so a
        // positive number alone cannot be mistaken for process quiescence.
        let status = std::fs::read_to_string(path.join("status")).unwrap_or_default();
        let controller = std::fs::read_to_string(path.join("controller_state")).unwrap_or_default();
        let Some(pgid) = identity(&path.join("pgid")) else {
            return false;
        };
        let Some(supervisor_pgid) = identity(&path.join("supervisor_pgid")) else {
            return false;
        };
        if !status.starts_with("exited:")
            || !path.join("ended").exists()
            || controller.trim() != "drained"
            || !process_group_absent(pgid)
            || !process_identity_absent(supervisor_pgid)
            || !process_group_absent(supervisor_pgid)
        {
            return false;
        }
        let Ok(controller_pgid) = optional_identity(&path.join("controller_pgid")) else {
            return false;
        };
        if let Some(controller_pgid) = controller_pgid
            && (!process_identity_absent(controller_pgid) || !process_group_absent(controller_pgid))
        {
            return false;
        }
    }
    true
}

#[cfg(target_os = "linux")]
fn identity(path: &std::path::Path) -> Option<u32> {
    let raw = std::fs::read_to_string(path).ok()?;
    let pid = raw.trim().parse::<u32>().ok()?;
    (pid > 0).then_some(pid)
}

#[cfg(target_os = "linux")]
fn optional_identity(path: &std::path::Path) -> Result<Option<u32>, ()> {
    let raw = match std::fs::read_to_string(path) {
        Ok(raw) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(()),
    };
    let pid = raw.trim().parse::<u32>().map_err(|_| ())?;
    if pid == 0 {
        return Err(());
    }
    Ok(Some(pid))
}

#[cfg(target_os = "linux")]
#[derive(Clone, Copy)]
struct ProcRecord {
    state: char,
    pgid: u32,
}

#[cfg(target_os = "linux")]
fn proc_record(pid: u32) -> Result<Option<ProcRecord>, ()> {
    let path = format!("/proc/{pid}/stat");
    let raw = match std::fs::read_to_string(path) {
        Ok(raw) => raw,
        Err(error) if process_gone(&error) => return Ok(None),
        Err(_) => return Err(()),
    };
    let Some((_, fields)) = raw.rsplit_once(')') else {
        return Err(());
    };
    let mut fields = fields.split_whitespace();
    let Some(state) = fields.next().and_then(|value| value.chars().next()) else {
        return Err(());
    };
    let Some(_parent) = fields.next() else {
        return Err(());
    };
    let Some(process_group) = fields.next().and_then(|value| value.parse::<u32>().ok()) else {
        return Err(());
    };
    Ok(Some(ProcRecord {
        state,
        pgid: process_group,
    }))
}

/// Whether a `/proc/<pid>` read failed because the process went away. One
/// that exits between the open and the read fails with `ESRCH`, which is not
/// `NotFound`; a scan over every process on a busy machine meets that often
/// enough to flip a quiescence check that has just passed.
#[cfg(target_os = "linux")]
fn process_gone(error: &std::io::Error) -> bool {
    const ESRCH: i32 = 3;
    error.kind() == std::io::ErrorKind::NotFound || error.raw_os_error() == Some(ESRCH)
}

#[cfg(target_os = "linux")]
fn process_identity_absent(pid: u32) -> bool {
    match proc_record(pid) {
        Ok(None) => true,
        Ok(Some(record)) => record.state == 'Z',
        Err(()) => false,
    }
}

#[cfg(target_os = "linux")]
fn process_group_absent(pgid: u32) -> bool {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return false;
    };
    for entry in entries {
        let Ok(entry) = entry else {
            return false;
        };
        let Ok(candidate_pid) = entry.file_name().to_string_lossy().parse::<u32>() else {
            continue;
        };
        match proc_record(candidate_pid) {
            Ok(Some(record)) if record.pgid == pgid && record.state != 'Z' => return false,
            Ok(Some(_) | None) => {}
            Err(()) => return false,
        }
    }
    true
}

#[cfg(target_os = "linux")]
fn processes_reference_path(root: &std::path::Path) -> bool {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return true;
    };
    let needle = root.as_os_str().as_encoded_bytes();
    for entry in entries {
        let Ok(entry) = entry else {
            return true;
        };
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<u32>() else {
            continue;
        };
        if proc_record(pid)
            .ok()
            .flatten()
            .is_some_and(|record| record.state == 'Z')
        {
            continue;
        }
        let cmdline = match std::fs::read(format!("/proc/{pid}/cmdline")) {
            Ok(bytes) => bytes,
            Err(error) if process_gone(&error) => continue,
            Err(_) => return true,
        };
        if cmdline.windows(needle.len()).any(|window| window == needle) {
            return true;
        }
        if std::fs::read_link(format!("/proc/{pid}/cwd"))
            .ok()
            .is_some_and(|cwd| cwd.starts_with(root))
        {
            return true;
        }
    }
    false
}

#[cfg(target_os = "linux")]
fn child_resource_roots_quiesced(tmp: &std::path::Path) -> bool {
    let entries = match std::fs::read_dir(tmp) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return true,
        Err(_) => return false,
    };
    for entry in entries {
        let Ok(entry) = entry else {
            return false;
        };
        let root = entry.path();
        if !entry
            .file_name()
            .to_string_lossy()
            .starts_with("sd-r26-resource-")
        {
            continue;
        }
        if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            continue;
        }
        let state_root = root.join("target").join(local_machine_id());
        if !target_quiesced(&state_root) || processes_reference_path(&root) {
            return false;
        }
    }
    true
}

#[cfg(target_os = "linux")]
fn resource_text(contents: &[ResourceContents]) -> String {
    let ResourceContents::TextResourceContents { text, .. } = &contents[0] else {
        panic!("resource was not text")
    };
    text.clone()
}

#[cfg(target_os = "linux")]
async fn mcp_tool_json(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ClientInfo>,
    name: &str,
    arguments: serde_json::Value,
) -> serde_json::Value {
    let arguments = arguments.as_object().expect("MCP object arguments").clone();
    let answer = tokio::time::timeout(
        Duration::from_secs(5),
        client.call_tool(CallToolRequestParams::new(name.to_owned()).with_arguments(arguments)),
    )
    .await
    .unwrap_or_else(|_| panic!("MCP {name} timed out"))
    .unwrap_or_else(|error| panic!("MCP {name} failed: {error}"));
    let answer_json = serde_json::to_string(&answer).expect("MCP full answer JSON");
    assert_no_secret(&answer_json, &format!("MCP {name} full answer"));
    assert!(!answer.is_error.unwrap_or(false), "MCP {name}: {answer:?}");
    serde_json::to_value(&answer.structured_content).expect("MCP structured JSON")
}

#[cfg(target_os = "linux")]
struct ResourceServer {
    task: Option<tokio::task::JoinHandle<()>>,
}

#[cfg(target_os = "linux")]
impl ResourceServer {
    async fn stop(mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

#[cfg(target_os = "linux")]
impl Drop for ResourceServer {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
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
    let output = std::process::Command::new("uname")
        .arg("-n")
        .output()
        .expect("uname target identity");
    let value = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    assert!(
        !value.is_empty(),
        "the loopback target has no machine identity"
    );
    value
}

async fn rest_submit(
    app: &axum::Router,
    request: Request<Body>,
) -> (StatusCode, serde_json::Value) {
    let response = app.clone().oneshot(request).await.expect("REST response");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("REST body")
        .to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).expect("REST JSON response"),
    )
}

fn resume_request(
    manifest_id: &str,
    run_id: Option<&str>,
    plan: Option<bool>,
    plan_token: Option<&str>,
) -> Request<Body> {
    let mut body = serde_json::json!({"manifest_id": manifest_id, "hosts": "target"});
    if let Some(run_id) = run_id {
        body["run_id"] = serde_json::json!(run_id);
    }
    if let Some(plan) = plan {
        body["plan"] = serde_json::json!(plan);
    }
    if let Some(plan_token) = plan_token {
        body["plan_token"] = serde_json::json!(plan_token);
    }
    Request::builder()
        .uri("/api/v1/resume")
        .method("POST")
        .header("Authorization", format!("Bearer {API_TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(body.to_string()))
        .expect("resume request")
}

async fn connect_mcp(uri: &str) -> rmcp::service::RunningService<rmcp::RoleClient, ClientInfo> {
    let mut config =
        rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig::with_uri(uri);
    config.auth_header = Some(API_TOKEN.to_owned());
    let transport = StreamableHttpClientTransport::from_config(config);
    let mut info = ClientInfo::new(
        ClientCapabilities::default(),
        Implementation::new("submission-parity", "0.0.1"),
    );
    info.protocol_version = ProtocolVersion::V_2026_07_28;
    info.serve_with_lifecycle(
        transport,
        ClientLifecycleMode::Discover {
            preferred_versions: vec![ProtocolVersion::V_2026_07_28],
        },
    )
    .await
    .expect("MCP handshake")
}

async fn mcp_submit(
    client: &rmcp::service::RunningService<rmcp::RoleClient, ClientInfo>,
    arguments: serde_json::Map<String, serde_json::Value>,
) -> serde_json::Value {
    let answer = client
        .call_tool(CallToolRequestParams::new("submit").with_arguments(arguments))
        .await
        .expect("MCP submit response");
    assert!(!answer.is_error.unwrap_or(false), "{answer:?}");
    serde_json::to_value(&answer.structured_content).expect("MCP structured response")
}

fn assert_placed_for(body: &serde_json::Value, manifest_id: &str, total: usize) {
    assert_eq!(body["manifest_id"], manifest_id, "{body}");
    assert_eq!(body["total"].as_u64(), Some(total as u64), "{body}");
    assert_eq!(body["finished"].as_array().map(Vec::len), Some(2), "{body}");
    assert_eq!(body["running"].as_array().map(Vec::len), Some(0), "{body}");
    assert_eq!(body["unplaced"].as_array().map(Vec::len), Some(0), "{body}");
    assert_run_id(body);
}

fn assert_run_id(body: &serde_json::Value) -> &str {
    let run_id = body["run_id"].as_str().expect("coordinated run ID");
    assert_eq!(run_id.len(), 64, "{body}");
    assert!(
        run_id
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "run ID is not canonical lowercase hexadecimal: {body}"
    );
    run_id
}

fn assert_placed(body: &serde_json::Value) {
    assert_placed_for(body, MANIFEST_ID, 2);
}

fn assert_gang_placed(body: &serde_json::Value) {
    assert_eq!(body["manifest_id"], GANG_MANIFEST_ID, "{body}");
    assert_eq!(body["total"].as_u64(), Some(1), "{body}");
    assert_eq!(body["finished"].as_array().map(Vec::len), Some(0), "{body}");
    assert_eq!(body["running"].as_array().map(Vec::len), Some(1), "{body}");
    assert_eq!(body["unplaced"].as_array().map(Vec::len), Some(0), "{body}");
}

fn assert_already_done(body: &serde_json::Value) -> String {
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["idempotent"], true, "{body}");
    let owner = body["manifest_id"].as_str().expect("existing owner");
    assert_eq!(owner.len(), 64, "{body}");
    assert!(owner.bytes().all(|byte| byte.is_ascii_hexdigit()), "{body}");
    owner.to_owned()
}

async fn assert_one_target_job_set(fixture: &Fixture, app: &axum::Router) {
    assert_target_job_set(fixture, app, MANIFEST_ID, &["first", "second"]).await;
    let entries = fixture.ledger_lines();
    assert_eq!(entries.len(), 2, "production injected ledger: {entries:?}");
    assert!(entries.iter().all(|entry| entry["manifest"] == MANIFEST_ID));
}

async fn assert_target_job_set(
    fixture: &Fixture,
    app: &axum::Router,
    manifest_id: &str,
    expected_marker: &[&str],
) {
    let expected_marker: Vec<String> = expected_marker
        .iter()
        .map(|line| (*line).to_owned())
        .collect();
    for _ in 0..100 {
        if fixture.marker_lines() == expected_marker {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(fixture.marker_lines(), expected_marker);
    let (status, body) = rest_submit(
        app,
        Request::builder()
            .uri("/api/v1/jobs?hosts=target&all=true")
            .header("Authorization", format!("Bearer {API_TOKEN}"))
            .body(Body::empty())
            .expect("job listing request"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = body["results"].as_array().expect("job rows");
    assert_eq!(rows.len(), expected_marker.len(), "{body}");
    assert!(rows.iter().all(|row| row["host"] == "target"), "{body}");
    assert!(
        rows.iter().all(|row| row["manifest_id"] == manifest_id),
        "{body}"
    );
}

#[tokio::test]
async fn rest_retry_and_mcp_retry_share_one_durable_submission() {
    let fixture = Fixture::new();
    let app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());
    let token = "rest-then-mcp-token";

    let (status, first) = rest_submit(&app, fixture.rest_request(token)).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_placed(&first);
    let first_run_id = assert_run_id(&first).to_owned();

    let (status, rest_retry) = rest_submit(&app, fixture.rest_request(token)).await;
    assert_eq!(status, StatusCode::OK, "{rest_retry}");
    assert_eq!(assert_run_id(&rest_retry), first_run_id, "{rest_retry}");
    let rest_owner = assert_already_done(&rest_retry);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("MCP listener");
    let uri = format!("http://{}/mcp", listener.local_addr().expect("MCP address"));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let client = connect_mcp(&uri).await;
    let mcp_retry = mcp_submit(&client, fixture.mcp_arguments(token)).await;
    assert_eq!(assert_run_id(&mcp_retry), first_run_id, "{mcp_retry}");
    let mcp_owner = assert_already_done(&mcp_retry);
    assert_eq!(mcp_owner, rest_owner);
    client.cancel().await.ok();
    server.abort();
    let _ = server.await;

    assert_one_target_job_set(
        &fixture,
        &spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned()),
    )
    .await;
}

#[cfg(target_os = "linux")]
fn resource_projection_child_root() -> (PathBuf, PathBuf) {
    let base = spacedeck_test_support::scratch_root();
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("child clock")
        .as_nanos();
    let root = base.join(format!(
        "sd-r26-resource-child-{}-{nonce}",
        std::process::id()
    ));
    assert!(!root.exists(), "child root already exists");
    mkdir_0700(&root);
    for name in ["home", "state", "config", "cache", "tmp"] {
        mkdir_0700(&root.join(name));
    }
    let outer = root.join("state/spacedeck");
    mkdir_0700(&outer);
    for name in ["audit.jsonl", "usage.tsv", "ledger.jsonl"] {
        let path = outer.join(name);
        std::fs::write(&path, []).expect("child outer sentinel");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
            .expect("child outer sentinel mode");
    }
    (root, outer)
}

#[cfg(target_os = "linux")]
fn run_resource_projection_child() {
    let (root, outer) = resource_projection_child_root();
    let mut child = std::process::Command::new(
        std::env::current_exe().expect("submission parity test executable"),
    )
    .args([
        "--exact",
        "rest_mcp_resource_managed_secret_projection",
        "--nocapture",
    ])
    .env_clear()
    .env("SPACEDECK_Z5_CHILD", "1")
    .env("SPACEDECK_Z5_CHILD_MARKER", root.join("child-completed"))
    .env("HOME", root.join("home"))
    .env("XDG_STATE_HOME", root.join("state"))
    .env("XDG_CONFIG_HOME", root.join("config"))
    .env("XDG_CACHE_HOME", root.join("cache"))
    .env("TMPDIR", root.join("tmp"))
    .env("PATH", "/usr/bin:/bin")
    .env("LC_ALL", "C.UTF-8")
    .env("LANG", "C.UTF-8")
    .env("RUST_BACKTRACE", "0")
    .spawn()
    .unwrap_or_else(|error| {
        let _ = std::fs::remove_dir_all(&root);
        panic!("run isolated resource regression: {error}");
    });
    let child_deadline = Instant::now() + Duration::from_secs(90);
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) => {
                if Instant::now() >= child_deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    assert!(
                        child_resource_roots_quiesced(&root.join("tmp")),
                        "timed-out child retained live target state under {}",
                        root.display()
                    );
                    let _ = std::fs::remove_dir_all(&root);
                    panic!("isolated resource regression timed out");
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                assert!(
                    child_resource_roots_quiesced(&root.join("tmp")),
                    "child wait failed with live target state under {}: {error}",
                    root.display()
                );
                let _ = std::fs::remove_dir_all(&root);
                panic!("child wait failed: {error}");
            }
        }
    };

    assert_private_mode(&root, 0o700);
    assert_private_mode(&outer, 0o700);
    for name in ["audit.jsonl", "usage.tsv", "ledger.jsonl"] {
        let path = outer.join(name);
        assert_private_mode(&path, 0o600);
        assert!(
            std::fs::read(&path)
                .expect("child outer sentinel read")
                .is_empty(),
            "child outer sentinel changed: {}",
            path.display()
        );
    }
    let safe_to_remove = child_resource_roots_quiesced(&root.join("tmp"));
    assert!(
        safe_to_remove,
        "child retained live target state under {}",
        root.display()
    );
    let child_marker = std::fs::read(root.join("child-completed")).unwrap_or_default();
    std::fs::remove_dir_all(&root).expect("child root cleanup");
    assert!(status.success(), "isolated resource regression failed");
    assert_eq!(
        child_marker, b"resource-projection-assertions-passed\n",
        "resource child assertions did not run"
    );
}

#[tokio::test]
async fn submit_without_an_injected_ledger_writes_no_ledger_record() {
    if std::env::var_os("SPACEDECK_Z5_CHILD").is_none() {
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-submission-parity-ambient-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        for directory in ["home", "state", "config", "cache", "tmp"] {
            std::fs::create_dir_all(root.join(directory)).expect("ambient regression root");
            std::fs::set_permissions(root.join(directory), std::fs::Permissions::from_mode(0o700))
                .expect("restrict ambient regression directory");
        }
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))
            .expect("restrict ambient regression root");
        let status = std::process::Command::new(
            std::env::current_exe().expect("submission parity test executable"),
        )
        .args([
            "--exact",
            "submit_without_an_injected_ledger_writes_no_ledger_record",
            "--nocapture",
        ])
        .env("SPACEDECK_Z5_CHILD", "1")
        .env("SPACEDECK_Z5_CHILD_MARKER", root.join("child-completed"))
        .env("HOME", root.join("home"))
        .env("XDG_STATE_HOME", root.join("state"))
        .env("XDG_CONFIG_HOME", root.join("config"))
        .env("XDG_CACHE_HOME", root.join("cache"))
        .env("TMPDIR", root.join("tmp"))
        .status()
        .expect("run isolated no-ledger regression");
        assert!(status.success(), "isolated no-ledger regression failed");
        assert_eq!(
            std::fs::read(root.join("child-completed")).unwrap_or_default(),
            b"no-ledger-assertions-passed\n",
            "isolated no-ledger child assertions did not run"
        );
        let _ = std::fs::remove_dir_all(root);
        return;
    }

    let fixture = Fixture::new_without_ledger();
    let state_root = std::path::PathBuf::from(
        std::env::var_os("XDG_STATE_HOME").expect("private XDG state root"),
    );
    assert!(
        std::fs::read_dir(&state_root)
            .expect("read private XDG state root")
            .next()
            .is_none(),
        "ambient XDG state is not empty before the test"
    );
    let ambient = spacedeck::ledger::Ledger::default_path().expect("private XDG state root");
    assert!(!ambient.exists(), "ambient ledger exists before the test");
    let app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());

    let (status, body) = rest_submit(&app, fixture.rest_request("without-ledger-token")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_placed(&body);
    assert!(fixture.ledger_lines().is_empty());
    assert!(!ambient.exists(), "a no-ledger submit discovered XDG state");
    assert!(
        std::fs::read_dir(state_root)
            .expect("read private XDG state root after submit")
            .next()
            .is_none(),
        "a no-ledger submit created ambient XDG state"
    );
    std::fs::write(
        std::env::var_os("SPACEDECK_Z5_CHILD_MARKER").unwrap(),
        b"no-ledger-assertions-passed\n",
    )
    .unwrap();
}

#[tokio::test]
async fn mcp_retry_and_rest_retry_share_one_durable_submission() {
    let fixture = Fixture::new();
    let app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("MCP listener");
    let uri = format!("http://{}/mcp", listener.local_addr().expect("MCP address"));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let client = connect_mcp(&uri).await;
    let token = "mcp-then-rest-token";

    let first = mcp_submit(&client, fixture.mcp_arguments(token)).await;
    assert_placed(&first);
    let first_run_id = assert_run_id(&first).to_owned();
    let mcp_retry = mcp_submit(&client, fixture.mcp_arguments(token)).await;
    assert_eq!(assert_run_id(&mcp_retry), first_run_id, "{mcp_retry}");
    let mcp_owner = assert_already_done(&mcp_retry);

    let rest_app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());
    let (status, rest_retry) = rest_submit(&rest_app, fixture.rest_request(token)).await;
    assert_eq!(status, StatusCode::OK, "{rest_retry}");
    assert_eq!(assert_run_id(&rest_retry), first_run_id, "{rest_retry}");
    let rest_owner = assert_already_done(&rest_retry);
    assert_eq!(rest_owner, mcp_owner);

    assert_one_target_job_set(&fixture, &rest_app).await;
    client.cancel().await.ok();
    server.abort();
    let _ = server.await;
}

async fn submit_two_independent_runs(fixture: &Fixture, app: &axum::Router) -> (String, String) {
    let (status, first) = rest_submit(app, fixture.rest_request("independent-run-one")).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let first_run_id = assert_run_id(&first).to_owned();
    let (status, second) = rest_submit(app, fixture.rest_request("independent-run-two")).await;
    assert_eq!(status, StatusCode::OK, "{second}");
    let second_run_id = assert_run_id(&second).to_owned();
    assert_ne!(
        first_run_id, second_run_id,
        "independent submits shared a run"
    );
    (first_run_id, second_run_id)
}

async fn assert_resume_selector_is_ambiguous(app: &axum::Router, expected_run_ids: &[&str]) {
    let request = Request::builder()
        .uri("/api/v1/resume")
        .method("POST")
        .header("Authorization", format!("Bearer {API_TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({"manifest_id": MANIFEST_ID, "hosts": "target"}).to_string(),
        ))
        .expect("ambiguous resume request");
    let (status, ambiguous) = rest_submit(app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{ambiguous}");
    assert_eq!(ambiguous["run_error"]["schema"], "spacedeck/run-error-v1");
    assert_eq!(ambiguous["run_error"]["kind"], "ambiguous_run");
    let candidates = ambiguous["run_error"]["candidate_run_ids"]
        .as_array()
        .expect("ambiguous resume lists candidate IDs");
    assert_eq!(candidates.len(), expected_run_ids.len(), "{ambiguous}");
    for run_id in expected_run_ids {
        assert!(
            candidates.contains(&serde_json::json!(run_id)),
            "{ambiguous}"
        );
    }
}

async fn assert_unknown_resume_run_is_not_found(app: &axum::Router) {
    let request = Request::builder()
        .uri("/api/v1/resume")
        .method("POST")
        .header("Authorization", format!("Bearer {API_TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({
                "manifest_id": MANIFEST_ID,
                "run_id": "f".repeat(64),
                "hosts": "target"
            })
            .to_string(),
        ))
        .expect("unknown selected resume request");
    let (status, unknown) = rest_submit(app, request).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{unknown}");
    assert_eq!(unknown["run_error"]["kind"], "unknown_run");
    assert_eq!(unknown["run_error"]["run_id"], "f".repeat(64));
}

async fn assert_changed_catalog_approval_is_spent(
    fixture: &Fixture,
    app: &axum::Router,
    first_run_id: &str,
    second_run_id: &str,
    third_run_id: &str,
    plan_token: &str,
) {
    assert_resume_selector_is_ambiguous(app, &[first_run_id, second_run_id, third_run_id]).await;
    let marker_before_refusal = fixture.marker_lines();
    let ledger_before_refusal = fixture.ledger_lines();
    assert_eq!(marker_before_refusal.len(), 6, "completed run markers");
    assert_eq!(
        ledger_before_refusal.len(),
        6,
        "completed run ledger entries"
    );
    let (status, changed_catalog) = rest_submit(
        app,
        resume_request(MANIFEST_ID, Some(first_run_id), None, Some(plan_token)),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{changed_catalog}");
    assert_eq!(changed_catalog["code"], "plan_refused", "{changed_catalog}");
    let diagnostic = changed_catalog
        .to_string()
        .chars()
        .take(2_048)
        .collect::<String>();
    assert!(
        changed_catalog["error"]
            .as_str()
            .is_some_and(|error| error.contains("now spent")),
        "HTTP {status}, error envelope: {diagnostic}"
    );
    let (status, spent_token) = rest_submit(
        app,
        resume_request(MANIFEST_ID, Some(first_run_id), None, Some(plan_token)),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{spent_token}");
    assert_eq!(
        spent_token["code"], "plan_refused",
        "HTTP {status}, error envelope: {spent_token}"
    );
    assert!(
        spent_token["error"]
            .as_str()
            .is_some_and(|error| error.contains("unknown, already used, or revoked")),
        "HTTP {status}, error envelope: {spent_token}"
    );
    assert_eq!(fixture.marker_lines(), marker_before_refusal);
    assert_eq!(fixture.ledger_lines(), ledger_before_refusal);
    assert_resume_selector_is_ambiguous(app, &[first_run_id, second_run_id, third_run_id]).await;
}

#[tokio::test]
async fn resume_requires_a_stable_run_selector_when_manifest_has_multiple_runs() {
    let fixture = Fixture::new();
    let app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());
    let (first_run_id, second_run_id) = submit_two_independent_runs(&fixture, &app).await;
    assert_resume_selector_is_ambiguous(&app, &[first_run_id.as_str(), second_run_id.as_str()])
        .await;

    let (status, plan) = rest_submit(
        &app,
        resume_request(MANIFEST_ID, Some(&first_run_id), Some(true), None),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{plan}");
    assert_eq!(assert_run_id(&plan), first_run_id, "{plan}");
    let plan_token = plan["plan_token"]
        .as_str()
        .expect("selected resume plan token");
    let (status, changed_selector) = rest_submit(
        &app,
        resume_request(MANIFEST_ID, Some(&second_run_id), None, Some(plan_token)),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{changed_selector}");
    assert_eq!(
        changed_selector["code"], "plan_refused",
        "{changed_selector}"
    );

    let (status, catalog_plan) = rest_submit(
        &app,
        resume_request(MANIFEST_ID, Some(&first_run_id), Some(true), None),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{catalog_plan}");
    let catalog_plan_token = catalog_plan["plan_token"]
        .as_str()
        .expect("catalog-bound resume plan token");
    let (status, third) = rest_submit(&app, fixture.rest_request("independent-run-three")).await;
    assert_eq!(status, StatusCode::OK, "{third}");
    let third_run_id = assert_run_id(&third);
    assert_ne!(third_run_id, first_run_id);
    assert_ne!(third_run_id, second_run_id);
    assert_changed_catalog_approval_is_spent(
        &fixture,
        &app,
        &first_run_id,
        &second_run_id,
        third_run_id,
        catalog_plan_token,
    )
    .await;

    let request = Request::builder()
        .uri("/api/v1/resume")
        .method("POST")
        .header("Authorization", format!("Bearer {API_TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({
                "manifest_id": MANIFEST_ID,
                "run_id": first_run_id,
                "hosts": "target"
            })
            .to_string(),
        ))
        .expect("selected resume request");
    let (status, selected) = rest_submit(&app, request).await;
    assert_eq!(status, StatusCode::OK, "{selected}");
    assert_eq!(assert_run_id(&selected), first_run_id, "{selected}");

    assert_unknown_resume_run_is_not_found(&app).await;
}

#[tokio::test]
async fn a_name_only_resume_plan_confirms_with_its_resolved_run_id() {
    let fixture = Fixture::new();
    let app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());
    let (status, submitted) = rest_submit(&app, fixture.rest_request("name-only-resume")).await;
    assert_eq!(status, StatusCode::OK, "{submitted}");
    let submitted_run_id = assert_run_id(&submitted).to_owned();

    let (status, plan) =
        rest_submit(&app, resume_request(MANIFEST_ID, None, Some(true), None)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{plan}");
    assert_eq!(assert_run_id(&plan), submitted_run_id, "{plan}");
    let plan_token = plan["plan_token"].as_str().expect("resume plan token");

    let (status, resumed) = rest_submit(
        &app,
        resume_request(MANIFEST_ID, Some(&submitted_run_id), None, Some(plan_token)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{resumed}");
    assert_eq!(assert_run_id(&resumed), submitted_run_id, "{resumed}");
}

#[tokio::test]
async fn a_legacy_manifest_is_readable_but_cannot_authorize_resume_placement() {
    let fixture = Fixture::new();
    let host = fixture
        .deck
        .inventory()
        .hosts()
        .first()
        .expect("fixture host");
    spacedeck::jobs::JobClient::new(fixture.deck.transport())
        .store_manifest(host, MANIFEST_ID, &fixture.manifest)
        .await
        .expect("write legacy name-path manifest in private fixture state");

    let app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());
    let request = Request::builder()
        .uri("/api/v1/resume")
        .method("POST")
        .header("Authorization", format!("Bearer {API_TOKEN}"))
        .header("Content-Type", "application/json")
        .body(Body::from(
            serde_json::json!({"manifest_id": MANIFEST_ID, "hosts": "target"}).to_string(),
        ))
        .expect("legacy resume request");
    let (status, refused) = rest_submit(&app, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
    assert_eq!(
        refused["run_error"]["schema"], "spacedeck/run-error-v1",
        "{refused}"
    );
    assert_eq!(
        refused["run_error"]["kind"], "legacy_placement_refused",
        "{refused}"
    );
    assert!(fixture.marker_lines().is_empty(), "{refused}");
}

#[tokio::test]
async fn rest_and_mcp_gang_retry_share_one_durable_submission() {
    let fixture = Fixture::new();
    let manifest = fixture.gang_manifest();
    let app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());
    let token = "gang-rest-then-mcp-token";

    let (status, first) =
        rest_submit(&app, Fixture::rest_request_with_manifest(token, &manifest)).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_gang_placed(&first);

    let (status, rest_retry) =
        rest_submit(&app, Fixture::rest_request_with_manifest(token, &manifest)).await;
    assert_eq!(status, StatusCode::OK, "{rest_retry}");
    let rest_owner = assert_already_done(&rest_retry);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("MCP listener");
    let uri = format!("http://{}/mcp", listener.local_addr().expect("MCP address"));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let client = connect_mcp(&uri).await;
    let mcp_retry = mcp_submit(
        &client,
        Fixture::mcp_arguments_with_manifest(token, &manifest),
    )
    .await;
    let mcp_owner = assert_already_done(&mcp_retry);
    assert_eq!(mcp_owner, rest_owner);

    let rest_app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());
    assert_target_job_set(&fixture, &rest_app, GANG_MANIFEST_ID, &["gang"]).await;
    client.cancel().await.ok();
    server.abort();
    let _ = server.await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn rest_mcp_resource_managed_secret_projection() {
    if std::env::var_os("SPACEDECK_Z5_CHILD").is_none() {
        run_resource_projection_child();
        return;
    }
    let fixture = ResourceFixture::new();
    let app = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("MCP listener");
    let uri = format!("http://{}/mcp", listener.local_addr().expect("MCP address"));
    let server = ResourceServer {
        task: Some(tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        })),
    };
    let client = tokio::time::timeout(Duration::from_secs(5), connect_mcp(&uri))
        .await
        .expect("MCP handshake timeout");

    let listed = client.list_all_resources().await.expect("resource catalog");
    let listed_text = serde_json::to_string(&listed).expect("resource catalog JSON");
    assert_no_secret(&listed_text, "MCP resource catalog");
    for uri in [
        "spacedeck://schema",
        "spacedeck://fleet/status",
        "spacedeck://jobs",
    ] {
        assert!(
            listed.iter().any(|resource| resource.uri == uri),
            "{uri}: {listed:?}"
        );
    }
    let templates = client
        .list_resource_templates(None)
        .await
        .expect("resource templates");
    assert_eq!(
        templates.resource_templates[0].uri_template,
        "spacedeck://jobs/{id}/log"
    );
    assert_no_secret(
        &serde_json::to_string(&templates).expect("resource templates JSON"),
        "MCP resource templates",
    );
    let schema = client
        .read_resource(ReadResourceRequestParams::new("spacedeck://schema"))
        .await
        .expect("schema resource");
    assert_no_secret(
        &serde_json::to_string(&schema).expect("schema resource response JSON"),
        "MCP schema resource response",
    );
    let schema_text = resource_text(&schema.contents);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&schema_text).expect("schema JSON")["schema"],
        "spacedeck/v1"
    );
    assert_no_secret(&schema_text, "MCP schema resource");

    let token = "r26-resource-token";
    let app_for_plan = spacedeck_server::http::router(fixture.deck.clone(), API_TOKEN.to_owned());
    let (status, refused_run_id) = rest_submit(
        &app_for_plan,
        fixture.rest_submit_request("caller-chosen-run", None, None, Some(&"f".repeat(64))),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{refused_run_id}");
    assert_eq!(
        refused_run_id["run_error"]["kind"], "run_id_not_selectable",
        "{refused_run_id}"
    );
    let (status, plan) = rest_submit(
        &app_for_plan,
        fixture.rest_submit_request(token, Some(true), None, None),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{plan}");
    let planned_run_id = assert_run_id(&plan).to_owned();
    assert_no_secret(&plan.to_string(), "REST submit plan");
    let plan_token = plan["plan_token"].as_str().expect("plan token");
    let (status, plans) = rest_submit(
        &app_for_plan,
        Request::builder()
            .uri("/api/v1/plans")
            .method("GET")
            .header("Authorization", format!("Bearer {API_TOKEN}"))
            .body(Body::empty())
            .expect("plans request"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{plans}");
    assert!(
        plans["plans"]
            .as_array()
            .is_some_and(|entries| !entries.is_empty()),
        "{plans}"
    );
    assert_no_secret(&plans.to_string(), "REST public plans");

    let (status, submitted) = rest_submit(
        &app_for_plan,
        fixture.rest_submit_request(token, None, Some(plan_token), Some(&planned_run_id)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{submitted}");
    assert_eq!(
        submitted["manifest_id"], RESOURCE_MANIFEST_ID,
        "{submitted}"
    );
    assert_eq!(submitted["total"], 1, "{submitted}");
    assert_eq!(assert_run_id(&submitted), planned_run_id, "{submitted}");
    assert_eq!(
        submitted["finished"].as_array().map(Vec::len),
        Some(0),
        "{submitted}"
    );
    assert_eq!(
        submitted["running"].as_array().map(Vec::len),
        Some(1),
        "{submitted}"
    );
    assert_no_secret(&submitted.to_string(), "REST submit");
    let job_id = submitted["running"][0]["job_id"]
        .as_str()
        .expect("running job id")
        .to_owned();

    let active_deadline = Instant::now() + Duration::from_secs(15);
    let (rest_jobs, rest_detail, rest_logs) = loop {
        let (status, jobs) = rest_submit(
            &app_for_plan,
            Request::builder()
                .uri("/api/v1/jobs?hosts=target&all=true")
                .method("GET")
                .header("Authorization", format!("Bearer {API_TOKEN}"))
                .body(Body::empty())
                .expect("REST jobs request"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{jobs}");
        let (status, detail) = rest_submit(
            &app_for_plan,
            Request::builder()
                .uri(format!("/api/v1/jobs/{job_id}?hosts=target"))
                .method("GET")
                .header("Authorization", format!("Bearer {API_TOKEN}"))
                .body(Body::empty())
                .expect("REST detail request"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{detail}");
        let (status, logs) = rest_submit(
            &app_for_plan,
            Request::builder()
                .uri(format!(
                    "/api/v1/jobs/{job_id}/logs?hosts=target&max_bytes=1024"
                ))
                .method("GET")
                .header("Authorization", format!("Bearer {API_TOKEN}"))
                .body(Body::empty())
                .expect("REST logs request"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{logs}");
        if jobs["results"]
            .as_array()
            .is_some_and(|rows| rows.iter().any(|row| row["job_id"] == job_id))
            && logs["text"] == RESOURCE_STDOUT
        {
            break (jobs, detail, logs);
        }
        assert!(
            Instant::now() < active_deadline,
            "active REST observation timeout"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert_no_secret(&rest_jobs.to_string(), "REST jobs");
    assert_no_secret(&rest_detail.to_string(), "REST job detail");
    assert_no_secret(&rest_logs.to_string(), "REST job logs");
    assert_eq!(rest_detail["job_id"], job_id, "{rest_detail}");
    assert_eq!(rest_detail["host"], "target", "{rest_detail}");
    assert_eq!(rest_logs["text"], RESOURCE_STDOUT, "{rest_logs}");

    let jobs_resource = client
        .read_resource(ReadResourceRequestParams::new("spacedeck://jobs"))
        .await
        .expect("active jobs resource");
    assert_no_secret(
        &serde_json::to_string(&jobs_resource).expect("jobs resource response JSON"),
        "MCP jobs resource response",
    );
    let jobs_resource_text = resource_text(&jobs_resource.contents);
    let jobs_resource_body: serde_json::Value =
        serde_json::from_str(&jobs_resource_text).expect("jobs resource JSON");
    assert_no_secret(&jobs_resource_text, "MCP jobs resource");
    assert!(
        jobs_resource_body["active"].as_array().is_some_and(|rows| {
            rows.iter()
                .any(|row| row["job_id"] == job_id && row["host"] == "target")
        }),
        "{jobs_resource_body}"
    );
    let mcp_active = mcp_tool_json(
        &client,
        "job_status",
        serde_json::json!({"hosts": "target"}),
    )
    .await;
    assert_no_secret(&mcp_active.to_string(), "MCP active jobs");
    assert!(
        mcp_active["active"].as_array().is_some_and(|rows| {
            rows.iter()
                .any(|row| row["job_id"] == job_id && row["host"] == "target")
        }),
        "{mcp_active}"
    );
    assert_eq!(
        mcp_active["active"]
            .as_array()
            .and_then(|rows| rows.iter().find(|row| row["job_id"] == job_id))
            .and_then(|row| row["status"].as_str()),
        rest_jobs["results"]
            .as_array()
            .and_then(|rows| rows.iter().find(|row| row["job_id"] == job_id))
            .and_then(|row| row["status"].as_str()),
        "REST/MCP active status drift"
    );

    let mcp_detail = mcp_tool_json(
        &client,
        "job_status",
        serde_json::json!({"job_id": job_id, "hosts": "target"}),
    )
    .await;
    assert_no_secret(&mcp_detail.to_string(), "MCP job detail");
    assert_eq!(mcp_detail["job_id"], job_id, "{mcp_detail}");
    assert_eq!(mcp_detail["host"], rest_detail["host"], "{mcp_detail}");
    assert_eq!(mcp_detail["status"], rest_detail["status"], "{mcp_detail}");

    let mcp_logs = mcp_tool_json(
        &client,
        "job_logs",
        serde_json::json!({"job_id": job_id, "hosts": "target", "max_bytes": 1024}),
    )
    .await;
    assert_no_secret(&mcp_logs.to_string(), "MCP job logs");
    assert_eq!(mcp_logs["text"], rest_logs["text"], "{mcp_logs}");
    let mcp_log_resource = client
        .read_resource(ReadResourceRequestParams::new(
            spacedeck_server::resources::log_uri(&job_id),
        ))
        .await
        .expect("active job log resource");
    let mcp_log_resource_json =
        serde_json::to_string(&mcp_log_resource).expect("active job log resource JSON");
    assert_no_secret(
        &mcp_log_resource_json,
        "MCP active job log resource response",
    );
    assert_eq!(mcp_log_resource.contents.len(), 1);
    let ResourceContents::TextResourceContents {
        uri,
        mime_type,
        text,
        ..
    } = &mcp_log_resource.contents[0]
    else {
        panic!("active job log resource was not text")
    };
    assert_eq!(uri, &spacedeck_server::resources::log_uri(&job_id));
    assert_eq!(mime_type.as_deref(), Some("text/plain"));
    let mcp_log_resource_text = text.clone();
    assert_no_secret(&mcp_log_resource_text, "MCP active job log resource");
    assert_eq!(mcp_log_resource_text, RESOURCE_STDOUT);
    let (status, rest_stderr) = rest_submit(
        &app_for_plan,
        Request::builder()
            .uri(format!(
                "/api/v1/jobs/{job_id}/logs?hosts=target&max_bytes=1024&stderr=true"
            ))
            .method("GET")
            .header("Authorization", format!("Bearer {API_TOKEN}"))
            .body(Body::empty())
            .expect("REST stderr request"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{rest_stderr}");
    assert_no_secret(&rest_stderr.to_string(), "REST job stderr");
    assert_eq!(rest_stderr["text"], RESOURCE_STDERR, "{rest_stderr}");
    let mcp_stderr = mcp_tool_json(
        &client,
        "job_logs",
        serde_json::json!({
            "job_id": job_id,
            "hosts": "target",
            "max_bytes": 1024,
            "stderr": true
        }),
    )
    .await;
    assert_no_secret(&mcp_stderr.to_string(), "MCP job stderr");
    assert_eq!(mcp_stderr["text"], rest_stderr["text"], "{mcp_stderr}");

    fixture.release_and_wait();
    assert_eq!(
        std::fs::read_to_string(&fixture.receipt).expect("private receipt"),
        RESOURCE_SECRET
    );
    assert_private_mode(&fixture.receipt, 0o600);
    let terminal_deadline = Instant::now() + Duration::from_secs(15);
    let terminal_detail = loop {
        let (status, detail) = rest_submit(
            &app_for_plan,
            Request::builder()
                .uri(format!("/api/v1/jobs/{job_id}?hosts=target"))
                .method("GET")
                .header("Authorization", format!("Bearer {API_TOKEN}"))
                .body(Body::empty())
                .expect("terminal detail request"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{detail}");
        if detail["status"]
            .as_str()
            .is_some_and(|value| value.starts_with("exited:"))
        {
            break detail;
        }
        assert!(
            Instant::now() < terminal_deadline,
            "terminal observation timeout"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert_eq!(terminal_detail["status"], "exited:0", "{terminal_detail}");
    assert_no_secret(&terminal_detail.to_string(), "REST terminal detail");
    fixture.assert_polled_quiescent(&job_id).await;
    let ledger_manifest = fixture.ledger_manifest();
    let (status, ledger_submit) = rest_submit(
        &app_for_plan,
        ResourceFixture::rest_submit_manifest_request(
            &ledger_manifest,
            "r26-ledger-token",
            true,
            None,
            None,
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ledger_submit}");
    assert_no_secret(&ledger_submit.to_string(), "REST ledger observation submit");
    assert_eq!(ledger_submit["finished"].as_array().map(Vec::len), Some(1));
    let ledger_job_id = ledger_submit["finished"][0]["job_id"]
        .as_str()
        .expect("ledger observation job id")
        .to_owned();
    assert_eq!(
        std::fs::read_to_string(&fixture.ledger_receipt).expect("private ledger receipt"),
        RESOURCE_SECRET
    );
    assert_private_mode(&fixture.ledger_receipt, 0o600);
    let ledger_job_dir = fixture.state_root.join("jobs").join(&ledger_job_id);
    let ledger_env_path = ledger_job_dir.join("env");
    assert_private_mode(&ledger_job_dir, 0o700);
    assert_private_mode(&ledger_env_path, 0o600);
    let ledger_env_bytes = std::fs::read(&ledger_env_path).expect("ledger private env");
    assert!(
        ledger_env_bytes
            .windows(RESOURCE_SECRET_B64.len())
            .any(|window| window == RESOURCE_SECRET_B64.as_bytes())
    );
    for entry in walk_files(&ledger_job_dir) {
        if entry.file_name().is_some_and(|name| name == "env") {
            continue;
        }
        let bytes = std::fs::read(&entry).expect("ledger target command record");
        assert!(
            !bytes
                .windows(RESOURCE_SECRET.len())
                .any(|window| { window == RESOURCE_SECRET.as_bytes() })
        );
        assert!(
            !bytes
                .windows(RESOURCE_SECRET_B64.len())
                .any(|window| { window == RESOURCE_SECRET_B64.as_bytes() })
        );
    }

    let history_request = Request::builder()
        .uri("/api/v1/history?all_actors=true&plans=true")
        .method("GET")
        .header("Authorization", format!("Bearer {API_TOKEN}"))
        .body(Body::empty())
        .expect("history request");
    let (status, history) = rest_submit(&app_for_plan, history_request).await;
    assert_eq!(status, StatusCode::OK, "{history}");
    assert_no_secret(&history.to_string(), "REST history");
    assert!(
        history["records"]
            .as_array()
            .is_some_and(|records| records.iter().any(|record| record["action"] == "submit")),
        "REST history did not contain the submit record: {history}"
    );
    let (status, ledger) = rest_submit(
        &app_for_plan,
        Request::builder()
            .uri("/api/v1/ledger?days=1")
            .method("GET")
            .header("Authorization", format!("Bearer {API_TOKEN}"))
            .body(Body::empty())
            .expect("ledger request"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{ledger}");
    assert_no_secret(&ledger.to_string(), "REST ledger");
    assert!(
        ledger["jobs"].as_u64().is_some_and(|jobs| jobs > 0),
        "{ledger}"
    );
    assert!(
        ledger["totals"]
            .as_array()
            .is_some_and(|totals| !totals.is_empty()),
        "{ledger}"
    );
    let (status, public_plans) = rest_submit(
        &app_for_plan,
        Request::builder()
            .uri("/api/v1/plans")
            .method("GET")
            .header("Authorization", format!("Bearer {API_TOKEN}"))
            .body(Body::empty())
            .expect("final plans request"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{public_plans}");
    assert_no_secret(&public_plans.to_string(), "REST final plans");
    for (name, arguments) in [
        (
            "history",
            serde_json::json!({"plans": true, "all_actors": true}),
        ),
        ("ledger", serde_json::json!({"days": 1})),
        ("plans_list", serde_json::json!({})),
    ] {
        let body = mcp_tool_json(&client, name, arguments).await;
        assert_no_secret(&body.to_string(), &format!("MCP {name}"));
        if name == "history" {
            assert!(
                body["records"].as_array().is_some_and(|records| records
                    .iter()
                    .any(|record| record["action"] == "submit")),
                "MCP history did not contain the submit record: {body}"
            );
        }
        if name == "ledger" {
            assert!(body["jobs"].as_u64().is_some_and(|jobs| jobs > 0), "{body}");
            assert!(
                body["totals"]
                    .as_array()
                    .is_some_and(|totals| !totals.is_empty()),
                "{body}"
            );
        }
    }

    let audit = std::fs::read_to_string(fixture.root.join("audit.jsonl")).expect("injected audit");
    assert_no_secret(&audit, "injected audit");
    assert!(!audit.trim().is_empty(), "injected audit was empty");
    assert!(audit.contains("\"action\":\"submit\""), "{audit}");
    let usage = std::fs::read_to_string(fixture.root.join("usage.tsv")).expect("injected usage");
    assert_no_secret(&usage, "injected usage");
    assert!(!usage.trim().is_empty(), "injected usage was empty");
    let ledger_path = fixture.root.join("ledger.jsonl");
    let injected_ledger = std::fs::read_to_string(ledger_path).expect("injected ledger record");
    assert_no_secret(&injected_ledger, "injected ledger");
    assert!(
        !injected_ledger.trim().is_empty(),
        "injected ledger was empty"
    );
    assert!(
        injected_ledger.lines().any(|line| {
            serde_json::from_str::<serde_json::Value>(line)
                .ok()
                .is_some_and(|entry| {
                    entry["manifest"] == RESOURCE_LEDGER_MANIFEST_ID
                        && entry["job_id"] == ledger_job_id
                })
        }),
        "injected ledger did not contain the terminal job: {injected_ledger}"
    );
    let job_dir = fixture.state_root.join("jobs").join(&job_id);
    let manifest_catalog =
        fixture
            .state_root
            .join("runs")
            .join(spacedeck::jobs::run::run_manifest_directory_digest(
                RESOURCE_MANIFEST_ID,
            ));
    let run_dir = manifest_catalog.join(&planned_run_id);
    let manifest_path = run_dir.join("manifest.snapshot");
    let env_path = job_dir.join("env");
    assert_private_mode(&fixture.root, 0o700);
    assert_private_mode(&fixture.state_root, 0o700);
    assert_private_mode(&job_dir, 0o700);
    assert_private_mode(&manifest_catalog, 0o700);
    assert_private_mode(&run_dir, 0o700);
    assert_private_mode(&manifest_path, 0o600);
    assert_private_mode(&env_path, 0o600);
    let stored_manifest = std::fs::read_to_string(&manifest_path).expect("private stored manifest");
    assert!(stored_manifest.contains(RESOURCE_SECRET));
    let env_bytes = std::fs::read(&env_path).expect("private environment payload");
    assert!(
        env_bytes
            .windows(RESOURCE_SECRET_B64.len())
            .any(|window| window == RESOURCE_SECRET_B64.as_bytes())
    );
    for entry in walk_files(&job_dir) {
        if entry.file_name().is_some_and(|name| name == "env") {
            continue;
        }
        let bytes = std::fs::read(&entry).expect("target command record");
        assert!(
            !bytes
                .windows(RESOURCE_SECRET.len())
                .any(|window| window == RESOURCE_SECRET.as_bytes()),
            "raw secret in target command record {}",
            entry.display()
        );
        assert!(
            !bytes
                .windows(RESOURCE_SECRET_B64.len())
                .any(|window| window == RESOURCE_SECRET_B64.as_bytes()),
            "encoded secret in target command record {}",
            entry.display()
        );
    }
    fixture.assert_outer_sentinels();
    client.cancel().await.expect("MCP client close");
    server.stop().await;
    std::fs::write(
        std::env::var_os("SPACEDECK_Z5_CHILD_MARKER").unwrap(),
        b"resource-projection-assertions-passed\n",
    )
    .unwrap();
}

#[cfg(target_os = "linux")]
fn walk_files(root: &std::path::Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![root.to_owned()];
    while let Some(path) = pending.pop() {
        for entry in std::fs::read_dir(path).expect("target state directory") {
            let entry = entry.expect("target state entry");
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else {
                files.push(path);
            }
        }
    }
    files
}
