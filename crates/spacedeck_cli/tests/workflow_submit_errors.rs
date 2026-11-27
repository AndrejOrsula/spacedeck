//! Workflow submission errors after a real CLI approval has been spent.

#![cfg(all(unix, target_os = "linux"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use spacedeck::workflow;
use std::fs::Permissions;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{SystemTime, UNIX_EPOCH};
use std::{env, fs, process, thread};

struct Fixture {
    root: PathBuf,
    config: PathBuf,
    lease: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time is after the Unix epoch")
            .as_nanos();
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-workflow-submit-error-{}-{stamp}",
            process::id(),
        ));
        private_dir(&root);

        let dirs = [
            "home",
            "tmp",
            "config-home",
            "cache",
            "data",
            "runtime",
            "state",
            "config-dirs",
            "data-dirs",
            "target-state",
        ];
        for directory in dirs {
            private_dir(&root.join(directory));
        }

        let target_state = root.join("target-state");
        let config = root.join("config.toml");
        fs::write(
            &config,
            format!(
                "[hosts.local]\nlocal = true\nslots = 1\npath = \"/usr/bin:/bin\"\nstate_root = {:?}\n",
                target_state.to_string_lossy(),
            ),
        )
        .expect("write isolated local-host inventory");
        private_file(&config);

        let lease = root.join("lease.json");
        let context = workflow::Context {
            host: "local".to_owned(),
            state_base: Some(target_state.to_string_lossy().into_owned()),
            machine_id: local_machine_id(),
            boot_id: fs::read_to_string("/proc/sys/kernel/random/boot_id")
                .expect("read local boot identity")
                .trim()
                .to_owned(),
            lease_id: "workflow-fixture-lease".to_owned(),
            owner: "workflow-fixture-owner".to_owned(),
            operation_id: "workflow-fixture-operation".to_owned(),
            attempt_id: "workflow-fixture-attempt".to_owned(),
            source_digest: "a".repeat(64),
            parameters_digest: "b".repeat(64),
            generation: 1,
        };
        fs::write(&lease, serde_json::to_vec(&context).unwrap())
            .expect("write valid but stale workflow context");
        private_file(&lease);

        Self {
            root,
            config,
            lease,
        }
    }

    fn command(&self, plan_token: Option<&str>, payload: &str) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
        command
            .env_clear()
            .envs(spacedeck_test_support::coverage_profile())
            .env("HOME", self.root.join("home"))
            .env(
                "USER",
                env::var("USER").unwrap_or_else(|_| "fixture".into()),
            )
            .env(
                "LOGNAME",
                env::var("USER").unwrap_or_else(|_| "fixture".into()),
            )
            .env("LANG", "C.UTF-8")
            .env("LC_ALL", "C.UTF-8")
            .env("TMPDIR", self.root.join("tmp"))
            .env("PATH", "/usr/bin:/bin")
            .env("XDG_CONFIG_HOME", self.root.join("config-home"))
            .env("XDG_CACHE_HOME", self.root.join("cache"))
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("XDG_RUNTIME_DIR", self.root.join("runtime"))
            .env("XDG_STATE_HOME", self.root.join("state"))
            .env("XDG_CONFIG_DIRS", self.root.join("config-dirs"))
            .env("XDG_DATA_DIRS", self.root.join("data-dirs"))
            .env("SPACEDECK_CONFIG", &self.config)
            .args(["--json", "workflow", "submit", "--on", "local", "--lease"])
            .arg(&self.lease)
            .args(["--stage", "bootstrap"]);
        if let Some(token) = plan_token {
            command.args(["--plan-token", token]);
        } else {
            command.arg("--plan");
        }
        command
            .args(["--", "true", payload])
            .output()
            .expect("run CLI fixture")
    }

    fn mint_token(&self, payload: &str) -> String {
        let output = self.command(None, payload);
        assert_eq!(
            output.status.code(),
            Some(0),
            "planning failed\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        let plan: serde_json::Value =
            serde_json::from_slice(&output.stdout).expect("workflow plan is one JSON value");
        assert_eq!(plan["confirmation_required"], true, "{plan}");
        plan["plan_token"]
            .as_str()
            .expect("workflow plan token")
            .to_owned()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if thread::panicking() {
            eprintln!("retaining workflow submit fixture: {}", self.root.display());
            return;
        }
        fs::remove_dir_all(&self.root).expect("remove private workflow fixture");
        assert!(
            !self.root.exists(),
            "fixture root remains: {}",
            self.root.display()
        );
    }
}

fn private_dir(path: &Path) {
    fs::create_dir(path).expect("create private fixture directory");
    fs::set_permissions(path, Permissions::from_mode(0o700)).expect("restrict fixture directory");
}

fn private_file(path: &Path) {
    fs::set_permissions(path, Permissions::from_mode(0o600)).expect("restrict fixture file");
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
    let output = Command::new("uname")
        .arg("-n")
        .output()
        .expect("read local hostname identity");
    assert!(output.status.success(), "uname failed");
    String::from_utf8(output.stdout)
        .expect("uname output is UTF-8")
        .trim()
        .to_owned()
}

#[test]
fn oversized_workflow_launch_after_approval_is_internal_and_token_stays_spent() {
    let fixture = Fixture::new();
    // Fits in one Linux argv element but makes the eventual rendered launch
    // script exceed the launch renderer's 64 KiB ceiling.
    let payload = "x".repeat(80 * 1024);
    let token = fixture.mint_token(&payload);

    // JobClient probes the local target after approval, claims the private
    // workflow tenant lease, then rejects the rendered launch before spawn.
    let submitted = fixture.command(Some(&token), &payload);
    let retry = fixture.command(Some(&token), &payload);

    assert_eq!(
        submitted.status.code(),
        Some(3),
        "post-approval validation must be exit 3\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&submitted.stdout),
        String::from_utf8_lossy(&submitted.stderr),
    );
    let failure: serde_json::Value =
        serde_json::from_slice(&submitted.stdout).expect("submit failure is one JSON envelope");
    assert_eq!(failure["ok"], false, "{failure}");
    assert_eq!(failure["code"], "internal", "{failure}");
    assert!(
        failure["error"]
            .as_str()
            .is_some_and(|error| error.contains("rendered launch script")),
        "failure did not come from the oversized launch fixture: {failure}"
    );

    assert_eq!(retry.status.code(), Some(2), "{retry:?}");
    let refused: serde_json::Value =
        serde_json::from_slice(&retry.stdout).expect("spent-token refusal is one JSON envelope");
    assert_eq!(refused["ok"], false, "{refused}");
    assert!(
        refused["error"]
            .as_str()
            .is_some_and(|error| error.contains("already used")),
        "approval token was not reported spent: {refused}"
    );
}

impl Fixture {
    /// `workflow copy` of `source` into `destination` under the fixture's
    /// lease, planned or spending `plan_token`.
    fn copy(&self, plan_token: Option<&str>, source: &Path, destination: &str) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
        command
            .env_clear()
            .envs(spacedeck_test_support::coverage_profile())
            .env("HOME", self.root.join("home"))
            .env(
                "USER",
                env::var("USER").unwrap_or_else(|_| "fixture".into()),
            )
            .env("LANG", "C.UTF-8")
            .env("LC_ALL", "C.UTF-8")
            .env("TMPDIR", self.root.join("tmp"))
            .env("PATH", "/usr/bin:/bin")
            .env("XDG_CONFIG_HOME", self.root.join("config-home"))
            .env("XDG_CACHE_HOME", self.root.join("cache"))
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("XDG_RUNTIME_DIR", self.root.join("runtime"))
            .env("XDG_STATE_HOME", self.root.join("state"))
            .env("XDG_CONFIG_DIRS", self.root.join("config-dirs"))
            .env("XDG_DATA_DIRS", self.root.join("data-dirs"))
            .env("SPACEDECK_CONFIG", &self.config)
            .args(["--json", "workflow", "copy", "--on", "local", "--lease"])
            .arg(&self.lease)
            .args(["--stage", "bootstrap", "--source"])
            .arg(source)
            .args(["--destination", destination]);
        match plan_token {
            Some(token) => command.args(["--plan-token", token]),
            None => command.arg("--plan"),
        };
        command.output().expect("run CLI fixture")
    }

    fn submit_with_stage(&self, stage: &str) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
        command
            .env_clear()
            .envs(spacedeck_test_support::coverage_profile())
            .env("HOME", self.root.join("home"))
            .env("USER", "fixture")
            .env("LANG", "C.UTF-8")
            .env("LC_ALL", "C.UTF-8")
            .env("TMPDIR", self.root.join("tmp"))
            .env("PATH", "/usr/bin:/bin")
            .env("XDG_CONFIG_HOME", self.root.join("config-home"))
            .env("XDG_CACHE_HOME", self.root.join("cache"))
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("XDG_RUNTIME_DIR", self.root.join("runtime"))
            .env("XDG_STATE_HOME", self.root.join("state"))
            .env("XDG_CONFIG_DIRS", self.root.join("config-dirs"))
            .env("XDG_DATA_DIRS", self.root.join("data-dirs"))
            .env("SPACEDECK_CONFIG", &self.config)
            .args(["--json", "workflow", "submit", "--on", "local", "--lease"])
            .arg(&self.lease)
            .args(["--stage", stage, "--plan", "--", "true"]);
        command.output().expect("run CLI fixture")
    }

    fn acquire(&self, request: &Path, token: Option<&str>) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
        command
            .env_clear()
            .envs(spacedeck_test_support::coverage_profile())
            .env("HOME", self.root.join("home"))
            .env("USER", "fixture")
            .env("LANG", "C.UTF-8")
            .env("LC_ALL", "C.UTF-8")
            .env("TMPDIR", self.root.join("tmp"))
            .env("PATH", "/usr/bin:/bin")
            .env("XDG_CONFIG_HOME", self.root.join("config-home"))
            .env("XDG_CACHE_HOME", self.root.join("cache"))
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("XDG_RUNTIME_DIR", self.root.join("runtime"))
            .env("XDG_STATE_HOME", self.root.join("state"))
            .env("XDG_CONFIG_DIRS", self.root.join("config-dirs"))
            .env("XDG_DATA_DIRS", self.root.join("data-dirs"))
            .env("SPACEDECK_CONFIG", &self.config)
            .args([
                "--json",
                "workflow",
                "acquire",
                "--on",
                "local",
                "--request",
            ])
            .arg(request);
        if let Some(token) = token {
            command.args(["--plan-token", token]);
        } else {
            command.arg("--plan");
        }
        command.output().expect("run CLI fixture")
    }

    fn submit_workflow(&self, lease: &Path, token: Option<&str>) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
        command
            .env_clear()
            .envs(spacedeck_test_support::coverage_profile())
            .env("HOME", self.root.join("home"))
            .env("USER", "fixture")
            .env("LANG", "C.UTF-8")
            .env("LC_ALL", "C.UTF-8")
            .env("TMPDIR", self.root.join("tmp"))
            .env("PATH", "/usr/bin:/bin")
            .env("XDG_CONFIG_HOME", self.root.join("config-home"))
            .env("XDG_CACHE_HOME", self.root.join("cache"))
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("XDG_RUNTIME_DIR", self.root.join("runtime"))
            .env("XDG_STATE_HOME", self.root.join("state"))
            .env("XDG_CONFIG_DIRS", self.root.join("config-dirs"))
            .env("XDG_DATA_DIRS", self.root.join("data-dirs"))
            .env("SPACEDECK_CONFIG", &self.config)
            .args(["--json", "workflow", "submit", "--on", "local", "--lease"])
            .arg(lease)
            .args(["--stage", "emit"]);
        if let Some(token) = token {
            command.args(["--plan-token", token]);
        } else {
            command.arg("--plan");
        }
        command
            .args(["--", "true"])
            .output()
            .expect("run CLI fixture")
    }
}

#[test]
fn an_approved_workflow_copy_under_a_stale_lease_fails_after_its_transfer_starts() {
    let fixture = Fixture::new();
    let source = fixture.root.join("snapshot");
    private_dir(&source);
    fs::write(source.join("payload.txt"), b"payload\n").expect("write snapshot payload");

    let planned = fixture.copy(None, &source, "inputs");
    assert_eq!(planned.status.code(), Some(0), "{planned:?}");
    let plan: serde_json::Value =
        serde_json::from_slice(&planned.stdout).expect("workflow copy plan is one JSON value");
    let token = plan["plan_token"]
        .as_str()
        .expect("workflow copy plan token");

    let copied = fixture.copy(Some(token), &source, "inputs");
    assert_eq!(copied.status.code(), Some(3), "{copied:?}");
    let body: serde_json::Value =
        serde_json::from_slice(&copied.stdout).expect("workflow copy answer is one JSON value");
    assert_eq!(body["ok"], false, "{body}");
    assert_eq!(body["command"], "workflow copy", "{body}");
    assert_eq!(body["host"], "local", "{body}");
    assert_eq!(body["status"], "failed", "{body}");
    assert_ne!(body["exit"], 0, "{body}");
    assert_eq!(
        body["workflow"]["lease_id"], "workflow-fixture-lease",
        "{body}"
    );
}

#[test]
fn workflow_copy_refuses_an_empty_destination_before_planning() {
    let fixture = Fixture::new();
    let source = fixture.root.join("snapshot");
    private_dir(&source);

    let output = fixture.copy(None, &source, "");
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let body: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("copy refusal is one JSON envelope");
    assert_eq!(body["ok"], false, "{body}");
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|error| error.contains("destination must be non-empty")),
        "{body}"
    );
    assert!(body.get("plan_token").is_none(), "{body}");
}

#[test]
fn workflow_copy_approval_is_bound_to_its_destination() {
    let fixture = Fixture::new();
    let source = fixture.root.join("snapshot");
    private_dir(&source);

    let planned = fixture.copy(None, &source, "inputs");
    assert_eq!(planned.status.code(), Some(0), "{planned:?}");
    let plan: serde_json::Value =
        serde_json::from_slice(&planned.stdout).expect("copy plan is one JSON value");
    let token = plan["plan_token"].as_str().expect("copy plan token");

    let changed = fixture.copy(Some(token), &source, "other-inputs");
    assert_eq!(changed.status.code(), Some(2), "{changed:?}");
    let refusal: serde_json::Value =
        serde_json::from_slice(&changed.stdout).expect("copy refusal is one JSON envelope");
    assert_eq!(refusal["ok"], false, "{refusal}");
    assert!(
        refusal["error"]
            .as_str()
            .is_some_and(|error| error.contains("created for a different workflow copy")),
        "{refusal}"
    );
}

#[test]
fn failed_workflow_copy_audit_redacts_lease_and_source_paths() {
    let fixture = Fixture::new();
    let source = fixture.root.join("snapshot");
    private_dir(&source);
    fs::write(source.join("payload.txt"), b"payload\n").expect("write snapshot payload");

    let planned = fixture.copy(None, &source, "inputs");
    assert_eq!(planned.status.code(), Some(0), "{planned:?}");
    let plan: serde_json::Value =
        serde_json::from_slice(&planned.stdout).expect("copy plan is one JSON value");
    let token = plan["plan_token"].as_str().expect("copy plan token");
    let copied = fixture.copy(Some(token), &source, "inputs");
    assert_eq!(copied.status.code(), Some(3), "{copied:?}");

    let audit = fs::read_to_string(fixture.root.join("state/spacedeck/audit.jsonl"))
        .expect("copy outcome audit");
    assert!(audit.contains("<public-context>"), "{audit}");
    assert!(audit.contains("<snapshot>"), "{audit}");
    assert!(
        !audit.contains(source.to_str().expect("UTF-8 fixture path")),
        "{audit}"
    );
    assert!(
        !audit.contains(fixture.lease.to_str().expect("UTF-8 fixture path")),
        "{audit}"
    );
    let redacted = serde_json::json!([
        "--lease",
        "<public-context>",
        "--stage",
        "bootstrap",
        "--source",
        "<snapshot>",
        "--destination",
        "inputs",
    ]);
    let records: Vec<serde_json::Value> = audit
        .lines()
        .map(|line| serde_json::from_str(line).expect("audit record"))
        .filter(|record: &serde_json::Value| record["action"] == "workflow copy")
        .collect();
    assert!(records.len() >= 2, "plan and outcome records: {audit}");
    for record in &records {
        assert_eq!(record["argv"], redacted, "{record}");
    }
}

#[test]
fn workflow_copy_approval_is_bound_to_its_source_snapshot() {
    let fixture = Fixture::new();
    let source = fixture.root.join("snapshot");
    private_dir(&source);
    let other = fixture.root.join("other-snapshot");
    private_dir(&other);

    let planned = fixture.copy(None, &source, "inputs");
    assert_eq!(planned.status.code(), Some(0), "{planned:?}");
    let plan: serde_json::Value =
        serde_json::from_slice(&planned.stdout).expect("copy plan is one JSON value");
    let token = plan["plan_token"].as_str().expect("copy plan token");

    let changed = fixture.copy(Some(token), &other, "inputs");
    assert_eq!(changed.status.code(), Some(2), "{changed:?}");
    let refusal: serde_json::Value =
        serde_json::from_slice(&changed.stdout).expect("copy refusal is one JSON envelope");
    assert_eq!(refusal["code"], "plan_refused", "{refusal}");
    assert!(
        refusal["error"]
            .as_str()
            .is_some_and(|error| error.contains("created for a different workflow copy")),
        "{refusal}"
    );
}

#[test]
fn workflow_submit_refuses_an_invalid_stage_before_planning() {
    let fixture = Fixture::new();
    let output = fixture.submit_with_stage("../escape");
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let body: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("submit refusal is one JSON envelope");
    assert_eq!(body["ok"], false, "{body}");
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|error| error.contains("stage")),
        "{body}"
    );
    assert!(body.get("plan_token").is_none(), "{body}");
}

#[test]
fn workflow_acquire_refuses_a_request_from_another_boot() {
    let fixture = Fixture::new();
    let request = fixture.root.join("acquire.json");
    let machine_id = local_machine_id();
    let boot_id = fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .expect("read boot id")
        .trim()
        .to_owned();
    for (request_machine, request_boot) in [
        (machine_id.clone(), "another-boot".to_owned()),
        ("another-machine".to_owned(), boot_id),
    ] {
        let request_value = serde_json::json!({
            "machine_id": request_machine,
            "boot_id": request_boot,
            "owner": "owner",
            "operation_id": "operation",
            "attempt_id": "attempt",
            "source_digest": "a".repeat(64),
            "parameters_digest": "b".repeat(64),
            "token_digest": "c".repeat(64),
            "ttl_seconds": 300,
        });
        fs::write(&request, serde_json::to_vec(&request_value).unwrap())
            .expect("write acquire request");
        private_file(&request);

        let output = fixture.acquire(&request, None);
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let body: serde_json::Value =
            serde_json::from_slice(&output.stdout).expect("acquire refusal is one JSON envelope");
        assert!(
            body["error"]
                .as_str()
                .is_some_and(|error| error.contains("machine or boot identity differs")),
            "{body}"
        );
        assert!(body.get("plan_token").is_none(), "{body}");
    }
}

#[test]
fn workflow_submit_reports_success_in_json_after_a_valid_acquisition() {
    let fixture = Fixture::new();
    let request = fixture.root.join("acquire-success.json");
    let request_value = serde_json::json!({
        "machine_id": local_machine_id(),
        "boot_id": fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .expect("read boot id")
            .trim(),
        "owner": "success-owner",
        "operation_id": "success-operation",
        "attempt_id": "success-attempt",
        "source_digest": "a".repeat(64),
        "parameters_digest": "b".repeat(64),
        "token_digest": "c".repeat(64),
        "ttl_seconds": 300,
    });
    fs::write(&request, serde_json::to_vec(&request_value).unwrap())
        .expect("write acquire request");
    private_file(&request);

    let planned = fixture.acquire(&request, None);
    assert_eq!(planned.status.code(), Some(0), "{planned:?}");
    let plan: serde_json::Value = serde_json::from_slice(&planned.stdout).unwrap();
    let token = plan["plan_token"].as_str().expect("acquire token");
    let acquired = fixture.acquire(&request, Some(token));
    assert_eq!(acquired.status.code(), Some(0), "{acquired:?}");
    let acquired: serde_json::Value = serde_json::from_slice(&acquired.stdout).unwrap();
    let lease = acquired["workflow"]["lease"].clone();
    let lease_path = fixture.root.join("lease-acquired.json");
    fs::write(&lease_path, serde_json::to_vec(&lease).unwrap()).expect("write public lease");
    private_file(&lease_path);

    let planned = fixture.submit_workflow(&lease_path, None);
    assert_eq!(planned.status.code(), Some(0), "{planned:?}");
    let plan: serde_json::Value = serde_json::from_slice(&planned.stdout).unwrap();
    let token = plan["plan_token"]
        .as_str()
        .unwrap_or_else(|| panic!("submit token: {plan}"));
    let submitted = fixture.submit_workflow(&lease_path, Some(token));
    assert_eq!(submitted.status.code(), Some(0), "{submitted:?}");
    let body: serde_json::Value = serde_json::from_slice(&submitted.stdout).unwrap();
    assert_eq!(body["command"], "workflow submit", "{body}");
    assert_eq!(body["ok"], true, "{body}");
    assert_eq!(body["external_work"], false, "{body}");
    assert!(
        body["workflow"]["lease_id"]
            .as_str()
            .is_some_and(|lease_id| !lease_id.is_empty()),
        "{body}"
    );
}
