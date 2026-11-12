//! Workflow submission errors after a real CLI approval has been spent.

#![cfg(all(unix, target_os = "linux"))]
#![allow(clippy::expect_used, clippy::panic, clippy::unwrap_used)]

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{SystemTime, UNIX_EPOCH};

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
            std::process::id(),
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
        std::fs::write(
            &config,
            format!(
                "[hosts.local]\nlocal = true\nslots = 1\npath = \"/usr/bin:/bin\"\nstate_root = {:?}\n",
                target_state.to_string_lossy(),
            ),
        )
        .expect("write isolated local-host inventory");
        private_file(&config);

        let lease = root.join("lease.json");
        let context = spacedeck::workflow::Context {
            host: "local".to_owned(),
            state_base: Some(target_state.to_string_lossy().into_owned()),
            machine_id: local_machine_id(),
            boot_id: std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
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
        std::fs::write(&lease, serde_json::to_vec(&context).unwrap())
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
                std::env::var("USER").unwrap_or_else(|_| "fixture".into()),
            )
            .env(
                "LOGNAME",
                std::env::var("USER").unwrap_or_else(|_| "fixture".into()),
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
        if std::thread::panicking() {
            eprintln!("retaining workflow submit fixture: {}", self.root.display());
            return;
        }
        std::fs::remove_dir_all(&self.root).expect("remove private workflow fixture");
        assert!(
            !self.root.exists(),
            "fixture root remains: {}",
            self.root.display()
        );
    }
}

fn private_dir(path: &Path) {
    std::fs::create_dir(path).expect("create private fixture directory");
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
        .expect("restrict fixture directory");
}

fn private_file(path: &Path) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .expect("restrict fixture file");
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

    // JobClient probes the local target after the gate, claims the private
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
