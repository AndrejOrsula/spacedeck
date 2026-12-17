//! Approval roundtrips through the actual MCP and CLI processes.
//!
//! A held local listener never speaks SSH. An accepted approval reaches a
//! bounded handshake failure; no payload can execute and no fleet is contacted.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::fmt::Write as _;
use std::fs::Permissions;
use std::io::{ErrorKind, Write as _};
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt as _;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::time::SystemTime;
use std::{fs, process, thread, time};

struct Fixture {
    root: PathBuf,
    listeners: Vec<TcpListener>,
}

/// Match the capability probe's machine identity source order for local authority.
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
        .expect("run uname for local fixture machine identity");
    assert!(
        output.status.success(),
        "uname failed for local fixture identity"
    );
    let machine_id = String::from_utf8(output.stdout)
        .expect("uname returned non-UTF-8 local fixture identity")
        .trim()
        .to_owned();
    assert!(
        !machine_id.is_empty(),
        "local fixture machine identity is empty"
    );
    machine_id
}

impl Fixture {
    fn new(name: &str) -> Self {
        Self::new_with_hosts(name, "[hosts.node]\naddr = \"approval-fixture\"\n")
    }

    fn wide(name: &str) -> Self {
        Self::new_with_aliases(
            name,
            &[
                "approval-fixture-1",
                "approval-fixture-2",
                "approval-fixture-3",
            ],
            "[hosts.wide1]\naddr = \"approval-fixture-1\"\n\n[hosts.wide2]\naddr = \"approval-fixture-2\"\n\n[hosts.wide3]\naddr = \"approval-fixture-3\"\n",
        )
    }

    fn new_with_hosts(name: &str, hosts: &str) -> Self {
        Self::new_with_aliases(name, &["approval-fixture"], hosts)
    }

    fn new_with_aliases(name: &str, aliases: &[&str], hosts: &str) -> Self {
        let root = spacedeck_test_support::scratch_root().join(format!(
            "spacedeck-approval-roundtrip-{}-{name}",
            process::id()
        ));
        fs::create_dir(&root).unwrap();
        fs::set_permissions(&root, Permissions::from_mode(0o700)).unwrap();
        for directory in [
            "tmp",
            "config",
            "cache",
            "data",
            "runtime",
            "state",
            "config-dirs",
            "data-dirs",
        ] {
            let path = root.join(directory);
            fs::create_dir(&path).unwrap();
            fs::set_permissions(&path, Permissions::from_mode(0o700)).unwrap();
        }
        fs::create_dir(root.join(".ssh")).unwrap();
        let mut listeners = Vec::with_capacity(aliases.len());
        let mut ssh_config = String::new();
        for alias in aliases {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            listener.set_nonblocking(true).unwrap();
            writeln!(
                ssh_config,
                "Host {alias}\n  HostName 127.0.0.1\n  Port {port}"
            )
            .unwrap();
            listeners.push(listener);
        }
        fs::write(root.join(".ssh/config"), ssh_config).unwrap();
        fs::write(
            root.join("config.toml"),
            format!(
                r#"[defaults]
user = "fixture"
connect_timeout = "20ms"
handshake_timeout = "20ms"
command_timeout = "50ms"
{}"#,
                // A host entry can name a path under the fixture root.
                hosts.replace("@ROOT@", &root.display().to_string()),
            ),
        )
        .unwrap();
        Self { root, listeners }
    }

    fn pending_connections(&self) -> usize {
        let mut count = 0;
        for listener in &self.listeners {
            loop {
                match listener.accept() {
                    Ok((stream, _)) => {
                        drop(stream);
                        count += 1;
                    }
                    Err(error) if error.kind() == ErrorKind::WouldBlock => break,
                    Err(error) => panic!("could not inspect fixture listener: {error}"),
                }
            }
        }
        count
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spacedeck"));
        command
            .env("HOME", &self.root)
            .env("TMPDIR", self.root.join("tmp"))
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("XDG_CACHE_HOME", self.root.join("cache"))
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("XDG_RUNTIME_DIR", self.root.join("runtime"))
            .env("XDG_STATE_HOME", self.root.join("state"))
            .env("XDG_CONFIG_DIRS", self.root.join("config-dirs"))
            .env("XDG_DATA_DIRS", self.root.join("data-dirs"))
            .env("SPACEDECK_CONFIG", self.root.join("config.toml"));
        command
    }

    fn mint(&self, script: Option<&str>) -> String {
        let mut arguments = serde_json::json!({"hosts": "node", "plan": true});
        if let Some(script) = script {
            arguments["script"] = script.into();
        } else {
            arguments["command"] = serde_json::json!(["true"]);
        }
        self.mint_arguments(arguments)
    }

    fn mint_arguments(&self, arguments: serde_json::Value) -> String {
        Self::plan_token(&self.call_tool("run", arguments, &[]))
    }

    fn mint_hosts(&self, hosts: &str) -> String {
        self.mint_arguments(serde_json::json!({
            "hosts": hosts,
            "plan": true,
            "command": ["true"],
        }))
    }

    fn call_tool(
        &self,
        tool: &str,
        arguments: serde_json::Value,
        environment: &[(&str, &str)],
    ) -> serde_json::Value {
        let mut child = self
            .command()
            .envs(environment.iter().copied())
            .args(["mcp", "--stdio"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        {
            let mut input = child.stdin.take().unwrap();
            let mut params = serde_json::json!({"name": tool});
            params["arguments"] = arguments;
            for request in [
                serde_json::json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
                    "protocolVersion":"2025-06-18","capabilities":{},
                    "clientInfo":{"name":"approval-roundtrip","version":"0"}
                }}),
                serde_json::json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
                serde_json::json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":params}),
            ] {
                writeln!(input, "{request}").unwrap();
            }
        }
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let response: serde_json::Value = String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .find(|response| response["id"] == 2)
            .expect("MCP must answer the run planning request");
        response
    }

    fn plan(response: &serde_json::Value) -> serde_json::Value {
        let text = response["result"]["content"][0]["text"].as_str().unwrap_or_else(|| {
            let response_keys = response
                .as_object()
                .map(|object| object.keys().collect::<Vec<_>>());
            let result_keys = response["result"]
                .as_object()
                .map(|object| object.keys().collect::<Vec<_>>());
            let error = &response["error"];
            let error_code = error["code"].as_i64();
            let public_data_code = error["data"]["code"].as_str();
            let error_keys = error
                .as_object()
                .map(|object| object.keys().collect::<Vec<_>>());
            panic!(
                "MCP plan response lacked text content (response keys: {response_keys:?}, result keys: {result_keys:?}, JSON-RPC error code: {error_code:?}, public data.code: {public_data_code:?}, error keys: {error_keys:?})"
            );
        });
        let plan: serde_json::Value = serde_json::from_str(text).unwrap();
        assert_eq!(plan["confirmation_required"], true, "{plan}");
        plan
    }

    fn plan_token(response: &serde_json::Value) -> String {
        let plan = Self::plan(response);
        plan["plan_token"].as_str().unwrap().to_owned()
    }

    fn confirm(&self, token: &str, options: &[&str], script: Option<&str>) -> Output {
        self.confirm_with_env(token, options, script, &[])
    }

    fn confirm_with_env(
        &self,
        token: &str,
        options: &[&str],
        script: Option<&str>,
        environment: &[(&str, &str)],
    ) -> Output {
        self.confirm_with_env_on(token, "node", options, script, environment)
    }

    fn confirm_on(&self, token: &str, on: &str, options: &[&str]) -> Output {
        self.confirm_with_env_on(token, on, options, None, &[])
    }

    fn confirm_with_env_on(
        &self,
        token: &str,
        on: &str,
        options: &[&str],
        script: Option<&str>,
        environment: &[(&str, &str)],
    ) -> Output {
        let mut command = self.command();
        command.envs(environment.iter().copied());
        command.args(["--json", "run", "--on", on, "--plan-token", token]);
        command.args(options);
        if script.is_some() {
            command.args(["--script", "-"]);
        } else {
            command.args(["--", "true"]);
        }
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        if let Some(script) = script {
            child
                .stdin
                .take()
                .unwrap()
                .write_all(script.as_bytes())
                .unwrap();
        }
        child.wait_with_output().unwrap()
    }

    fn expire_plan(&self, token: &str) {
        let path = self
            .root
            .join("state/spacedeck/plans")
            .join(format!("{token}.json"));
        let mut stored: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        stored["expires_at"] = 0.into();
        fs::write(path, serde_json::to_vec(&stored).unwrap()).unwrap();
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if thread::panicking() {
            eprintln!(
                "retaining failed approval fixture root: {}",
                self.root.display()
            );
            return;
        }
        fs::remove_dir_all(&self.root).unwrap();
        assert!(
            !self.root.exists(),
            "fixture root remains: {}",
            self.root.display()
        );
    }
}

#[test]
fn mcp_run_approval_is_consumed_by_the_cli_with_independent_default_nonces() {
    let fixture = Fixture::new("command");
    let token = fixture.mint(None);
    let output = fixture.confirm(&token, &[], None);
    assert_eq!(
        output.status.code(),
        Some(3),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let retry = fixture.confirm(&token, &[], None);
    assert_eq!(retry.status.code(), Some(2));
}

#[test]
fn mcp_inline_script_approval_accepts_the_same_cli_stdin_body() {
    let fixture = Fixture::new("stdin");
    let script = "printf approved\n";
    let token = fixture.mint(Some(script));
    let output = fixture.confirm(&token, &[], Some(script));
    assert_eq!(
        output.status.code(),
        Some(3),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
}

#[test]
fn cli_revoke_does_not_persist_the_plan_token_in_audit_or_history() {
    let fixture = Fixture::new("revoke-audit");
    let token = fixture.mint(None);

    let mut revoke = fixture.command();
    revoke.args(["plans", "revoke", token.as_str()]);
    let output = revoke.output().unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).trim(),
        format!("revoked {token}")
    );

    let audit_path = fixture.root.join("state/spacedeck/audit.jsonl");
    let audit = fs::read_to_string(&audit_path).unwrap();
    assert!(
        !audit.contains(&token),
        "token leaked into {audit_path:?}: {audit}"
    );
    let revoke_record = audit
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|record| record["action"] == "plans revoke")
        .expect("CLI revoke must be audited");
    assert_eq!(revoke_record["argv"], serde_json::json!(["revoke"]));

    let mut history = fixture.command();
    history.args(["--json", "history", "--all-actors", "--plans"]);
    let output = history.output().unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!body.to_string().contains(&token));
    let history_record = body["records"]
        .as_array()
        .unwrap()
        .iter()
        .find(|record| record["action"] == "plans revoke")
        .expect("history must include CLI revoke");
    assert_eq!(history_record["argv"], serde_json::json!(["revoke"]));
}

#[test]
fn changed_effective_cli_options_cannot_spend_an_mcp_run_approval() {
    let fixture = Fixture::new("options");
    for options in [&["--timeout", "60ms"][..], &["--cwd", "/different"][..]] {
        let token = fixture.mint(None);
        let output = fixture.confirm(&token, options, None);
        assert_eq!(
            output.status.code(),
            Some(2),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(value["ok"], false);
        assert!(value["error"].as_str().unwrap().contains("plan"), "{value}");
    }
}

#[test]
fn changing_the_resolved_ssh_target_invalidates_an_mcp_approval() {
    let fixture = Fixture::new("destination");
    let token = fixture.mint(None);
    let path = fixture.root.join(".ssh/config");
    let config = fs::read_to_string(&path).unwrap();
    fs::write(&path, config.replace("127.0.0.1", "127.0.0.2")).unwrap();
    let output = fixture.confirm(&token, &[], None);
    assert_eq!(output.status.code(), Some(2));
}

#[test]
fn changing_cli_stdin_cannot_reuse_an_inline_script_approval() {
    let fixture = Fixture::new("changed-stdin");
    let token = fixture.mint(Some("printf approved\n"));
    let output = fixture.confirm(&token, &[], Some("printf changed\n"));
    assert_eq!(output.status.code(), Some(2));
}

#[test]
fn mcp_explicit_environment_and_cwd_match_the_cli_native_context() {
    let fixture = Fixture::new("private-context");
    let secret = "synthetic-private-context\n\n";
    let token = fixture.mint_arguments(serde_json::json!({
        "hosts": "node", "plan": true, "command": ["true"],
        "cwd": "/tmp", "env": {"APPROVAL_SECRET": secret},
    }));
    let output = fixture.confirm_with_env(
        &token,
        &["--cwd", "/tmp", "--env", "APPROVAL_SECRET"],
        None,
        &[("APPROVAL_SECRET", secret)],
    );
    assert_eq!(
        output.status.code(),
        Some(3),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(!String::from_utf8_lossy(&output.stdout).contains("synthetic-private-context"));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("synthetic-private-context"));
}

#[test]
fn changed_native_environment_cannot_reuse_an_explicit_mcp_context_approval() {
    let fixture = Fixture::new("changed-private-context");
    let token = fixture.mint_arguments(serde_json::json!({
        "hosts": "node", "plan": true, "command": ["true"],
        "env": {"APPROVAL_SECRET": "synthetic-approved-context"},
    }));
    let output = fixture.confirm_with_env(
        &token,
        &["--env", "APPROVAL_SECRET"],
        None,
        &[("APPROVAL_SECRET", "synthetic-changed-context")],
    );
    assert_eq!(output.status.code(), Some(2));
    assert!(!String::from_utf8_lossy(&output.stdout).contains("synthetic-changed-context"));
}

#[test]
fn changed_server_passthrough_values_invalidate_a_submit_approval_after_restart() {
    let fixture = Fixture::new("passthrough-restart");
    let state_root = fixture.root.join("target-state");
    fs::create_dir(&state_root).unwrap();
    fs::set_permissions(&state_root, Permissions::from_mode(0o700)).unwrap();
    let config_path = fixture.root.join("config.toml");
    let config = fs::read_to_string(&config_path).unwrap();
    let machine_id = local_machine_id();
    fs::write(
        config_path,
        format!(
            "{}\n[token_authority]\nlocator = \"node\"\nmachine_id = {machine_id:?}\nnamespace = \"fixture\"\n",
            config
                .replace(
                    "[defaults]\n",
                    "[defaults]\nenv_passthrough = [\"SPACEDECK_APPROVAL_PASSTHROUGH\"]\n",
                )
                .replace(
                    "[hosts.node]\naddr = \"approval-fixture\"\n",
                    &format!(
                        "[hosts.node]\nlocal = true\nstate_root = {:?}\n",
                        state_root.to_string_lossy()
                    ),
                ),
        ),
    )
    .unwrap();
    let mut arguments = serde_json::json!({
        "manifest": "[manifest]\nname = \"approval-env\"\non = \"node\"\n[job]\ncommand = [\"true\"]\n",
        "idempotency_token": "approval-context", "plan": true,
    });
    let planned = fixture.call_tool(
        "submit",
        arguments.clone(),
        &[(
            "SPACEDECK_APPROVAL_PASSTHROUGH",
            "synthetic-passthrough-original",
        )],
    );
    let plan = Fixture::plan(&planned);
    let token = plan["plan_token"].as_str().unwrap().to_owned();
    arguments["run_id"] = plan["run_id"].as_str().unwrap().into();
    assert!(
        !planned
            .to_string()
            .contains("synthetic-passthrough-original")
    );
    arguments["plan"] = false.into();
    arguments["plan_token"] = token.into();
    let refused = fixture.call_tool(
        "submit",
        arguments,
        &[(
            "SPACEDECK_APPROVAL_PASSTHROUGH",
            "synthetic-passthrough-changed",
        )],
    );
    assert_eq!(fixture.pending_connections(), 0);
    assert_eq!(refused["error"]["data"]["code"], "plan_refused");
    let wire = refused.to_string();
    assert!(wire.contains("created for a different submit"), "{wire}");
    assert!(!wire.contains("synthetic-passthrough-changed"));
}

#[test]
fn an_expired_cli_plan_is_refused_without_a_transport_attempt() {
    let fixture = Fixture::new("expiry");
    let token = fixture.mint(None);
    fixture.expire_plan(&token);

    let output = fixture.confirm(&token, &[], None);
    assert_eq!(output.status.code(), Some(2));
    let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(body["ok"], false);
    assert_eq!(body["command"], "run");
    assert!(
        body["error"].as_str().unwrap().contains("expired"),
        "{body}"
    );
    assert_eq!(fixture.pending_connections(), 0);
}

#[test]
fn a_wide_mcp_plan_is_consumed_by_the_cli_and_repeated_confirmation_is_refused() {
    let fixture = Fixture::wide("wide-confirmation");
    let token = fixture.mint_hosts("wide[1-3]");
    let output = fixture.confirm_on(&token, "wide[1-3]", &[]);
    assert_eq!(
        output.status.code(),
        Some(3),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(body["ok"], false);
    assert_eq!(body["command"], "run");
    assert_eq!(body["summary"]["total"], 3);
    assert_eq!(body["summary"]["unreachable"], 3);
    assert_eq!(fixture.pending_connections(), 3);

    let retry = fixture.confirm_on(&token, "wide[1-3]", &[]);
    assert_eq!(retry.status.code(), Some(2));
    let retry_body: serde_json::Value = serde_json::from_slice(&retry.stdout).unwrap();
    assert_eq!(retry_body["ok"], false);
    assert!(retry_body["error"].as_str().unwrap().contains("plan"));
    assert_eq!(fixture.pending_connections(), 0);
}

/// A picked run's approval binds its policy on every face: a token an
/// MCP pick minted is spent by the same `run --pick` on the command line, and
/// refused for a line without `--pick`, for one with another policy, and the
/// other way round for an unpicked token. The host runs here, with its
/// state under the fixture root, so the pick reads a real free slot.
#[test]
fn an_mcp_pick_approval_is_spent_only_by_the_same_cli_pick() {
    let fixture = Fixture::new_with_hosts(
        "pick",
        "[hosts.node]\nlocal = true\nslots = 1\nstate_root = \"@ROOT@/target-state\"\n",
    );
    let state = fixture.root.join("target-state");
    fs::create_dir(&state).unwrap();
    fs::set_permissions(&state, Permissions::from_mode(0o700)).unwrap();
    // An explicit timeout on both faces, so a loaded machine cannot turn the
    // fixture's 50 ms default into a failed run.
    let mint = |pick: bool| {
        let response = fixture.call_tool(
            "run",
            serde_json::json!({
                "hosts": "node", "command": ["true"], "timeout_secs": 30,
                "plan": true, "pick": pick,
            }),
            &[],
        );
        let plan = Fixture::plan(&response);
        if pick {
            assert_eq!(plan["placement"]["chosen"], "node", "{plan}");
        }
        plan["plan_token"].as_str().unwrap().to_owned()
    };
    let window = {
        let minute = SystemTime::now()
            .duration_since(time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            / 60;
        let at = |offset: u64| {
            let minute = (minute + offset) % (24 * 60);
            format!("{:02}:{:02}", minute / 60, minute % 60)
        };
        // Open from an hour ago until an hour from now.
        format!("UTC,{},{}", at(23 * 60), at(60))
    };

    let token = mint(true);
    let output = fixture.confirm(&token, &["--timeout", "30s", "--pick"], None);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let body: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(body["placement"]["chosen"], "node", "{body}");

    for (pick, options) in [
        (true, &["--timeout", "30s"][..]),
        (
            true,
            &["--timeout", "30s", "--pick", "--window", &window][..],
        ),
        (false, &["--timeout", "30s", "--pick"][..]),
    ] {
        let token = mint(pick);
        let output = fixture.confirm(&token, options, None);
        assert_eq!(
            output.status.code(),
            Some(2),
            "{options:?}: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(value["code"], "plan_refused", "{options:?}: {value}");
    }
    assert_eq!(fixture.pending_connections(), 0);
}
