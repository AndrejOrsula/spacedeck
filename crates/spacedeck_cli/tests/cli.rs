//! CLI contract tests.
//!
//! These exercise the binary the way an agent would: with `--json`, without a
//! terminal, and checking the exit code rather than the prose. They deliberately
//! use no network — every host here is either invalid or never contacted.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::OnceLock;

const CONFIG: &str = r#"
[defaults]
max_concurrent = 4
connect_timeout = "2s"

[limits]
max_hosts_per_op = 4

[hosts.edge]
addr = "edge"
tags = ["gpu", "work"]
gpus = 1

[hosts."ghost[1-2]"]
addr = "ghost[1-2].invalid"
tags = ["work"]

[hosts.vault]
tags = ["no-exec"]

[hosts.sleeper]
addr = "sleeper.invalid"
mac = "02:aa:bb:12:34:56"

[groups]
work = ["edge", "ghost[1-2]"]
"#;

/// The shared test configuration, written exactly once.
///
/// `cargo test` runs these concurrently in one process, so writing the same
/// path from every test raced: a test could read a half-written file. Writing
/// it once behind a `OnceLock` removes the race rather than making it rarer.
fn config_path() -> &'static PathBuf {
    static PATH: OnceLock<PathBuf> = OnceLock::new();
    PATH.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!("spacedeck-cli-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("config.toml");
        std::fs::write(&path, CONFIG).unwrap();
        path
    })
}

/// A disposable state directory shared by every test in this file.
///
/// Every mutating verb appends to `~/.local/state/spacedeck/audit.jsonl` unless
/// `XDG_STATE_HOME` says otherwise, so this suite used to write `run` records
/// naming `ghost1` and `ghost2` into the operator's real security trail — the
/// same class of pollution the HTTP suite had, from the other face. Two
/// revisions of the  reasoned from that file. A child process gets its
/// own environment, so this is isolation rather than a convention.
fn state_dir() -> &'static PathBuf {
    static DIR: OnceLock<PathBuf> = OnceLock::new();
    DIR.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!("spacedeck-cli-state-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    })
}

fn spacedeck(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("SPACEDECK_CONFIG", config_path())
        .env("XDG_STATE_HOME", state_dir())
        .args(args)
        .output()
        .expect("failed to run the spacedeck binary")
}

/// Runs the binary with its state directory pointed somewhere disposable.
///
/// `plans` reads and garbage-collects the plan store, and the store's default
/// location is the operator's own `~/.local/state`. A test that let it find the
/// real one would delete a real token on the machine running `cargo test`.
fn spacedeck_with_state(dir: &std::path::Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("SPACEDECK_CONFIG", config_path())
        .env("XDG_STATE_HOME", dir)
        .args(args)
        .output()
        .expect("failed to run the spacedeck binary")
}

fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

#[test]
fn config_check_describes_the_inventory_and_exits_zero() {
    let out = spacedeck(&["config", "check", "--no-probe"]);
    assert_eq!(out.status.code(), Some(0));
    assert!(stdout(&out).contains("5 host(s)"));
}

#[test]
fn config_check_says_when_it_has_not_probed_rather_than_implying_it_did() {
    let out = spacedeck(&["config", "check", "--no-probe"]);
    assert!(stdout(&out).contains("not probed"));
}

#[test]
fn config_hosts_lists_only_hosts_the_expression_selects() {
    let out = spacedeck(&["config", "hosts", "--on", "%gpu"]);
    let text = stdout(&out);
    assert!(text.contains("edge"));
    assert!(!text.contains("ghost1"));
}

#[test]
fn a_no_exec_host_is_absent_from_the_all_group() {
    let out = spacedeck(&["config", "hosts", "--on", "@all"]);
    let text = stdout(&out);
    assert!(text.contains("edge"));
    assert!(
        !text.contains("vault"),
        "a no-exec host must not appear in @all: {text}"
    );
}

#[test]
fn naming_a_no_exec_host_on_run_is_refused_rather_than_obeyed() {
    // `config check` has always printed "refused by run/submit" under the
    // no-exec count. For a long time nothing refused: absence from `@all` was
    // the whole of the tag's effect, so naming the host — or matching it by
    // tag — ran the command anyway. The tag is usually on a shared login node.
    let out = spacedeck(&["run", "--on", "vault", "--", "true"]);
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("vault"), "{stderr}");
    assert!(stderr.contains("no-exec"), "{stderr}");
}

#[test]
fn a_no_exec_host_is_still_visible_to_the_verbs_that_only_look() {
    // Refusing to *run* there is not the same as pretending the machine is not
    // in the fleet: it is still a sync destination and still worth a status.
    let out = spacedeck(&["config", "hosts", "--on", "vault"]);
    assert_eq!(out.status.code(), Some(0));
    assert!(stdout(&out).contains("vault"));
}

#[test]
fn a_host_outside_the_inventory_is_a_usage_error() {
    let out = spacedeck(&["run", "--on", "stranger", "--", "true"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("not in the inventory"));
}

#[test]
fn the_host_set_can_be_the_first_word_and_the_flags_go_before_it() {
    let out = spacedeck(&["run", "--plan", "@work", "echo", "hi"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = stdout(&out);
    assert!(text.contains("would run on 3 host(s)"), "{text}");
    assert!(
        text.contains("[0] \"echo\"") && text.contains("[1] \"hi\""),
        "{text}"
    );

    // The old spelling is the same command.
    let old = spacedeck(&["run", "--plan", "--on", "@work", "--", "echo", "hi"]);
    assert_eq!(stdout(&old), text);

    // A `--` still separates the set from a command whose first word could be
    // taken for a flag.
    let dashed = spacedeck(&["run", "--plan", "@work", "--", "--version"]);
    assert_eq!(
        dashed.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&dashed.stderr)
    );
    assert!(
        stdout(&dashed).contains("[0] \"--version\""),
        "{}",
        stdout(&dashed)
    );
}

#[test]
fn a_flag_after_the_first_word_belongs_to_the_command_not_to_spacedeck() {
    // `ssh host --plan` would hand `--plan` to the remote shell; so does this.
    let out = spacedeck(&["run", "--on", "@work", "--plan", "true"]);
    assert_eq!(out.status.code(), Some(0));
    let text = stdout(&out);
    assert!(text.contains("[0] \"true\""), "{text}");
    let after = spacedeck(&["run", "--plan", "@work", "true", "--plan"]);
    assert_eq!(after.status.code(), Some(0));
    assert!(
        stdout(&after).contains("[1] \"--plan\""),
        "{}",
        stdout(&after)
    );
}

#[test]
fn a_set_with_no_command_after_it_says_where_the_command_goes() {
    let out = spacedeck(&["run", "@work"]);
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("nothing to run"), "{stderr}");
    assert!(stderr.contains("spacedeck run @work uptime"), "{stderr}");
}

#[test]
fn a_mistyped_group_or_host_is_told_the_nearest_name() {
    let out = spacedeck(&["run", "--on", "@wrok", "--", "true"]);
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("did you mean @work?"), "{stderr}");
    assert!(stderr.contains("known groups:"), "{stderr}");

    let out = spacedeck(&["run", "--on", "egde", "--", "true"]);
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("did you mean \"edge\"?"), "{stderr}");
    assert!(stderr.contains("--unsafe-any-host"), "{stderr}");
}

#[test]
fn config_sets_as_json_lists_hosts_groups_and_tags_without_their_sigils() {
    let out = spacedeck(&["--json", "config", "sets"]);
    assert_eq!(out.status.code(), Some(0));
    let body: serde_json::Value = serde_json::from_str(&stdout(&out)).expect("json");
    assert_eq!(body["ok"], true);
    assert_eq!(body["command"], "config sets");
    let hosts: Vec<&str> = body["hosts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(hosts.contains(&"edge"), "{hosts:?}");
    let groups: Vec<&str> = body["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(groups.contains(&"work"), "{groups:?}");
    assert!(groups.iter().all(|g| !g.starts_with('@')), "{groups:?}");
    assert!(body["tags"].is_array());
}

#[test]
fn the_read_verbs_take_the_host_set_as_their_first_word_too() {
    let flag = spacedeck(&["--json", "config", "hosts", "--on", "@work"]);
    let word = spacedeck(&["--json", "config", "hosts", "@work"]);
    assert_eq!(
        word.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&word.stderr)
    );
    assert_eq!(stdout(&word), stdout(&flag));
    let body: serde_json::Value = serde_json::from_str(&stdout(&word)).expect("json");
    assert_eq!(body["hosts"].as_array().map(Vec::len), Some(3));

    // Both at once is a contradiction, refused before anything is contacted.
    let both = spacedeck(&["status", "@work", "--on", "@all"]);
    assert_eq!(both.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&both.stderr);
    assert!(stderr.contains("cannot be used with"), "{stderr}");
}

#[test]
fn a_script_file_is_sent_as_the_payload_and_the_plan_shows_it() {
    let dir = std::env::temp_dir().join(format!("spacedeck-script-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("deploy.sh");
    std::fs::write(&path, "echo one\nfalse\necho never\n").unwrap();
    let path_str = path.to_str().unwrap();

    let out = spacedeck(&["run", "--plan", "--script", path_str, "@work"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = stdout(&out);
    assert!(text.contains("script (3 line(s), 26 bytes, from"), "{text}");
    assert!(text.contains("  echo never"), "{text}");
    assert!(!text.contains("argv ("), "{text}");

    // The same, as JSON, and with `--on`.
    let out = spacedeck(&[
        "--json", "run", "--plan", "--on", "@work", "--script", path_str,
    ]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let body: serde_json::Value = serde_json::from_str(&stdout(&out)).expect("json");
    assert_eq!(body["plan"]["script"]["lines"], 3);
    assert_eq!(body["plan"]["argv"][0], "--script");
    let wire = body["plan"]["wire_command"].as_str().unwrap();
    assert!(!wire.contains("exec "), "a script is not exec'd: {wire}");

    // A script and a command are two things to run.
    let out = spacedeck(&["run", "--plan", "--script", path_str, "@work", "echo", "hi"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("two things to run"));

    // The ceiling, and what to do instead.
    let big = dir.join("big.sh");
    std::fs::write(&big, format!("# {}\n", "x".repeat(70 * 1024))).unwrap();
    let out = spacedeck(&["run", "--plan", "--script", big.to_str().unwrap(), "@work"]);
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("65536"), "{stderr}");
    assert!(stderr.contains("`sync` profile"), "{stderr}");

    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_script_can_come_from_standard_input() {
    use std::io::Write as _;
    let mut child = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("SPACEDECK_CONFIG", config_path())
        .env("XDG_STATE_HOME", state_dir())
        .args(["run", "--plan", "--script", "-", "@work"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(b"uptime\n").unwrap();
    let out = child.wait_with_output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("from standard input"), "{text}");
    assert!(text.contains("  uptime"), "{text}");
}

#[test]
fn plan_shows_the_wire_command_without_executing_anything() {
    let out = spacedeck(&["run", "--on", "@work", "--plan", "--", "echo", "hi"]);
    assert_eq!(out.status.code(), Some(0));
    let text = stdout(&out);
    assert!(text.contains("would run on 3 host(s)"));
    // The rendered command must be the encoded form, not the bare script.
    assert!(text.contains("SPACEDECK_SCRIPT_B64="));
    assert!(text.contains("base64 -d"));
}

#[test]
fn plan_json_carries_the_schema_key_and_the_host_list() {
    let out = spacedeck(&["--json", "run", "--on", "edge", "--plan", "--", "true"]);
    let body: serde_json::Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    assert_eq!(body["schema"], "spacedeck/v1");
    assert_eq!(body["plan"]["hosts"][0], "edge");
    assert_eq!(body["plan"]["argv"][0], "true");
}

#[test]
fn every_element_of_argv_is_preserved_as_one_argument() {
    let out = spacedeck(&[
        "run",
        "--on",
        "edge",
        "--plan",
        "--",
        "echo",
        "two words",
        "$(id)",
    ]);
    let text = stdout(&out);
    assert!(text.contains(r#"[1] "two words""#));
    assert!(text.contains(r#"[2] "$(id)""#));
}

#[test]
fn exceeding_the_blast_radius_cap_is_refused_before_anything_runs() {
    // max_hosts_per_op is 4 in the test config; @all is 3 exec-able hosts, so
    // widen it past the cap with an explicit rangeset.
    let out = spacedeck(&[
        "--unsafe-any-host",
        "run",
        "--on",
        "node[1-9]",
        "--",
        "true",
    ]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("max_hosts_per_op"));
}

#[test]
fn unreachable_hosts_report_exit_three_when_none_could_be_reached() {
    let out = spacedeck(&["run", "--on", "ghost[1-2]", "--timeout", "3s", "--", "true"]);
    assert_eq!(out.status.code(), Some(3));
}

#[test]
fn ping_reports_unreachability_in_its_exit_code() {
    // The point of ping is the answer, and the exit code is where a script
    // reads it. This exited 0 for a completely dead fleet until 2026-08-19.
    let out = spacedeck(&["ping", "--on", "ghost[1-2]"]);
    assert_eq!(
        out.status.code(),
        Some(3),
        "all hosts unreachable must be exit 3, got {:?}",
        out.status.code()
    );
}

#[test]
fn gpus_reports_a_dead_fleet_rather_than_calling_it_gpu_less() {
    // `gpus` drops GPU-less hosts, which is by design and right. It dropped
    // unreachable ones too, and those are not the same thing: nothing was
    // established about a host that never answered. A sweep where every host
    // was down therefore printed "no hosts matched" and exited 0 — the same
    // answer as a healthy fleet of CPU boxes.
    let out = spacedeck(&["gpus", "--on", "ghost[1-2]"]);
    assert_eq!(
        out.status.code(),
        Some(3),
        "an unreachable fleet must be exit 3, got {:?}",
        out.status.code()
    );
    let text = stdout(&out);
    assert!(text.contains("ghost1"), "the host must be named: {text}");
    assert!(text.contains("unreachable"), "{text}");
}

#[test]
fn gpus_json_counts_the_hosts_it_asked_rather_than_the_rows_it_kept() {
    let out = spacedeck(&["--json", "gpus", "--on", "ghost[1-2]"]);
    let body: serde_json::Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    assert_eq!(body["ok"], false);
    assert_eq!(body["summary"]["total"], 2);
    assert_eq!(body["summary"]["unreachable"], 2);
}

#[test]
fn the_json_error_shape_is_still_json_when_the_command_fails() {
    let out = spacedeck(&["--json", "run", "--on", "stranger", "--", "true"]);
    assert_eq!(out.status.code(), Some(2));
    let body: serde_json::Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    assert_eq!(body["schema"], "spacedeck/v1");
    assert_eq!(body["ok"], false);
    assert!(body["error"].is_string());
    // The verb, which the success envelope has always carried and this one did
    // not — so an agent switching on `command` had it whenever things went
    // right and lost it exactly when they did not.
    assert_eq!(body["command"], "run");
}

#[test]
fn config_init_answers_json_with_an_envelope() {
    // `docs/automation.md` opens with "every command takes `--json`, and there
    // are exactly two shapes to learn". This one printed raw TOML under the
    // flag, so an agent following that sentence got a parse error from the one
    // command it would run first.
    let out = spacedeck(&["--json", "config", "init", "--ssh-config", "/dev/null"]);
    assert_eq!(out.status.code(), Some(0));
    let body: serde_json::Value =
        serde_json::from_str(stdout(&out).trim()).expect("--json config init must emit JSON");
    assert_eq!(body["schema"], "spacedeck/v1");
    assert_eq!(body["command"], "config init");
    // The TOML is a field, not the document.
    assert!(body["proposal"].is_string());
    assert!(body["summary"]["accepted"].is_number());
}

#[test]
fn config_init_never_imports_a_wildcard_as_a_grant() {
    // Its own directory, so it cannot collide with another test's fixture.
    let dir = std::env::temp_dir().join(format!(
        "spacedeck-init-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let ssh = dir.join("ssh_config");
    std::fs::write(
        &ssh,
        "Host edge\n  HostName edge.example\nHost *\n  ForwardAgent yes\n",
    )
    .unwrap();
    let out = spacedeck(&["config", "init", "--ssh-config", ssh.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(0));
    let text = stdout(&out);
    assert!(text.contains("[hosts.\"edge\"]"));
    assert!(text.contains("# [hosts.\"*\"]"));
}

#[test]
fn plans_answers_when_no_plan_is_waiting() {
    // The MCP spec says a plan token "can be revoked". The store had `pending` and
    // `revoke` and no way to reach either, so the answer to "I do not like that
    // plan" was to wait out its TTL or go deleting files by hand.
    let dir = std::env::temp_dir().join(format!(
        "spacedeck-plans-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).unwrap();

    let out = spacedeck_with_state(&dir, &["plans", "list"]);
    assert_eq!(out.status.code(), Some(0));
    assert!(
        stdout(&out).contains("no plan is waiting"),
        "{}",
        stdout(&out)
    );

    let out = spacedeck_with_state(&dir, &["--json", "plans", "list"]);
    let body: serde_json::Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    assert_eq!(body["schema"], "spacedeck/v1");
    assert_eq!(body["command"], "plans list");
    assert_eq!(body["summary"]["total"], 0);
}

#[test]
fn revoking_a_token_that_does_not_exist_is_an_error_rather_than_a_shrug() {
    let dir = std::env::temp_dir().join(format!(
        "spacedeck-revoke-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).unwrap();

    let out = spacedeck_with_state(&dir, &["plans", "revoke", "plan-nosuchtoken"]);
    assert_ne!(out.status.code(), Some(0));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("plan-nosuchtoken"), "{stderr}");
}

/// A configuration with the read-path counter on, in its own directory, with
/// its own state directory beside it.
///
/// The shared fixture keeps counting off, so no other test in this file writes
/// a usage line, and this one can assert exact counts.
fn counting_fixture(name: &str) -> (PathBuf, PathBuf) {
    let dir =
        std::env::temp_dir().join(format!("spacedeck-cli-usage-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let config = dir.join("config.toml");
    std::fs::write(&config, format!("{CONFIG}\n[usage]\nenabled = true\n")).unwrap();
    (config, dir.join("state"))
}

fn spacedeck_counting(config: &std::path::Path, state: &std::path::Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("SPACEDECK_CONFIG", config)
        .env("XDG_STATE_HOME", state)
        .args(args)
        .output()
        .expect("failed to run the spacedeck binary")
}

#[test]
fn usage_is_off_by_default_and_says_so_instead_of_counting_quietly() {
    let dir = std::env::temp_dir().join(format!("spacedeck-cli-usage-off-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let out = spacedeck_with_state(&dir, &["config", "sets"]);
    assert_eq!(out.status.code(), Some(0));
    assert!(
        !dir.join("spacedeck").join("usage.tsv").exists(),
        "a verb was counted with counting off"
    );
    let out = spacedeck_with_state(&dir, &["usage"]);
    assert_eq!(out.status.code(), Some(0));
    let text = stdout(&out);
    assert!(text.contains("usage counting is off"), "{text}");
    assert!(text.contains("enabled = true"), "{text}");
    assert!(text.contains("no verbs counted"), "{text}");
}

#[test]
fn every_cli_verb_is_counted_once_by_name_when_counting_is_on() {
    let (config, state) = counting_fixture("cli");
    assert_eq!(
        spacedeck_counting(&config, &state, &["config", "sets"])
            .status
            .code(),
        Some(0)
    );
    assert_eq!(
        spacedeck_counting(&config, &state, &["config", "sets"])
            .status
            .code(),
        Some(0)
    );
    assert_eq!(
        spacedeck_counting(&config, &state, &["plans", "list"])
            .status
            .code(),
        Some(0)
    );

    let out = spacedeck_counting(&config, &state, &["--json", "usage", "--days", "1"]);
    assert_eq!(out.status.code(), Some(0));
    let body: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(body["command"], "usage");
    assert_eq!(body["enabled"], true);
    assert_eq!(body["verbs"]["config sets"]["total"], 2);
    assert_eq!(body["verbs"]["config sets"]["by_face"]["cli"], 2);
    assert_eq!(body["verbs"]["plans list"]["total"], 1);
    // `usage` counts itself: it is a verb, and the counter does not get to
    // decide which verbs are interesting.
    assert_eq!(body["verbs"]["usage"]["total"], 1);
    assert_eq!(body["total"], 4);

    // The file is what the documentation says it is: a date, a face and a
    // verb per line, and no more. Nothing typed after the verb is in it.
    let text = std::fs::read_to_string(state.join("spacedeck").join("usage.tsv")).unwrap();
    for line in text.lines() {
        let fields: Vec<&str> = line.split('\t').collect();
        assert_eq!(fields.len(), 3, "{line:?}");
        assert_eq!(fields[1], "cli");
    }
    assert!(!text.contains("--json"), "{text}");
}

#[test]
fn an_mcp_tool_call_is_counted_under_the_mcp_face_by_its_tool_name() {
    use std::io::Write as _;
    use std::process::Stdio;

    let (config, state) = counting_fixture("mcp");
    let mut child = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("SPACEDECK_CONFIG", &config)
        .env("XDG_STATE_HOME", &state)
        .args(["mcp", "--stdio"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("failed to start the MCP server");
    {
        let mut stdin = child.stdin.take().unwrap();
        // The handshake, then one read-only tool that needs no host. Closing
        // stdin afterwards is how a client leaves, and the server exits with
        // it.
        writeln!(
            stdin,
            r#"{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{{"protocolVersion":"2025-06-18","capabilities":{{}},"clientInfo":{{"name":"test","version":"0"}}}}}}"#
        )
        .unwrap();
        writeln!(
            stdin,
            r#"{{"jsonrpc":"2.0","method":"notifications/initialized"}}"#
        )
        .unwrap();
        writeln!(
            stdin,
            r#"{{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{{"name":"plans_list","arguments":{{}}}}}}"#
        )
        .unwrap();
        // A tool the server does not have, with a name that would be a line
        // of its own in the counter's file if it were written as given.
        writeln!(
            stdin,
            r#"{{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{{"name":"nope\n2020-01-01\tmcp\tforged","arguments":{{}}}}}}"#
        )
        .unwrap();
    }
    let out = child.wait_with_output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        stdout(&out).contains(r#""id":2"#),
        "the tool call was not answered"
    );

    let text = std::fs::read_to_string(state.join("spacedeck").join("usage.tsv")).unwrap();
    assert!(text.contains("\tmcp\tplans_list\n"), "{text:?}");
    // Starting the server is a CLI verb; the call inside it is not.
    assert!(text.contains("\tcli\tmcp\n"), "{text:?}");
    assert!(!text.contains("\tmcp\tmcp\n"), "{text:?}");
    // The unknown tool was answered with an error and counted as nothing:
    // the client does not get to write lines into the operator's file.
    assert!(
        stdout(&out).contains(r#""id":3"#),
        "the unknown tool was not answered"
    );
    assert!(!text.contains("nope"), "{text:?}");
    assert!(!text.contains("forged"), "{text:?}");
    assert_eq!(text.lines().count(), 2, "{text:?}");
}

#[test]
fn schema_lists_one_verb_per_line_of_help_and_needs_no_inventory() {
    // The acceptance line of the item: `spacedeck schema | jq '.verbs | length'`
    // equals the verb count in `--help`. Counted from the real help text, so
    // a verb added to one and not the other is a failure here.
    let help = spacedeck(&["--help"]);
    let text = stdout(&help);
    let commands = text
        .split("Commands:")
        .nth(1)
        .unwrap()
        .lines()
        .skip(1)
        .take_while(|line| !line.trim().is_empty())
        .filter(|line| line.starts_with("  ") && !line.starts_with("   "))
        .filter(|line| !line.trim_start().starts_with("help"))
        .count();

    let out = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        // No configuration at all: the document describes the binary.
        .env("SPACEDECK_CONFIG", "/nonexistent/config.toml")
        .env("XDG_STATE_HOME", state_dir())
        .arg("schema")
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let body: serde_json::Value = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(body["schema"], "spacedeck/v1");
    assert_eq!(body["verbs"].as_array().unwrap().len(), commands);
    assert!(body["shapes"]["envelope"]["properties"]["summary"].is_object());
    assert_eq!(body["exit_codes"][2]["code"], 2);
    let run = body["verbs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["name"] == "run")
        .unwrap();
    assert_eq!(run["output"]["kind"], "either");
    assert_eq!(run["example"], "spacedeck run @work uptime");
}

#[test]
fn run_diff_answers_with_the_envelope_plus_a_reference_and_diffs() {
    // Nothing reachable, so there is no fold to be the reference: the keys are
    // still there, empty, because an agent reads the shape before the values.
    let out = spacedeck(&[
        "--json",
        "run",
        "--diff",
        "--on",
        "ghost[1-2]",
        "--timeout",
        "3s",
        "--",
        "true",
    ]);
    assert_eq!(
        out.status.code(),
        Some(3),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let body: serde_json::Value = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(body["command"], "run");
    assert_eq!(body["summary"]["unreachable"], 2);
    assert!(body["reference"].is_null(), "{body}");
    assert_eq!(body["diffs"], serde_json::json!([]));

    // Streaming and diffing are two renderings of one run; `--no-fold` and
    // `--diff` contradict each other.
    let out = spacedeck(&["run", "--diff", "--stream", "@work", "true"]);
    assert_eq!(out.status.code(), Some(2));
    let out = spacedeck(&["run", "--diff", "--no-fold", "@work", "true"]);
    assert_eq!(out.status.code(), Some(2));
}

#[test]
fn the_ring_readers_answer_from_an_empty_state_directory() {
    let dir = state_dir().join("empty-ring");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // No sweep has run here, so there is no summary to print — and nothing is
    // printed rather than a stale or invented figure.
    let out = spacedeck_with_state(&dir, &["status", "--last"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(stdout(&out), "");
    let out = spacedeck_with_state(&dir, &["--json", "status", "--last"]);
    let body: serde_json::Value = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(body["command"], "status");
    assert!(body["last"].is_null(), "{body}");

    // No samples, so no verdict, and the count says so per host.
    let out = spacedeck_with_state(&dir, &["--json", "gpus", "--idle", "24h", "edge"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let body: serde_json::Value = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(body["command"], "gpus");
    assert_eq!(body["window_s"], 86_400);
    assert_eq!(body["results"][0]["host"], "edge");
    assert_eq!(body["results"][0]["samples"], 0);
    assert_eq!(body["results"][0]["idle"], serde_json::json!([]));

    // A prompt's read of the summary leaves no line in the usage counter, or
    // `status` would be ranked by how often a shell was used.
    let counting = dir.join("counting.toml");
    std::fs::write(&counting, format!("{CONFIG}\n[usage]\nenabled = true\n")).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("SPACEDECK_CONFIG", &counting)
        .env("XDG_STATE_HOME", &dir)
        .args(["status", "--last"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0));
    assert!(
        !dir.join("spacedeck/usage.tsv").exists(),
        "a prompt read was counted"
    );

    // The two readers belong to their own verbs.
    assert_eq!(
        spacedeck_with_state(&dir, &["status", "--idle", "1h"])
            .status
            .code(),
        Some(2)
    );
    assert_eq!(
        spacedeck_with_state(&dir, &["gpus", "--last"])
            .status
            .code(),
        Some(2)
    );

    // An empty ledger is an empty answer, not an error.
    let out = spacedeck_with_state(&dir, &["--json", "ledger", "--by", "host"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let body: serde_json::Value = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(body["command"], "ledger");
    assert_eq!(body["by"], "host");
    assert_eq!(body["totals"], serde_json::json!([]));
}

#[test]
fn a_sweep_that_reaches_nothing_still_leaves_a_summary_and_no_points_to_judge() {
    let dir = state_dir().join("ghost-ring");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    // `status` on an empty ring is unchanged: the same envelope as before the
    // ring existed, and the sweep is what fills it.
    let out = spacedeck_with_state(&dir, &["--json", "status", "ghost[1-2]"]);
    assert_eq!(out.status.code(), Some(3));
    let body: serde_json::Value = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(body["command"], "status");
    assert_eq!(body["hosts"].as_array().unwrap().len(), 2);
    assert!(
        body.get("trends").is_none(),
        "the CLI envelope did not grow a key: {body}"
    );

    // Two unreachable hosts: the summary says so, and their points are gaps.
    let out = spacedeck_with_state(&dir, &["--json", "status", "--last"]);
    let body: serde_json::Value = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(body["last"]["total"], 2);
    assert_eq!(body["last"]["unreachable"], 2);
    let out = spacedeck_with_state(&dir, &["--json", "gpus", "--idle", "1h", "ghost1"]);
    let body: serde_json::Value = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(
        body["results"][0]["samples"], 0,
        "an unreachable point is not a sample: {body}"
    );
}

#[test]
fn doctor_names_every_missing_thing_under_a_scratch_home() {
    let home = std::env::temp_dir().join(format!("spacedeck-doctor-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&home);
    std::fs::create_dir_all(&home).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("HOME", &home)
        .env("XDG_STATE_HOME", home.join("state"))
        .env("SPACEDECK_CONFIG", home.join("none.toml"))
        .env("SSH_AUTH_SOCK", "")
        .env_remove("SPACEDECK_SERVE_TOKEN")
        .args(["--json", "doctor", "--no-probe"])
        .output()
        .unwrap();
    // The worst verdict is the exit code: no configuration is a `fail`, 3.
    assert_eq!(
        out.status.code(),
        Some(3),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let body: serde_json::Value = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(body["command"], "doctor");
    assert_eq!(body["ok"], false);
    let checks = body["checks"].as_array().unwrap();
    let find = |name: &str| checks.iter().find(|c| c["name"] == name).unwrap().clone();
    assert_eq!(find("config")["verdict"], "fail");
    assert!(find("config")["detail"]
        .as_str()
        .unwrap()
        .contains("none.toml"));
    assert_eq!(find("ssh-agent")["verdict"], "warn");
    assert!(find("ssh-agent")["detail"]
        .as_str()
        .unwrap()
        .contains("not set"));
    assert_eq!(find("state")["verdict"], "ok");
    assert_eq!(
        find("audit")["detail"],
        format!(
            "{}: no record yet",
            home.join("state/spacedeck/audit.jsonl").display()
        )
    );
    assert_eq!(find("hosts")["verdict"], "ok");
    assert_eq!(body["summary"]["fail"], 1);

    // With the test inventory the configuration line is `ok` and names it.
    let out = spacedeck_with_state(&home.join("state"), &["doctor", "--no-probe"]);
    let text = stdout(&out);
    assert!(text.contains("ok    config"), "{text}");
    assert!(text.contains("5 host(s)"), "{text}");
    let _ = std::fs::remove_dir_all(&home);
}

#[test]
fn a_run_record_replays_with_its_argv_cwd_env_and_set_and_names_the_original() {
    let dir = state_dir().join("replay-run");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let out = spacedeck_with_state(
        &dir,
        &[
            "run", "--plan", "--cwd", "/tmp", "--env", "HOME", "@work", "echo", "hi",
        ],
    );
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    let out = spacedeck_with_state(&dir, &["--json", "history", "--plans"]);
    let body: serde_json::Value = serde_json::from_str(&stdout(&out)).unwrap();
    let original = body["records"][0].clone();
    let id = original["id"].as_str().unwrap().to_owned();
    assert!(!id.is_empty());
    assert_eq!(original["cwd"], "/tmp");
    assert_eq!(original["env"], serde_json::json!(["HOME"]));

    // The replay, planned, against the same set; then moved with `--on`.
    let out = spacedeck_with_state(&dir, &["history", "--replay", &id, "--plan"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        stdout(&out).contains("would run on 3 host(s)"),
        "{}",
        stdout(&out)
    );
    let out = spacedeck_with_state(
        &dir,
        &["history", "--replay", &id, "--plan", "--on", "edge"],
    );
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );

    let out = spacedeck_with_state(&dir, &["--json", "history", "--plans"]);
    let body: serde_json::Value = serde_json::from_str(&stdout(&out)).unwrap();
    let records = body["records"].as_array().unwrap();
    assert_eq!(records.len(), 3, "{records:?}");
    // Newest first: the moved replay, then the faithful one, then the original.
    let moved = &records[0];
    let faithful = &records[1];
    assert_eq!(faithful["replay_of"], id);
    assert_eq!(faithful["argv"], original["argv"]);
    assert_eq!(faithful["cwd"], original["cwd"]);
    assert_eq!(faithful["env"], original["env"]);
    assert_eq!(faithful["on"], original["on"]);
    assert_eq!(moved["replay_of"], id);
    assert_eq!(moved["on"], "edge");
    assert_ne!(faithful["id"], id);

    // A prefix that names two records is refused rather than guessed at.
    let out = spacedeck_with_state(&dir, &["history", "--replay", &id[..3], "--plan"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("give more of the id"));
    let out = spacedeck_with_state(&dir, &["history", "--replay", "zzzz", "--plan"]);
    assert_eq!(out.status.code(), Some(2));
}

#[test]
fn a_manifest_on_stdin_plans_what_the_same_file_would_and_a_set_narrows_it() {
    use std::io::Write as _;
    use std::process::Stdio;

    let dir = state_dir().join("submit-stdin");
    std::fs::create_dir_all(&dir).unwrap();
    let manifest = dir.join("sweep.toml");
    let text = "[manifest]\nname = \"sweep\"\non = \"@work\"\n[matrix]\nseed = [1, 2, 3]\nalgo = [\"ppo\", \"sac\"]\n[job]\ncommand = [\"true\", \"{seed}\", \"{algo}\"]\n";
    std::fs::write(&manifest, text).unwrap();

    let from_path = spacedeck_with_state(
        &dir,
        &["--json", "submit", "--plan", manifest.to_str().unwrap()],
    );
    let expected: serde_json::Value = serde_json::from_slice(&from_path.stdout).unwrap();
    assert_eq!(expected["jobs"].as_array().unwrap().len(), 6);

    // The same document, read from standard input. An agent composing a
    // manifest had to write a file first.
    let mut child = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("SPACEDECK_CONFIG", config_path())
        .env("XDG_STATE_HOME", &dir)
        .args(["--json", "submit", "--plan", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .as_mut()
        .unwrap()
        .write_all(text.as_bytes())
        .unwrap();
    let piped = child.wait_with_output().unwrap();
    assert_eq!(piped.status.code(), Some(0));
    let from_stdin: serde_json::Value = serde_json::from_slice(&piped.stdout).unwrap();
    assert_eq!(
        from_stdin["jobs"], expected["jobs"],
        "the same set of points"
    );

    // One column of the matrix: "seed 3 again", without editing the file.
    let narrowed = spacedeck_with_state(
        &dir,
        &[
            "--json",
            "submit",
            "--plan",
            manifest.to_str().unwrap(),
            "--set",
            "seed=3",
        ],
    );
    let value: serde_json::Value = serde_json::from_slice(&narrowed.stdout).unwrap();
    let jobs = value["jobs"].as_array().unwrap();
    assert_eq!(jobs.len(), 2, "one seed, both algorithms");
    assert!(
        jobs.iter().all(|job| job["axes"]["seed"] == "3"),
        "{jobs:?}"
    );

    // An axis the manifest does not have is refused by name: silently adding
    // one would plan the sweep the operator was narrowing away from.
    let refused = spacedeck_with_state(
        &dir,
        &[
            "submit",
            "--plan",
            manifest.to_str().unwrap(),
            "--set",
            "seeds=3",
        ],
    );
    assert_ne!(refused.status.code(), Some(0));
    let text = String::from_utf8_lossy(&refused.stderr);
    assert!(text.contains("no axis \"seeds\""), "{text}");
    assert!(
        text.contains("algo, seed"),
        "it names the axes it has: {text}"
    );
}

#[test]
fn procs_belongs_to_gpus_and_says_so_rather_than_being_ignored() {
    // `status --procs` parses — the two verbs share one argument type — and a
    // flag that parses and does nothing is the worst kind of no-op: the
    // command succeeds and the thing the flag was for never happened.
    let out = spacedeck(&["status", "--on", "edge", "--procs"]);
    assert_ne!(out.status.code(), Some(0));
    let text = String::from_utf8_lossy(&out.stderr);
    assert!(text.contains("belongs to `gpus`"), "{text}");
}

#[test]
fn a_one_off_copy_plans_the_transfer_a_written_profile_would_have_made() {
    // `copy` exists so that sending one file to a set does not need a
    // `[sync.<name>]` block first. What makes that safe is that it is the same
    // transfer: same rsync argv, same `--plan`, same audit record.
    let out = spacedeck(&[
        "--json",
        "copy",
        "@work",
        "/etc/hostname",
        "~/tmp",
        "--plan",
    ]);
    assert_eq!(out.status.code(), Some(0));
    let value: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(value["command"], "copy");
    assert_eq!(value["direction"], "push");
    let transfers = value["transfers"].as_array().unwrap();
    assert_eq!(transfers.len(), 3, "edge and both ghosts");
    let argv: Vec<String> = transfers[0]["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a.as_str().unwrap().to_owned())
        .collect();
    assert_eq!(argv[0], "rsync");
    assert!(argv.contains(&"--dry-run".to_owned()), "{argv:?}");
    // The source is a source and the destination is `<addr>:<path>`, with the
    // `--` between the options and the paths that keeps a path starting with a
    // dash from becoming a flag.
    assert_eq!(argv[argv.len() - 2], "/etc/hostname");
    assert!(argv.last().unwrap().ends_with(":~/tmp"), "{argv:?}");
    assert!(argv.contains(&"--".to_owned()));
}

#[test]
fn a_fetch_from_several_hosts_into_one_directory_is_refused_before_anything_moves() {
    // Every host's `~/runs` has the same file names in it. Without `{host}`
    // they would land on top of each other, and the result could not say which
    // host any surviving file came from.
    let out = spacedeck(&["fetch", "@work", "~/runs", "~/fleet/runs", "--plan"]);
    assert_ne!(out.status.code(), Some(0));
    let text = String::from_utf8_lossy(&out.stderr);
    assert!(text.contains("{host}"), "the refusal names the fix: {text}");

    // With it, the same command is fine.
    let out = spacedeck(&[
        "--json",
        "fetch",
        "@work",
        "~/runs",
        "~/fleet/runs/{host}",
        "--plan",
    ]);
    assert_eq!(out.status.code(), Some(0));
    let value: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let destinations: Vec<&str> = value["transfers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["destination"].as_str().unwrap())
        .collect();
    assert_eq!(destinations.len(), 3);
    let mut unique = destinations.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(
        unique.len(),
        3,
        "one destination per host: {destinations:?}"
    );
}

#[test]
fn a_plan_names_a_sync_profile_this_configuration_does_not_define() {
    // `--plan` is the one output whose whole value is that it is exactly what
    // would happen. A hook naming a profile that does not exist stops the
    // submit when it is reached, so listing it as though it would run promises
    // something that cannot occur — and the shape of the mistake is a typo in
    // a profile name, which reads perfectly well.
    let dir = state_dir().join("plan-unknown-sync");
    std::fs::create_dir_all(&dir).unwrap();
    let manifest = dir.join("gate.toml");
    std::fs::write(
        &manifest,
        "[manifest]\nname = \"gate\"\non = \"@work\"\nsync_before = [\"push-cod\"]\n[job]\ncommand = [\"true\"]\n",
    )
    .unwrap();
    let path = manifest.to_str().unwrap();

    let out = spacedeck_with_state(&dir, &["submit", "--plan", path]);
    assert_eq!(out.status.code(), Some(0));
    let text = stdout(&out);
    assert!(
        text.contains("no sync profile named push-cod"),
        "the plan must say the profile does not exist: {text}"
    );

    let out = spacedeck_with_state(&dir, &["--json", "submit", "--plan", path]);
    let value: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        value["unknown_sync_profiles"],
        serde_json::json!(["push-cod"])
    );
}

#[test]
fn a_submit_record_replays_the_manifest_it_recorded_and_refuses_a_changed_file() {
    let dir = state_dir().join("replay-submit");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let manifest = dir.join("sweep.toml");
    std::fs::write(
        &manifest,
        "[manifest]\nname = \"sweep\"\non = \"@work\"\n[matrix]\nseed = [1, 2]\n[job]\ncommand = [\"true\"]\n",
    )
    .unwrap();
    let path = manifest.to_str().unwrap();
    let out = spacedeck_with_state(&dir, &["submit", "--plan", path]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let out = spacedeck_with_state(
        &dir,
        &["--json", "history", "--plans", "--action", "submit"],
    );
    let body: serde_json::Value = serde_json::from_str(&stdout(&out)).unwrap();
    let id = body["records"][0]["id"].as_str().unwrap().to_owned();
    assert!(body["records"][0]["digest"].is_string(), "{body}");

    let out = spacedeck_with_state(&dir, &["history", "--replay", &id, "--plan"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(stdout(&out).contains("2 job(s)"), "{}", stdout(&out));

    std::fs::write(&manifest, "[manifest]\nname = \"sweep\"\non = \"@work\"\n[matrix]\nseed = [1, 2, 3]\n[job]\ncommand = [\"true\"]\n").unwrap();
    let out = spacedeck_with_state(&dir, &["history", "--replay", &id, "--plan"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("has changed since record"));
}

#[test]
fn wake_needs_a_mac_and_broadcasts_from_here_when_it_has_one() {
    let out = spacedeck(&["wake", "edge"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("no mac for edge"));

    let out = spacedeck(&["--json", "wake", "sleeper"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let body: serde_json::Value = serde_json::from_str(&stdout(&out)).unwrap();
    assert_eq!(body["command"], "wake");
    assert_eq!(body["woken"][0]["host"], "sleeper");
    assert_eq!(body["woken"][0]["broadcast"], true);
    assert_eq!(body["via"], serde_json::json!([]));
}

/// Without a terminal, the bare invocation prints help rather than opening a
/// cockpit: a cockpit whose keys arrive from a pipe reads nothing and never
/// quits, and `echo | spacedeck` is a script asking for help.
#[test]
fn the_bare_invocation_without_a_terminal_prints_help() {
    let out = spacedeck(&[]);
    assert_eq!(out.status.code(), Some(0));
    let text = stdout(&out);
    assert!(text.contains("Usage:"), "{text}");
    // And not a byte of escape sequence.
    assert!(
        !text.contains('\u{1b}'),
        "the cockpit was drawn into a pipe"
    );
}

/// The cockpit refuses a pipe by name rather than writing escape sequences
/// into it.
#[test]
fn the_cockpit_asked_for_explicitly_still_needs_a_terminal() {
    let out = spacedeck(&["tui"]);
    assert_eq!(out.status.code(), Some(2));
    let error = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(error.contains("needs a terminal"), "{error}");
}

/// `--retries` is accepted and the fan-out still ends in a total failure
/// against hosts that do not exist, rather than in a retry loop with no bound.
#[test]
fn run_with_retries_still_ends_and_reports_every_host() {
    let out = spacedeck(&[
        "--json",
        "run",
        "--on",
        "@work!edge",
        "--retries",
        "1",
        "--timeout",
        "1s",
        "--",
        "true",
    ]);
    assert_eq!(out.status.code(), Some(3), "every host is unreachable");
    let body: serde_json::Value = serde_json::from_str(stdout(&out).trim()).unwrap();
    let results = body["results"].as_array().expect("an envelope of results");
    assert_eq!(results.len(), 2, "both ghosts are reported");
}

/// A duration that is not one is refused before anything is contacted, and the
/// exit code says "nothing was executed".
#[test]
fn a_malformed_wait_is_a_usage_error_and_contacts_nobody() {
    let out = spacedeck(&["ping", "--on", "edge", "--wait", "soon"]);
    assert_eq!(out.status.code(), Some(2));
    let error = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(error.contains("soon"), "{error}");
}

/// A reader that stops reading is not a crash. `spacedeck … | head -1` closes
/// the pipe under the writer, and the default disposition of SIGPIPE would end
/// the process with a signal rather than an exit code — which an agent reads as
/// a fault in the fleet rather than in its own pipeline.
#[test]
fn a_closed_pipe_is_not_a_panic() {
    let program = format!(
        "{} --json config hosts --on @all | head -1",
        env!("CARGO_BIN_EXE_spacedeck")
    );
    let out = Command::new("sh")
        .arg("-c")
        .arg(&program)
        .env("SPACEDECK_CONFIG", config_path())
        .env("XDG_STATE_HOME", state_dir())
        .output()
        .expect("failed to run the pipeline");
    let error = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(!error.contains("panicked"), "{error}");
    assert!(!stdout(&out).is_empty(), "the first line still arrived");
}

/// A watch ends one way, and the CLI spec's table calls that exit 4.
///
/// The loop has exactly one exit — Ctrl-C — so this is the only way to observe
/// what a watch does when it is stopped: that it stops, that it says what the
/// last tick found, and that the code is `Cancelled` rather than a success
/// nobody asked for.
///
/// Driven by the first line rather than by a sleep: the whole suite runs its
/// binaries at once, and a fixed wait that is long enough on an idle machine
/// is not long enough on a busy one.
#[test]
fn a_watch_ends_on_an_interrupt_with_exit_four() {
    use std::io::{BufRead as _, Read as _};

    let mut child = Command::new(env!("CARGO_BIN_EXE_spacedeck"))
        .env("SPACEDECK_CONFIG", config_path())
        .env("XDG_STATE_HOME", state_dir())
        .args([
            "--json",
            "status",
            "--on",
            "edge",
            "--watch",
            "--interval",
            "1s",
        ])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("failed to start the watch");
    let pid = child.id();

    // A watch that never emits anything would otherwise hang the suite.
    let watchdog = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_secs(30));
        let _ = Command::new("kill")
            .args(["-KILL", &pid.to_string()])
            .status();
    });

    let mut out = std::io::BufReader::new(child.stdout.take().expect("stdout was piped"));
    let mut first = String::new();
    out.read_line(&mut first)
        .expect("the watch emitted nothing");
    assert!(
        first.contains("\"type\""),
        "the first tick streams: {first}"
    );

    let interrupted = Command::new("kill")
        .args(["-INT", &pid.to_string()])
        .status()
        .expect("failed to signal the watch");
    assert!(interrupted.success(), "the signal was not delivered");

    let mut rest = String::new();
    let _ = out.read_to_string(&mut rest);
    let status = child.wait().expect("the watch did not exit");
    assert_eq!(status.code(), Some(4), "a stopped watch is `Cancelled`");
    assert!(
        rest.contains("\"type\":\"summary\"") || rest.contains("\"type\": \"summary\""),
        "the closing summary is what says what the last tick found: {rest}"
    );
    drop(watchdog);
}

/// `history --prune` says what it would delete and deletes nothing.
#[test]
fn a_prune_without_yes_leaves_every_file_exactly_as_it_was() {
    let dir = std::env::temp_dir().join(format!("spacedeck-prune-cli-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let state = dir.join("spacedeck");
    std::fs::create_dir_all(&state).unwrap();

    // Written through the type that reads them, so the fixture cannot drift
    // from the record shape the way a hand-written line does.
    let trail = state.join("audit.jsonl");
    let log = spacedeck::audit::AuditLog::at(trail.clone());
    let now_ms = spacedeck::ring::now_unix_ms();
    let mut old = spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Cli, "run")
        .on("@work")
        .argv(["true"]);
    old.at_unix_ms = now_ms - 200 * 86_400_000;
    let mut recent = spacedeck::audit::AuditEntry::new(spacedeck::audit::Face::Cli, "run")
        .on("@work")
        .argv(["false"]);
    recent.at_unix_ms = now_ms - 86_400_000;
    log.append(&old).unwrap();
    log.append(&recent).unwrap();
    let before = std::fs::read_to_string(&trail).unwrap();

    let out = spacedeck_with_state(&dir, &["history", "--prune", "--older-than", "90d"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let said = stdout(&out);
    assert!(said.contains("nothing was deleted"), "{said}");
    assert!(said.contains("1 record(s)"), "{said}");
    assert_eq!(
        std::fs::read_to_string(&trail).unwrap(),
        before,
        "a prune without --yes rewrote the trail"
    );

    // And with `--yes`, the old record goes and the newer one stays exactly
    // as it was written.
    let kept = before
        .lines()
        .find(|line| line.contains(&recent.id))
        .unwrap()
        .to_owned();
    let out = spacedeck_with_state(
        &dir,
        &["history", "--prune", "--older-than", "90d", "--yes"],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let after = std::fs::read_to_string(&trail).unwrap();
    assert!(!after.contains(&old.id), "{after}");
    assert!(after.contains(&kept), "{after}");

    let _ = std::fs::remove_dir_all(&dir);
}
